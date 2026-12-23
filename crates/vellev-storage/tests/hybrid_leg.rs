//! What a hybrid search's vector leg offered for fusing, taken with the
//! fused answer: the list a sampler of recall compares to an exact scan.
//! The fused answer is not that list (the keyword leg reorders it and adds
//! rows), so the recall of the vector leg cannot be read from it.

mod common;

use common::*;
use vellev_storage::{Fusion, Hybrid, Work};

const NOTES: &str = "notes";

fn note(object: u8, title: &str, vector: Option<[f32; 2]>) -> Mutation {
    Mutation::Upsert {
        collection: name(NOTES),
        id: id(object),
        properties: json!({ "title": title }).as_object().unwrap().clone(),
        vector: vector.map(Vec::from),
        only_if_version: None,
    }
}

/// Notes 1 to 5 at 0, 36, 72 ... degrees from east; "fox" in the farthest
/// two and in one with no vector, so that the keyword leg reorders.
async fn notes() -> (Cluster, Writer) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let at = |degrees: f32| {
        let radians = degrees.to_radians();
        [radians.cos(), radians.sin()]
    };
    writer
        .commit(vec![
            create(NOTES),
            note(1, "hen", Some(at(0.0))),
            note(2, "hen", Some(at(36.0))),
            note(3, "hen", Some(at(72.0))),
            note(4, "fox fox fox", Some(at(108.0))),
            note(5, "fox fox", Some(at(144.0))),
            note(6, "a fox", None),
        ])
        .await
        .unwrap();
    (cluster, writer)
}

const EAST: [f32; 2] = [1.0, 0.0];

#[tokio::test]
async fn the_vector_leg_is_the_nearest_candidates_whatever_the_keywords_make_of_them() {
    let (_cluster, writer) = notes().await;
    writer.partition().read(|state| {
        let mut query = Hybrid::matching("fox", Some(&EAST), 3);
        query.candidates = 4;
        query.alpha = 0.3;
        let mut work = Work::default();
        let (fused, leg) = state
            .hybrid_with_leg(&name(NOTES), &query, &mut work)
            .unwrap();
        let ids: Vec<_> = leg.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            ids,
            [id(1), id(2), id(3), id(4)],
            "nearest first, 4 of them"
        );
        assert!(leg.windows(2).all(|pair| pair[0].1 <= pair[1].1));
        assert!(leg[0].1.abs() < 1e-6, "{leg:?}");
        // The keywords, weighing most, put the foxes first: the fused answer
        // is not the leg.
        assert_ne!(
            fused.iter().map(|f| f.object.id).collect::<Vec<_>>()[..3],
            ids[..3]
        );
        // Every fused row that has a distance was in the leg, at that distance.
        for found in &fused {
            if let Some(distance) = found.distance {
                assert!(leg.contains(&(found.object.id, distance)), "{found:?}");
            }
        }
        // And the same fused answer as `hybrid_counted` gives.
        let plain = state
            .hybrid_counted(&name(NOTES), &query, &mut Work::default())
            .unwrap();
        assert_eq!(fused, plain);
    });
}

#[tokio::test]
async fn a_search_without_a_vector_or_a_weight_on_one_has_no_vector_leg() {
    let (_cluster, writer) = notes().await;
    writer.partition().read(|state| {
        let words = Hybrid::matching("fox", None, 3);
        let (fused, leg) = state
            .hybrid_with_leg(&name(NOTES), &words, &mut Work::default())
            .unwrap();
        assert!(!fused.is_empty() && leg.is_empty());
        let mut weightless = Hybrid::matching("fox", Some(&EAST), 3);
        weightless.alpha = 0.0;
        let (_, leg) = state
            .hybrid_with_leg(&name(NOTES), &weightless, &mut Work::default())
            .unwrap();
        assert!(leg.is_empty(), "alpha 0 does not run it");
    });
}

#[tokio::test]
async fn the_leg_is_the_same_under_either_fusion_and_is_never_longer_than_its_pool() {
    let (_cluster, writer) = notes().await;
    writer.partition().read(|state| {
        let mut legs = Vec::new();
        for fusion in [Fusion::default(), Fusion::Ranked] {
            let mut query = Hybrid::matching("fox", Some(&EAST), 2);
            query.fusion = fusion;
            query.candidates = 3;
            let (_, leg) = state
                .hybrid_with_leg(&name(NOTES), &query, &mut Work::default())
                .unwrap();
            assert_eq!(leg.len(), 3);
            legs.push(leg);
        }
        assert_eq!(legs[0], legs[1]);
    });
}
