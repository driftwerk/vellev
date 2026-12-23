//! An exact scan taken in steps: the true nearest rows of a collection,
//! found a few rows at a time so that the state's lock is let go between
//! steps. Each of these small partitions is searched exactly by `search`
//! too (no layer is large enough to shortlist), through the filter's
//! indexes: the scan, which reads each row's own properties, must give the
//! same rows in the same order, at the same distances.

mod common;

use common::*;
use vellev_storage::Query;

const NOTES: &str = "notes";

fn row(object: u128, n: i64, vector: [f32; 2], tag: &str) -> Mutation {
    Mutation::Upsert {
        collection: name(NOTES),
        id: ObjectId(uuid::Uuid::from_u128(object)),
        // `score` is on two rows in three, and a number of two kinds.
        properties: match object % 3 {
            0 => json!({ "title": "row", "n": n, "tags": [tag] }),
            1 => json!({ "title": "row", "n": n, "tags": [tag], "score": n as f64 * 0.5 }),
            _ => json!({ "title": "row", "n": n, "tags": [tag], "score": (object % 11) as f64 }),
        }
        .as_object()
        .unwrap()
        .clone(),
        vector: Some(vector.to_vec()),
        only_if_version: None,
    }
}

/// Two segments and a memtable, with objects rewritten and deleted across
/// them, and rows of one vector, so that ties are cut by object id.
async fn history() -> (Cluster, Writer) {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let mut random = Random(5);
    let mut first = vec![create(NOTES)];
    for object in 1..=150u128 {
        let at = random.vector(2);
        let vector = if object % 7 == 0 {
            [1.0, 0.5]
        } else {
            [at[0], at[1]]
        };
        first.push(row(
            object,
            (object % 5) as i64,
            vector,
            ["a", "b", "c"][object as usize % 3],
        ));
    }
    writer.commit(first).await.unwrap();
    writer.flush().await.unwrap();
    let mut second = Vec::new();
    for object in 100..=220u128 {
        let at = random.vector(2);
        let vector = if object % 7 == 0 {
            [1.0, 0.5]
        } else {
            [at[0], at[1]]
        };
        second.push(row(
            object,
            (object % 4) as i64,
            vector,
            ["a", "b"][object as usize % 2],
        ));
    }
    writer.commit(second).await.unwrap();
    writer.flush().await.unwrap();
    let mut third = vec![delete_of(3), delete_of(120)];
    for object in 200..=260u128 {
        let at = random.vector(2);
        third.push(row(object, (object % 3) as i64, [at[0], at[1]], "c"));
    }
    writer.commit(third).await.unwrap();
    (cluster, writer)
}

fn delete_of(object: u128) -> Mutation {
    Mutation::Delete {
        collection: name(NOTES),
        id: ObjectId(uuid::Uuid::from_u128(object)),
        only_if_version: None,
    }
}

fn filters() -> Vec<Option<Filter>> {
    let n = |n: i64| json!(n);
    vec![
        None,
        Some(Filter::Eq {
            property: "n".into(),
            value: n(2),
        }),
        Some(Filter::Ne {
            property: "n".into(),
            value: n(2),
        }),
        Some(Filter::Gt {
            property: "n".into(),
            value: n(1),
        }),
        Some(Filter::Lte {
            property: "n".into(),
            value: n(1),
        }),
        Some(Filter::Eq {
            property: "tags".into(),
            value: json!("c"),
        }),
        Some(Filter::Not(Box::new(Filter::Eq {
            property: "tags".into(),
            value: json!("a"),
        }))),
        Some(Filter::Or(vec![
            Filter::Eq {
                property: "n".into(),
                value: n(0),
            },
            Filter::And(vec![
                Filter::Eq {
                    property: "tags".into(),
                    value: json!("b"),
                },
                Filter::Gte {
                    property: "n".into(),
                    value: n(3),
                },
            ]),
        ])),
        Some(Filter::IsNull {
            property: "score".into(),
        }),
        Some(Filter::Or(vec![])),
        Some(Filter::And(vec![])),
        Some(Filter::Eq {
            property: "n".into(),
            value: n(99),
        }),
    ]
}

fn exact(
    state: &State,
    query: &[f32],
    limit: usize,
    filter: Option<&Filter>,
    bytes: usize,
) -> Vec<(ObjectId, f32)> {
    let mut scan = state
        .exact_scan(&name(NOTES), query, limit, filter)
        .unwrap();
    let mut steps = 0;
    while !state.exact_step(&mut scan, bytes) {
        steps += 1;
        assert!(steps < 10_000, "a scan that does not end");
    }
    scan.nearest()
}

fn searched(
    state: &State,
    query: &[f32],
    limit: usize,
    filter: Option<&Filter>,
) -> Vec<(ObjectId, f32)> {
    let query = Query {
        filter,
        ..Query::nearest(query, limit)
    };
    state
        .search(&name(NOTES), &query)
        .unwrap()
        .into_iter()
        .map(|hit| (hit.object.id, hit.distance))
        .collect()
}

#[tokio::test]
async fn a_scan_in_steps_gives_what_an_exact_search_gives_whatever_the_step() {
    let (_cluster, writer) = history().await;
    writer.partition().read(|state| {
        for query in [[1.0f32, 0.5], [-0.3, 0.9], [0.0, -1.0]] {
            for filter in filters() {
                for limit in [1usize, 10, 400] {
                    let wanted = searched(state, &query, limit, filter.as_ref());
                    for bytes in [1usize, 8 * 3, 8 * 50, usize::MAX] {
                        let found = exact(state, &query, limit, filter.as_ref(), bytes);
                        assert_eq!(
                            found, wanted,
                            "{query:?} {filter:?} limit {limit} step {bytes}"
                        );
                    }
                }
            }
        }
        assert!(!searched(state, &[1.0, 0.5], 10, None).is_empty());
    });
}

#[tokio::test]
async fn rows_of_one_vector_are_in_object_id_order_and_shadowed_rows_are_not_seen() {
    let (_cluster, writer) = history().await;
    writer.partition().read(|state| {
        let found = exact(state, &[1.0, 0.5], 40, None, 8 * 5);
        let tied: Vec<ObjectId> = found
            .iter()
            .take_while(|(_, distance)| *distance == found[0].1)
            .map(|(id, _)| *id)
            .collect();
        assert!(
            tied.len() > 5,
            "{} rows at distance {}",
            tied.len(),
            found[0].1
        );
        assert!(tied.windows(2).all(|pair| pair[0] < pair[1]), "{tied:?}");
        let mut seen = BTreeSet::new();
        for (id, _) in &found {
            assert!(
                seen.insert(*id),
                "{id:?} twice: a rewritten row was read as well as its replacement"
            );
        }
        assert!(
            !found
                .iter()
                .any(|(id, _)| *id == ObjectId(uuid::Uuid::from_u128(3))),
            "deleted"
        );
    });
}

/// A step examines about `bytes` of vectors, and never fewer than a row, so
/// that a lock is held for a bounded time and a scan always goes on.
#[tokio::test]
async fn a_step_examines_rows_in_proportion_to_the_bytes_it_is_given() {
    let (_cluster, writer) = history().await;
    writer.partition().read(|state| {
        for (bytes, rows) in [
            (0usize, 1u64),
            (1, 1),
            (8, 1),
            (15, 1),
            (16, 2),
            (8 * 25, 25),
        ] {
            let mut scan = state
                .exact_scan(&name(NOTES), &[1.0, 0.5], 10, None)
                .unwrap();
            let before = scan.examined();
            let done = state.exact_step(&mut scan, bytes);
            assert!(!done, "far more rows than one step");
            assert_eq!(
                scan.examined() - before,
                rows,
                "{bytes} bytes of 2-dimension vectors"
            );
        }
        let mut scan = state
            .exact_scan(&name(NOTES), &[1.0, 0.5], 10, None)
            .unwrap();
        while !state.exact_step(&mut scan, usize::MAX) {}
        let live = state.count(&name(NOTES)) as u64;
        assert!(live > 200);
        assert!(
            scan.examined() >= live,
            "every row of every layer, shadowed and dead too: {} of {live} live",
            scan.examined()
        );
        assert!(
            state.exact_step(&mut scan, 8),
            "a finished scan stays finished"
        );
    });
}

#[tokio::test]
async fn a_scan_of_what_is_not_there_or_does_not_fit_is_refused() {
    let (_cluster, writer) = history().await;
    writer.partition().read(|state| {
        assert!(state
            .exact_scan(&name("other"), &[1.0, 0.5], 10, None)
            .is_err());
        assert!(state
            .exact_scan(&name(NOTES), &[1.0, 0.5, 0.0], 10, None)
            .is_err());
        let unknown = Filter::Eq {
            property: "nope".into(),
            value: json!(1),
        };
        assert!(state
            .exact_scan(&name(NOTES), &[1.0, 0.5], 10, Some(&unknown))
            .is_err());
        let none = exact(state, &[1.0, 0.5], 0, None, 64);
        assert!(none.is_empty(), "limit 0");
    });
}

/// R6: what a writer waits for is one step, not a layer. A step looks at
/// the rows its bytes cover, whatever the layer's size: so the most rows
/// any step of a scan looks at is the budget's, and the steps number the
/// layer's rows over that. These are asserted. The time of the longest
/// step is measured and printed (`-- --nocapture`), for the figure the
/// sampler chooses to be read off a run, and held to a bound only wide
/// enough for a loaded runner: it is a smoke check that a step is not the
/// layer, not a measurement.
#[tokio::test]
async fn a_step_looks_at_the_rows_its_bytes_cover_whatever_the_size_of_the_layer() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let dimensions: usize = 768;
    let mut schema = schema(NOTES);
    schema.embedding.dimensions = dimensions as u32;
    writer
        .commit(vec![Mutation::CreateCollection(Box::new(schema))])
        .await
        .unwrap();
    let mut random = Random(9);
    let rows: u64 = 4_000;
    for batch in 0..4u128 {
        let batch_rows = (0..1_000u128)
            .map(|n| Mutation::Upsert {
                collection: name(NOTES),
                id: ObjectId(uuid::Uuid::from_u128(batch * 1_000 + n)),
                properties: json!({ "title": "row", "n": n as i64 })
                    .as_object()
                    .unwrap()
                    .clone(),
                vector: Some(random.vector(dimensions)),
                only_if_version: None,
            })
            .collect();
        writer.commit(batch_rows).await.unwrap();
    }
    writer.flush().await.unwrap();
    let query = random.vector(dimensions);
    let budget = 256 * 1024;
    let per_step = (budget / (dimensions * 4)) as u64;
    let mut longest = std::time::Duration::ZERO;
    let mut most_rows = 0;
    let mut steps = 0u64;
    let mut scan = writer
        .partition()
        .read(|state| state.exact_scan(&name(NOTES), &query, 10, None))
        .unwrap();
    loop {
        let before = scan.examined();
        let began = std::time::Instant::now();
        let done = writer
            .partition()
            .read(|state| state.exact_step(&mut scan, budget));
        longest = longest.max(began.elapsed());
        most_rows = most_rows.max(scan.examined() - before);
        steps += 1;
        if done {
            break;
        }
    }
    println!("{steps} steps of {budget} bytes over {rows} rows of {dimensions} dimensions: the longest took {longest:?}");
    assert_eq!(most_rows, per_step, "a step looks at what its bytes cover");
    assert!(
        steps >= rows / per_step && steps <= rows / per_step + 3,
        "{steps} steps of {per_step} rows over {rows}"
    );
    assert_eq!(scan.examined(), rows);
    assert!(
        longest < std::time::Duration::from_millis(250),
        "{longest:?}"
    );
}

/// How many rows a scan will have to look at is known before the first
/// step, per collection: the rows of the collection in every layer, dead
/// or shadowed ones among them (an upper bound of what it scores), and none
/// of another collection's, which share the partition.
#[tokio::test]
async fn a_scan_says_how_many_rows_of_its_collection_it_will_look_at_before_it_begins() {
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    let mut batch = vec![create(NOTES), create("other")];
    for object in 1..=30u8 {
        batch.push(upsert(NOTES, object, 1));
    }
    for object in 31..=50u8 {
        batch.push(upsert("other", object, 1));
    }
    writer.commit(batch).await.unwrap();
    writer.flush().await.unwrap();
    writer
        .commit(vec![upsert(NOTES, 1, 2), delete(NOTES, 2)])
        .await
        .unwrap();
    writer.partition().read(|state| {
        let scan = state
            .exact_scan(&name(NOTES), &[1.0, 0.5], 10, None)
            .unwrap();
        // Thirty in the segment, a rewrite of one and a delete's row in the
        // memtable: the rows there are, live or not.
        assert!(
            (30..=33).contains(&scan.candidates()),
            "{} candidates",
            scan.candidates()
        );
        let other = state
            .exact_scan(&name("other"), &[1.0, 0.5], 10, None)
            .unwrap();
        assert_eq!(other.candidates(), 20);
        let mut scan = scan;
        while !state.exact_step(&mut scan, usize::MAX) {}
        assert!(scan.examined() >= scan.candidates());
    });
}
