mod common;

use common::*;

/// Scratch: ordinary small writes, to count instructions of under callgrind.
#[tokio::test]
async fn small_writes() {
    let rounds: usize = std::env::var("ROUNDS").map_or(0, |n| n.parse().unwrap());
    let cluster = Cluster::new().await;
    let writer = cluster.writer().await;
    writer
        .commit(vec![Mutation::CreateCollection(Box::new(schema("notes")))])
        .await
        .unwrap();
    for round in 0..rounds {
        let mutations: Vec<Mutation> = (0..10u8)
            .map(|n| Mutation::Upsert {
                collection: name("notes"),
                id: id(n),
                properties: json!({ "title": format!("title {round}"), "n": n, "tags": ["a", "b"] })
                    .as_object()
                    .unwrap()
                    .clone(),
                vector: Some(vec![1.0, 2.0]),
                only_if_version: None,
            })
            .collect();
        std::hint::black_box(writer.foreseen(&mutations));
        writer.commit(mutations).await.unwrap();
    }
}
