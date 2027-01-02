//! A tenant made to wait after panics, as its operator sees it. Alone in its
//! file, and so in its process, as what is logged is listened for on one
//! thread (see `logging.rs`).

mod common;

use std::time::Duration;

use common::*;

#[tokio::test]
async fn a_tenant_waiting_is_counted_until_its_wait_ends_and_its_open_s_panic_logged() {
    use tracing_subscriber::layer::SubscriberExt;
    let logged = Logged::default();
    let _listening =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(logged.clone()));
    let served = Cluster::new()
        .serve_unstarted_with(|settings| settings)
        .await;
    let waiting = || {
        let metrics = served.app.metrics().encoded();
        sample(&metrics, "vellev_tenants_waiting_to_reopen", &[])
    };
    assert_eq!(waiting(), Some(0.0), "there from the start");
    let _stopped = clock_stopped();

    open_panics(&served.node, "acme").await;
    assert_eq!(waiting(), Some(0.0), "made to wait after one panic");
    open_panics(&served.node, "acme").await;
    assert_eq!(waiting(), Some(1.0));
    // Nobody asks for it meanwhile.
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(waiting(), Some(0.0), "counted past its wait");

    let said = logged.0.lock().unwrap().clone();
    assert!(
        said.iter()
            .any(|line| line.contains("open panicked") && line.contains("tenant=acme")),
        "{said:?}"
    );
}
