//! A test binary of its own: which crypto provider rustls uses is set once a
//! process, so another test could set it first and hide a failure to.

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use vellev_storage::coordinator::PostgresCoordinator;

/// With two providers in the build, rustls picks neither by itself, and sqlx
/// relies on it to under `sslmode=verify-ca`: connecting must fail on what the
/// server does, not panic.
#[tokio::test]
async fn connecting_under_verify_ca_does_not_panic() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            // Asked for TLS, say yes, and hang up.
            let (mut near, _) = listener.accept().await.unwrap();
            let mut asked = [0; 8];
            near.read_exact(&mut asked).await.unwrap();
            near.write_all(b"S").await.unwrap();
        }
    });
    let url = format!("postgres://u:p@127.0.0.1:{port}/db?sslmode=verify-ca");
    let refused = PostgresCoordinator::connect(&url, 1, Duration::from_secs(5)).await;
    assert!(refused.is_err());
}
