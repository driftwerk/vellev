//! A load balancer as Swarm's mesh is one: new connections go in turn to
//! the nodes whose `/health/ready` answers, and to no other.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream};

/// How often each node is asked whether it is ready.
const CHECKED_EVERY: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Backends {
    /// Every node's URL, ready or not.
    all: Mutex<Vec<String>>,
    ready: Mutex<Vec<String>>,
}

pub struct Balancer {
    pub url: String,
    backends: Arc<Backends>,
    tasks: [tokio::task::JoinHandle<()>; 2],
}

impl Balancer {
    pub async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let backends = Arc::new(Backends::default());
        let tasks = [
            tokio::spawn(check(backends.clone())),
            tokio::spawn(route(listener, backends.clone())),
        ];
        Self {
            url,
            backends,
            tasks,
        }
    }

    pub fn add(&self, url: &str) {
        self.backends.all.lock().unwrap().push(url.to_string());
    }

    pub fn remove(&self, url: &str) {
        self.backends.all.lock().unwrap().retain(|u| u != url);
        self.backends.ready.lock().unwrap().retain(|u| u != url);
    }
}

impl Drop for Balancer {
    fn drop(&mut self) {
        self.tasks.iter().for_each(|task| task.abort());
    }
}

async fn check(backends: Arc<Backends>) {
    let http = reqwest::Client::new();
    loop {
        let all = backends.all.lock().unwrap().clone();
        let mut ready = Vec::new();
        for url in all {
            let asked = http
                .get(format!("{url}/health/ready"))
                .timeout(Duration::from_secs(1))
                .send()
                .await;
            if asked.is_ok_and(|answer| answer.status().is_success()) {
                ready.push(url);
            }
        }
        *backends.ready.lock().unwrap() = ready;
        tokio::time::sleep(CHECKED_EVERY).await;
    }
}

async fn route(listener: TcpListener, backends: Arc<Backends>) {
    let turn = AtomicUsize::new(0);
    while let Ok((mut near, _)) = listener.accept().await {
        let next = {
            let ready = backends.ready.lock().unwrap();
            let at = turn.fetch_add(1, Ordering::Relaxed);
            ready.get(at % ready.len().max(1)).cloned()
        };
        // With no node ready, the connection is closed.
        let Some(url) = next else { continue };
        tokio::spawn(async move {
            let address = url.trim_start_matches("http://");
            if let Ok(mut far) = TcpStream::connect(address).await {
                let _ = tokio::io::copy_bidirectional(&mut near, &mut far).await;
            }
        });
    }
}
