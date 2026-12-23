//! A load balancer as Swarm's mesh is one: new connections go in turn to
//! the nodes whose `/health/ready` answers, and to no other.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// How often each node is asked whether it is ready.
const CHECKED_EVERY: Duration = Duration::from_millis(100);

/// What clients were answered through the balancer: every try of every
/// request, a retried one once for each.
#[derive(Debug, Default, Clone)]
pub struct Tries {
    pub answered: u64,
    /// Answers that make a client try again (429 and 5xx), by status and
    /// message.
    pub refused: BTreeMap<String, u64>,
    /// Requests whose connection closed with no answer.
    pub dropped: u64,
}

#[derive(Default)]
struct Backends {
    tries: Mutex<Tries>,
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

    /// The tries since this was last asked.
    pub fn taken(&self) -> Tries {
        std::mem::take(&mut *self.backends.tries.lock().unwrap())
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
    while let Ok((near, _)) = listener.accept().await {
        let next = {
            let ready = backends.ready.lock().unwrap();
            let at = turn.fetch_add(1, Ordering::Relaxed);
            ready.get(at % ready.len().max(1)).cloned()
        };
        // With no node ready, the connection is closed.
        let Some(url) = next else {
            backends.tries.lock().unwrap().dropped += 1;
            continue;
        };
        tokio::spawn(carry(near, url, backends.clone()));
    }
}

/// Carry one connection to the node at `url`, noting how each request on it
/// was answered.
async fn carry(near: TcpStream, url: String, backends: Arc<Backends>) {
    let Ok(far) = TcpStream::connect(url.trim_start_matches("http://")).await else {
        backends.tries.lock().unwrap().dropped += 1;
        return;
    };
    let (mut from_near, mut to_near) = near.into_split();
    let (mut from_far, mut to_far) = far.into_split();
    // Whether a request has gone up that nothing has come back for.
    let waiting = AtomicBool::new(false);
    let up = async {
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let read = from_near.read(&mut buffer).await.unwrap_or(0);
            if read == 0 {
                return false;
            }
            waiting.store(true, Ordering::SeqCst);
            if to_far.write_all(&buffer[..read]).await.is_err() {
                return true;
            }
        }
    };
    let down = async {
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let read = from_far.read(&mut buffer).await.unwrap_or(0);
            if read == 0 {
                return true;
            }
            if buffer.starts_with(b"HTTP/1.1 ") {
                waiting.store(false, Ordering::SeqCst);
                note(&backends, &buffer[..read]);
            }
            if to_near.write_all(&buffer[..read]).await.is_err() {
                return false;
            }
        }
    };
    let node_closed = tokio::select! {
        closed = up => closed,
        closed = down => closed,
    };
    if node_closed && waiting.load(Ordering::SeqCst) {
        backends.tries.lock().unwrap().dropped += 1;
    }
}

/// Note one answer, given as the first piece of it.
fn note(backends: &Backends, answer: &[u8]) {
    let answer = String::from_utf8_lossy(answer);
    let status = answer.split_whitespace().nth(1).unwrap_or_default();
    let mut tries = backends.tries.lock().unwrap();
    tries.answered += 1;
    if status == "429" || status.starts_with('5') {
        let message = answer
            .split_once("\"message\":\"")
            .and_then(|(_, rest)| rest.split_once('"'))
            .map_or("", |(message, _)| message);
        // Tenant names differ from run to run.
        let message: Vec<&str> = message
            .split(' ')
            .map(|word| {
                if word.starts_with('t') && word.contains('-') {
                    "T"
                } else {
                    word
                }
            })
            .collect();
        let refused = format!("{status} {}", message.join(" "));
        *tries.refused.entry(refused).or_default() += 1;
    }
}
