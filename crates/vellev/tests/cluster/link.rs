//! A TCP forwarder a test can stall or cut, standing for the network between
//! two parties.

use std::net::TcpListener as Probe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Open,
    /// Nothing passes, and nothing is lost: what was sent arrives once the
    /// link opens, even if its sender has given up and gone.
    Stalled,
    /// Every connection is closed, and each new one at once.
    Cut,
}

/// What stalls a link as it is about to pass, if anything.
type Trap = Arc<Mutex<Option<Vec<u8>>>>;

pub struct Link {
    pub address: String,
    state: Arc<watch::Sender<State>>,
    trap: Trap,
    /// Pieces held while stalled, and connections closed for being cut.
    affected: Arc<AtomicU64>,
    accepting: tokio::task::JoinHandle<()>,
}

/// An address nothing listens on, for a node to listen on and come back to:
/// below the ports the system gives connections of its own, so that none
/// takes it while the node is down.
pub fn free_address() -> String {
    loop {
        let port = 20_000 + (uuid::Uuid::new_v4().as_u128() % 10_000) as u16;
        let address = format!("127.0.0.1:{port}");
        if Probe::bind(&address).is_ok() {
            return address;
        }
    }
}

impl Link {
    pub async fn to(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let state = Arc::new(watch::Sender::new(State::Open));
        let trap = Trap::default();
        let (watched, stalls, trapped) = (state.clone(), state.clone(), trap.clone());
        let affected = Arc::new(AtomicU64::new(0));
        let (upstream, counted) = (upstream.to_string(), affected.clone());
        let accepting = tokio::spawn(async move {
            loop {
                let near = accept(&listener).await;
                let sprung = Some((trapped.clone(), stalls.clone()));
                let watched = watched.subscribe();
                let carried = carry(near, upstream.clone(), watched, counted.clone(), sprung);
                tokio::spawn(carried);
            }
        });
        Self {
            address,
            state,
            trap,
            affected,
            accepting,
        }
    }

    pub fn set(&self, state: State) {
        self.state.send_replace(state);
    }

    /// Stall as the first piece holding `needle` is about to go up, so that
    /// what carries it is on the way and not delivered.
    pub fn stall_at(&self, needle: &str) {
        *self.trap.lock().unwrap() = Some(needle.as_bytes().to_vec());
    }

    /// Wait until the link has stalled.
    pub async fn stalled(&self) {
        let mut state = self.state.subscribe();
        state
            .wait_for(|state| *state == State::Stalled)
            .await
            .unwrap();
    }

    /// How much the link's faults have touched so far.
    pub fn affected(&self) -> u64 {
        self.affected.load(Ordering::SeqCst)
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        self.accepting.abort();
        self.set(State::Cut);
    }
}

/// The next connection. A failure to take one is waited out: a link that
/// gave up listening would be a fault no test put there.
async fn accept(listener: &TcpListener) -> TcpStream {
    loop {
        match listener.accept().await {
            Ok((near, _)) => return near,
            Err(error) => {
                eprintln!("a link could not accept: {error}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}

async fn carry(
    near: TcpStream,
    upstream: String,
    state: watch::Receiver<State>,
    affected: Arc<AtomicU64>,
    sprung: Option<(Trap, Arc<watch::Sender<State>>)>,
) {
    if *state.borrow() == State::Cut {
        affected.fetch_add(1, Ordering::SeqCst);
        return;
    }
    let Ok(far) = TcpStream::connect(&upstream).await else {
        return;
    };
    let (from_near, to_near) = near.into_split();
    let (from_far, to_far) = far.into_split();
    // Each way on its own, so that one side going away drops nothing still
    // held on its way to the other.
    let up = pump(from_near, to_far, state.clone(), affected.clone(), sprung);
    tokio::spawn(up);
    tokio::spawn(pump(from_far, to_near, state, affected, None));
}

async fn pump(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut state: watch::Receiver<State>,
    affected: Arc<AtomicU64>,
    sprung: Option<(Trap, Arc<watch::Sender<State>>)>,
) {
    let mut cut = state.clone();
    let carried = async {
        let mut buffer = vec![0; 64 * 1024];
        loop {
            let read = from.read(&mut buffer).await.unwrap_or(0);
            if read == 0 {
                return;
            }
            if let Some((trap, stalls)) = &sprung {
                let mut trap = trap.lock().unwrap();
                let holds = |needle: &Vec<u8>| {
                    buffer[..read]
                        .windows(needle.len())
                        .any(|piece| piece == needle)
                };
                if trap.as_ref().is_some_and(holds) {
                    *trap = None;
                    stalls.send_replace(State::Stalled);
                }
            }
            if *state.borrow() == State::Stalled {
                affected.fetch_add(1, Ordering::SeqCst);
            }
            if state.wait_for(|s| *s != State::Stalled).await.is_err() {
                return;
            }
            if to.write_all(&buffer[..read]).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = carried => {}
        _ = cut.wait_for(|state| *state == State::Cut) => {
            affected.fetch_add(1, Ordering::SeqCst);
        }
    }
}
