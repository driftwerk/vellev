//! PROTOTYPE (DW-1113). The stand-in, over TLS in a process of its own so
//! that what it holds is not counted with the client's; and the client's
//! handle on that process.

use std::io::{BufRead, BufReader, Write as _};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio_rustls::rustls::{crypto::ring, ClientConfig, RootCertStore, ServerConfig};

use crate::s3::{answer, Store};

/// The connections to `port` the kernel holds as established at this end,
/// each by the state of its client's end (`01` established, `04`/`05` closed
/// by the client and not yet seen here, `--` gone).
fn established(port: u16) -> Vec<String> {
    let local = format!(":{port:04X}");
    let tables: String = ["/proc/net/tcp", "/proc/net/tcp6"]
        .iter()
        .filter_map(|table| std::fs::read_to_string(table).ok())
        .collect();
    let rows: Vec<Vec<&str>> = tables
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .filter(|fields| fields.len() > 3)
        .collect();
    rows.iter()
        .filter(|row| row[1].ends_with(&local) && row[3] == "01")
        .map(|row| {
            let client = rows
                .iter()
                .find(|other| other[1] == row[2] && other[2] == row[1]);
            client.map_or("--", |other| other[3]).to_string()
        })
        .collect()
}

/// Serve until the parent closes stdin. Says `PORT CERT` on stdout, and
/// answers each line `most` with the most connections seen open.
pub async fn serve(latency: Duration, link: usize, own: usize) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let der = cert.cert.der().clone();
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()));
    let config = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![der.clone()], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let store = Arc::new(Store::over(latency, link, own));
    let hex: String = der.iter().map(|b| format!("{b:02x}")).collect();
    println!("{port} {hex}");
    std::io::stdout().flush().unwrap();

    let asked = store.clone();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let Ok(line) = line else { break };
            if line == "now" {
                println!("{}", established(port).len());
                std::io::stdout().flush().unwrap();
            }
            if line == "deletes" {
                let (singles, bulks, most) = *asked.deletes.lock().unwrap();
                println!("{singles} {bulks} {most}");
                std::io::stdout().flush().unwrap();
            }
            if line == "most" {
                let most = std::mem::take(&mut *asked.most_open.lock().unwrap());
                println!("{} {}", most.len(), most.join(","));
                std::io::stdout().flush().unwrap();
            }
        }
        std::process::exit(0);
    });

    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            continue;
        };
        let now = established(port);
        {
            let mut most = store.most_open.lock().unwrap();
            if now.len() > most.len() {
                *most = now;
            }
        }
        let (acceptor, store) = (acceptor.clone(), store.clone());
        tokio::spawn(async move {
            let Ok(stream) = acceptor.accept(tcp).await else {
                return;
            };
            let service = hyper::service::service_fn(move |request| answer(store.clone(), request));
            let _ = hyper::server::conn::http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

/// The stand-in as a child process.
pub struct Standin {
    child: Child,
    ask: ChildStdin,
    said: BufReader<ChildStdout>,
    pub url: String,
    pub tls: Arc<ClientConfig>,
}

impl Standin {
    /// Answering `latency_ms` late, at `link` MiB a second each way and `own`
    /// to a request; 0 for no limit.
    pub fn start(latency_ms: u64, link: usize, own: usize) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("serve")
            .arg(latency_ms.to_string())
            .arg(link.to_string())
            .arg(own.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("the stand-in starts");
        let ask = child.stdin.take().unwrap();
        let mut said = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        said.read_line(&mut line).unwrap();
        let (port, hex) = line.trim().split_once(' ').expect("port and certificate");
        let der: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from(der)).unwrap();
        let tls = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        Self {
            child,
            ask,
            said,
            url: format!("https://localhost:{port}"),
            tls: Arc::new(tls),
        }
    }

    /// The connections the stand-in holds open now.
    pub fn open_now(&mut self) -> usize {
        writeln!(self.ask, "now").unwrap();
        let mut line = String::new();
        self.said.read_line(&mut line).unwrap();
        line.trim().parse().unwrap()
    }

    /// Single `DELETE`s, bulk requests and the most keys in one of those,
    /// since the stand-in began.
    pub fn deletes(&mut self) -> (usize, usize, usize) {
        writeln!(self.ask, "deletes").unwrap();
        let mut line = String::new();
        self.said.read_line(&mut line).unwrap();
        let mut said = line.split_whitespace().map(|n| n.parse().unwrap());
        let mut next = || said.next().expect("three counts");
        (next(), next(), next())
    }

    /// The most connections the stand-in saw open since last asked, and the
    /// state of each one's client end when it did.
    pub fn most_open(&mut self) -> (usize, String) {
        writeln!(self.ask, "most").unwrap();
        let mut line = String::new();
        self.said.read_line(&mut line).unwrap();
        let (most, states) = line.trim().split_once(' ').unwrap_or((line.trim(), ""));
        (most.parse().unwrap(), states.to_string())
    }
}

impl Drop for Standin {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
