//! `vellev serve --secrets-fd 3` as a supervisor really starts it: the
//! read end of a pipe put on descriptor 3 across an exec (as `dup2` leaves
//! it, not close-on-exec), with the payload written and the write end
//! closed before the node starts.
#![cfg(unix)]

use std::io::Write;
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Command, Output};

fn framed(payload: &[u8]) -> Vec<u8> {
    let mut out = (payload.len() as u32).to_be_bytes().to_vec();
    out.extend_from_slice(payload);
    out
}

/// Held from making a pipe until the child using it has started: on macOS
/// a pipe is made close-on-exec only after it is made, so a test starting
/// a child alongside could inherit another's write end, and that node
/// would never see its pipe end (as a supervisor's `SPAWNS` guards).
static SPAWNS: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// What a reader of one of the node's outputs sends: each line as it
/// comes, then how the read ended.
enum Said {
    Line(String),
    End(std::io::Result<()>),
}

/// Reads `from` line by line on a thread of its own, so a child saying a
/// lot can't block on a full pipe. Lines are read as bytes and shown
/// lossily, so one that isn't UTF-8 stops nothing, and only their line
/// ending is taken off; bytes read before a failed read are still sent.
fn lines(from: impl std::io::Read + Send + 'static) -> std::sync::mpsc::Receiver<Said> {
    use std::io::BufRead;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut from = std::io::BufReader::new(from);
        let mut line = Vec::new();
        loop {
            line.clear();
            // `read_until` retries an interrupted read itself.
            let read = from.read_until(b'\n', &mut line);
            if !line.is_empty() {
                let text = String::from_utf8_lossy(&line);
                let text = match text.strip_suffix('\n') {
                    Some(text) => text.strip_suffix('\r').unwrap_or(text),
                    None => &text,
                };
                if tx.send(Said::Line(text.to_owned())).is_err() {
                    break;
                }
            }
            let said = match read {
                Ok(0) => Said::End(Ok(())),
                Ok(_) => continue,
                Err(e) => Said::End(Err(e)),
            };
            let ended = matches!(said, Said::End(_));
            if tx.send(said).is_err() || ended {
                break;
            }
        }
    });
    rx
}

/// The rest of what `rx` says, after `got`, to its end: waited for ten
/// seconds at most, as the node has stopped and its ends close with it
/// unless something else kept a copy. Short of the end, it says why, with
/// what did come.
fn rest(rx: &std::sync::mpsc::Receiver<Said>, mut got: Vec<String>) -> Rest {
    use std::sync::mpsc::RecvTimeoutError;
    let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match rx.recv_timeout(end.saturating_duration_since(std::time::Instant::now())) {
            Ok(Said::Line(line)) => got.push(line),
            Ok(Said::End(Ok(()))) => return Ok(got),
            Ok(Said::End(Err(e))) => return Err((got, format!("reading it failed: {e}"))),
            Err(RecvTimeoutError::Timeout) => {
                return Err((got, "it stayed open after the node ended".into()));
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err((got, "its reader died".into()));
            }
        }
    }
}

/// What `rest` gives: one output's lines to its end, or short of the
/// end, what came and why no more did.
type Rest = Result<Vec<String>, (Vec<String>, String)>;

/// Whatever of one output came, for a failure's message.
fn shown(said: &Rest) -> String {
    match said {
        Ok(lines) => lines.join("\n"),
        Err((lines, why)) => format!("{} [{why}]", lines.join("\n")),
    }
}

/// Both outputs whole, or the test fails saying which isn't and why,
/// showing both and how the node ended.
fn outputs(out: Rest, err: Rest, how: &str) -> (String, String) {
    match (out, err) {
        (Ok(out), Ok(err)) => (out.join("\n"), err.join("\n")),
        (out, err) => panic!(
            "the node's output wasn't read to its end ({how}): stderr: {} stdout: {}",
            shown(&err),
            shown(&out)
        ),
    }
}

/// A started node, killed and reaped when dropped, so a test failing
/// before it stops it leaves nothing running.
struct Running(std::process::Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts the node with `payload` on descriptor 3 and only `env` in its
/// environment, and waits a minute at most for it to stop: a node that
/// wrongly took the payload would wait for its database for ever, so it is
/// then killed (and reaped) and the test fails, rather than hanging. Its
/// output is read while it runs, so a node saying a lot can't block on a
/// full pipe, and then to its end, for up to ten seconds each.
fn serve(payload: &[u8], env: &[(&str, &str)]) -> Output {
    let mut node = start(payload, env);
    let out = lines(node.0.stdout.take().unwrap());
    let err = lines(node.0.stderr.take().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let (status, stopped) = loop {
        match node.0.try_wait() {
            Ok(Some(status)) => break (status, true),
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            Ok(None) => {
                let _ = node.0.kill();
                break (node.0.wait().unwrap(), false);
            }
            Err(e) => panic!("waiting on the node failed: {e}"),
        }
    };
    let out = rest(&out, Vec::new());
    let err = rest(&err, Vec::new());
    assert!(
        stopped,
        "the node didn't stop within a minute and was killed: stderr: {} stdout: {}",
        shown(&err),
        shown(&out)
    );
    let (stdout, stderr) = outputs(out, err, &status.to_string());
    Output {
        status,
        stdout: stdout.into_bytes(),
        stderr: stderr.into_bytes(),
    }
}

/// Starts the node with `payload` on descriptor 3, listening on a port of
/// its own, with only `env` in its environment.
fn start(payload: &[u8], env: &[(&str, &str)]) -> Running {
    let spawns = SPAWNS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (reader, mut writer) = std::io::pipe().unwrap();
    writer.write_all(&framed(payload)).unwrap();
    drop(writer);
    let running = start_from(reader, env);
    drop(spawns);
    running
}

/// Starts the node with `reader` on descriptor 3; see [`start`].
fn start_from(reader: std::io::PipeReader, env: &[(&str, &str)]) -> Running {
    let from = reader.as_raw_fd();
    let mut command = Command::new(env!("CARGO_BIN_EXE_vellev"));
    command
        .args(["serve", "--store", "memory://", "--secrets-fd", "3"])
        .env_clear()
        .env("VELLEV_DATABASE_TIMEOUT_SECS", "2")
        .env("VELLEV_LISTEN", "127.0.0.1:0")
        .envs(env.iter().copied());
    // SAFETY: only `dup2` and `fcntl`, which are async-signal-safe, run
    // between fork and exec.
    unsafe {
        command.pre_exec(move || {
            let placed = if from == 3 {
                libc::fcntl(3, libc::F_SETFD, 0)
            } else {
                libc::dup2(from, 3)
            };
            if placed == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    drop(reader);
    Running(child)
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// A payload the node refuses fails the start with status 1, which a
/// supervisor tells from clap's 2 (a node too old for the flag), and the
/// reason names what is missing.
#[test]
fn a_refused_payload_fails_the_start_saying_why() {
    let output = serve(br#"{"VELLEV_API_KEYS":"k-fixture"}"#, &[]);
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let err = stderr(&output);
    assert!(err.contains("don't hold VELLEV_DATABASE_URL"), "{err}");
    assert!(!err.contains("k-fixture"), "{err}");
}

/// A secret also in the environment is refused, naming the variable only.
#[test]
fn a_secret_also_in_the_environment_is_refused() {
    let output = serve(
        br#"{"VELLEV_DATABASE_URL":"postgres://u:pw-fixture@127.0.0.1:1/db","VELLEV_API_KEYS":"k-fixture"}"#,
        &[("VELLEV_API_KEYS", "env-key-fixture")],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    let err = stderr(&output);
    assert!(err.contains("VELLEV_API_KEYS is also set"), "{err}");
    for secret in ["pw-fixture", "k-fixture", "env-key-fixture"] {
        assert!(!err.contains(secret), "{err}");
    }
}

/// The message of a line the node logged (its JSON log's
/// `fields.message`), and its `fields.error`, if any.
fn logged(line: &str) -> (String, String) {
    let line: serde_json::Value = serde_json::from_str(line).unwrap_or_default();
    let field = |name: &str| line["fields"][name].as_str().unwrap_or_default().to_owned();
    (field("message"), field("error"))
}

/// Why the good-payload test stopped watching the node's stdout.
enum Stop {
    Warned,
    Ended,
    Failed(std::io::Error),
    Minute,
    ReaderDied,
}

/// A good payload is taken: the node gets past the pipe, its checks and
/// its keys to listening, then tries its database (unreachable here) and
/// warns that it isn't ready, and neither secret shows in anything it
/// said. It is stopped only after that warning, whose error is the one
/// from connecting to Postgres with the URL that holds the password. That
/// shows this warning doesn't repeat the password or the key; whether an
/// error that quotes a URL would be redacted isn't tried here. The secrets
/// are checked as they are written, so a fixture must keep to characters
/// that JSON and URLs leave as they are.
#[test]
fn a_good_payload_is_taken_and_never_repeated() {
    let mut node = start(
        br#"{"VELLEV_DATABASE_URL":"postgres://u:pw-fixture@127.0.0.1:1/db","VELLEV_API_KEYS":"k-fixture"}"#,
        &[],
    );
    let out = lines(node.0.stdout.take().unwrap());
    let err = lines(node.0.stderr.take().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut said = Vec::new();
    let mut listening = false;
    let stop = loop {
        let left = deadline.saturating_duration_since(std::time::Instant::now());
        match out.recv_timeout(left) {
            Ok(Said::Line(line)) => {
                let (message, error) = logged(&line);
                said.push(line);
                listening |= message == "vellev listening";
                if listening
                    && message == "not ready yet"
                    && error.starts_with("connecting to Postgres")
                {
                    break Stop::Warned;
                }
            }
            Ok(Said::End(Ok(()))) => break Stop::Ended,
            Ok(Said::End(Err(e))) => break Stop::Failed(e),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break Stop::Minute,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break Stop::ReaderDied,
        }
    };
    let _ = node.0.kill();
    let status = node.0.wait().unwrap();
    let warned = matches!(stop, Stop::Warned);
    let (said, why) = match stop {
        Stop::Warned => (rest(&out, said), "after the warning"),
        Stop::Ended => (Ok(said), "its stdout ended"),
        Stop::Failed(e) => (
            Err((said, format!("reading it failed: {e}"))),
            "reading its stdout failed",
        ),
        Stop::Minute => (rest(&out, said), "a minute passed"),
        Stop::ReaderDied => (
            Err((said, "its reader died".into())),
            "its stdout's reader died",
        ),
    };
    let how = format!("{why}: {status}");
    let err = rest(&err, Vec::new());
    assert!(
        warned,
        "listened: {listening}, then warned that it couldn't reach Postgres: {warned} \
         ({how}): stderr: {} stdout: {}",
        shown(&err),
        shown(&said)
    );
    let (said, err) = outputs(said, err, &how);
    for secret in ["pw-fixture", "k-fixture"] {
        assert!(!said.contains(secret), "stdout: {said}");
        assert!(!err.contains(secret), "stderr: {err}");
    }
}

/// While the node waits for its secrets, another process of the same user
/// can't open the pipe through `/proc`; once they are read and the pipe is
/// closed, the node is as open to inspection as before (Desk Helper tells
/// its own node by `/proc/<pid>/cwd`).
#[cfg(target_os = "linux")]
#[test]
fn the_pipe_cannot_be_reopened_through_proc_while_it_is_read() {
    // SAFETY: reads this process's effective user.
    if unsafe { libc::geteuid() } == 0 {
        eprintln!("running as root, which reads any /proc entry: skipped");
        return;
    }
    let spawns = SPAWNS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (reader, mut writer) = std::io::pipe().unwrap();
    let mut node = start_from(reader, &[]);
    drop(spawns);
    let pipe = format!("/proc/{}/fd/3", node.0.id());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        match std::fs::read_link(&pipe) {
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => break,
            seen => assert!(
                std::time::Instant::now() < deadline,
                "the node's pipe stayed in reach: {seen:?}"
            ),
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    writer
        .write_all(&framed(
            br#"{"VELLEV_DATABASE_URL":"postgres://u:pw-fixture@127.0.0.1:1/db","VELLEV_API_KEYS":"k-fixture"}"#,
        ))
        .unwrap();
    drop(writer);
    let out = lines(node.0.stdout.take().unwrap());
    loop {
        match out.recv_timeout(std::time::Duration::from_secs(60)) {
            Ok(Said::Line(line)) if logged(&line).0 == "vellev listening" => break,
            Ok(Said::Line(_)) => {}
            _ => panic!("the node didn't listen"),
        }
    }
    std::fs::read_link(format!("/proc/{}/cwd", node.0.id())).unwrap();
}

/// Starts the node and gives its output once it has said it can't reach its
/// database, or has stopped: whichever comes first, within a minute.
fn until_not_ready(payload: &[u8], env: &[(&str, &str)]) -> (String, String) {
    let mut node = start(payload, env);
    let out = lines(node.0.stdout.take().unwrap());
    let err = lines(node.0.stderr.take().unwrap());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut said = Vec::new();
    let mut ended = false;
    loop {
        match out.recv_timeout(deadline.saturating_duration_since(std::time::Instant::now())) {
            Ok(Said::Line(line)) => {
                let not_ready = logged(&line).0 == "not ready yet";
                said.push(line);
                if not_ready {
                    break;
                }
            }
            Ok(Said::End(_)) => {
                ended = true;
                break;
            }
            Err(e) => panic!("the node neither warned nor stopped ({e}): {said:?}"),
        }
    }
    let _ = node.0.kill();
    let _ = node.0.wait();
    let said = if ended { Ok(said) } else { rest(&out, said) };
    let err = rest(&err, Vec::new());
    outputs(said, err, "after its warning or its end")
}

/// No value from the database URL is logged: not an unknown parameter's,
/// nor its name (which may be a piece of a password), nor a bad `sslmode`.
#[test]
fn nothing_from_the_database_url_is_logged() {
    for query in [
        "sslpassword=pw-fixture",
        "pw-fixture=1",
        "pw-fixture",
        "sslmode=pw-fixture",
        "ssl-mode=pw-fixture",
    ] {
        let payload = format!(
            r#"{{"VELLEV_DATABASE_URL":"postgres://u:x@127.0.0.1:1/db?{query}","VELLEV_API_KEYS":"k-fixture"}}"#
        );
        let (out, err) = until_not_ready(payload.as_bytes(), &[]);
        assert!(!out.contains("pw-fixture"), "{query}: stdout: {out}");
        assert!(!err.contains("pw-fixture"), "{query}: stderr: {err}");
    }
}

/// A password that wasn't percent-encoded, so that part of it reads as the
/// database's name, is refused without being repeated.
#[test]
fn a_password_read_as_something_else_is_refused_unrepeated() {
    for url in [
        "postgres://u:12/34pw-fixture@127.0.0.1:1/db",
        "postgres://u:12#34pw-fixture@127.0.0.1:1/db",
        "postgres://127.0.0.1:1/pw-fixture?rest@127.0.0.1/db",
    ] {
        let payload = format!(r#"{{"VELLEV_DATABASE_URL":"{url}","VELLEV_API_KEYS":"k-fixture"}}"#);
        let (out, err) = until_not_ready(payload.as_bytes(), &[]);
        assert!(!out.contains("pw-fixture"), "stdout: {out}");
        assert!(!err.contains("pw-fixture"), "stderr: {err}");
        assert!(err.contains("percent-encoded"), "{out}\n{err}");
    }
}

/// With a pipe, the URL is the whole of how to reach Postgres: a `PG*`
/// variable the driver would read stops the start, named and not repeated.
#[test]
fn a_postgres_variable_beside_a_pipe_is_refused() {
    for name in ["PGPASSWORD", "PGHOST", "PGSSLMODE", "PGPASSFILE"] {
        let output = serve(
            br#"{"VELLEV_DATABASE_URL":"postgres://u@127.0.0.1:1/db","VELLEV_API_KEYS":"k-fixture"}"#,
            &[(name, "env-fixture")],
        );
        assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
        let err = stderr(&output);
        assert!(err.contains(&format!("{name} is set")), "{err}");
        assert!(!err.contains("env-fixture"), "{err}");
    }
}

/// A server that asks for the password in the clear and gives back what the
/// node sends it.
fn asks_for_a_password() -> (u16, std::sync::mpsc::Receiver<String>) {
    use std::io::Read;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut length = [0u8; 4];
            stream.read_exact(&mut length).unwrap();
            let mut startup = vec![0u8; u32::from_be_bytes(length) as usize - 4];
            stream.read_exact(&mut startup).unwrap();
            // AuthenticationCleartextPassword.
            stream.write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, 3]).unwrap();
            let mut head = [0u8; 5];
            if stream.read_exact(&mut head).is_err() {
                let _ = tx.send(String::new());
                continue;
            }
            let length = u32::from_be_bytes(head[1..].try_into().unwrap());
            let mut password = vec![0u8; length as usize - 4];
            stream.read_exact(&mut password).unwrap();
            password.pop();
            let _ = tx.send(String::from_utf8_lossy(&password).into_owned());
        }
    });
    (port, rx)
}

/// With a pipe, a URL without a password takes none from `~/.pgpass`, and
/// one with a password sends that one.
#[test]
fn a_password_comes_only_from_the_url() {
    use std::os::unix::fs::PermissionsExt;
    let home = tempfile::tempdir().unwrap();
    let pgpass = home.path().join(".pgpass");
    std::fs::write(&pgpass, "*:*:*:*:pgpass-fixture\n").unwrap();
    std::fs::set_permissions(&pgpass, std::fs::Permissions::from_mode(0o600)).unwrap();
    for (userinfo, sent) in [("u", ""), ("u:url-fixture", "url-fixture")] {
        let (port, password) = asks_for_a_password();
        let payload = format!(
            r#"{{"VELLEV_DATABASE_URL":"postgres://{userinfo}@127.0.0.1:{port}/db?sslmode=disable","VELLEV_API_KEYS":"k-fixture"}}"#
        );
        until_not_ready(
            payload.as_bytes(),
            &[("HOME", home.path().to_str().unwrap())],
        );
        let got = password
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        assert_eq!(got, sent, "{userinfo}");
    }
}

/// A URL the node refuses fails the start, rather than leaving a node that
/// answers as live and never becomes ready.
#[test]
fn a_refused_url_fails_the_start() {
    let output = serve(
        br#"{"VELLEV_DATABASE_URL":"postgres://u:x@127.0.0.1:1/db?sslmode=pw-fixture","VELLEV_API_KEYS":"k-fixture"}"#,
        &[],
    );
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        !stderr(&output).contains("pw-fixture"),
        "{}",
        stderr(&output)
    );
}

/// `coordinator renew-era` repeats nothing of a URL either.
#[test]
fn renew_era_repeats_nothing_of_the_url() {
    let output = Command::new(env!("CARGO_BIN_EXE_vellev"))
        .args(["coordinator", "renew-era"])
        .env_clear()
        .env(
            "VELLEV_DATABASE_URL",
            "postgres://u:x@127.0.0.1:1/db?sslmode=pw-fixture",
        )
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
    assert!(
        !stderr(&output).contains("pw-fixture"),
        "{}",
        stderr(&output)
    );
}
