//! Memory and disk, sampled every second while an engine runs (design r2,
//! §4): anonymous memory (`memory.stat` anon) reported apart from the file
//! cache, `memory.peak` labelled as including the cache, and the bytes
//! used on the runner's disk, each at its high-water mark in each phase.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use eyre::{eyre, Result, WrapErr};
use serde::Serialize;

/// The figures of one phase, in bytes.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq)]
pub struct PhaseMemory {
    /// The most anonymous memory seen: the engine's own.
    pub anon_peak: u64,
    /// The most file cache seen.
    pub file_peak: u64,
    /// The most bytes used on the runner's disk.
    pub disk_used_peak: u64,
    /// Samples taken.
    pub samples: u64,
}

/// One reading of the engine's containers and the runner's disk.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq)]
pub struct Reading {
    pub anon: u64,
    pub file: u64,
    /// `memory.peak`, summed over the containers: it includes the cache.
    pub peak_including_cache: u64,
    pub disk_used: u64,
}

/// `anon` and `file` of a cgroup's `memory.stat`.
pub fn memory_stat(text: &str) -> Result<(u64, u64)> {
    let field = |name: &str| {
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
            .and_then(|value| value.trim().parse::<u64>().ok())
            .ok_or_else(|| eyre!("memory.stat has no {name}"))
    };
    Ok((field("anon")?, field("file")?))
}

/// The bytes used on the file system holding `path`, as `df` says.
pub fn disk_used(path: &Path) -> Result<u64> {
    let output = std::process::Command::new("df")
        .args(["-B1", "--output=used"])
        .arg(path)
        .output()
        .wrap_err("df")?;
    let text = String::from_utf8_lossy(&output.stdout);
    text.lines()
        .nth(1)
        .and_then(|line| line.trim().parse().ok())
        .ok_or_else(|| eyre!("df: {text}"))
}

/// What lies under a directory: bytes (allocated, as `du` counts them),
/// files, and the largest few.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct Tree {
    pub bytes: u64,
    pub files: u64,
    /// Path under the directory and bytes, largest first.
    pub largest: Vec<(String, u64)>,
    /// Files and bytes by kind: the file's extension, `merged.` before it
    /// for a file of a merged segment (its name holds `-merged`).
    pub kinds: BTreeMap<String, (u64, u64)>,
}

/// The kind of a file by its name (`Tree::kinds`).
pub fn kind_of(name: &str) -> String {
    let file = name.rsplit('/').next().unwrap_or(name);
    let extension = match file.rsplit_once('.') {
        Some((_, extension)) => extension,
        None => "none",
    };
    match file.contains("-merged") {
        true => format!("merged.{extension}"),
        false => extension.to_string(),
    }
}

/// Walk `dir`: every file's allocated bytes, the count, and the `top`
/// largest. A file that cannot be read fails the walk, so a figure is
/// never a partial one.
pub fn tree(dir: &Path, top: usize) -> Result<Tree> {
    use std::os::unix::fs::MetadataExt;
    let mut found = Tree::default();
    let mut files: Vec<(String, u64)> = Vec::new();
    let mut open = vec![dir.to_path_buf()];
    while let Some(next) = open.pop() {
        let listing = match std::fs::read_dir(&next) {
            Ok(listing) => listing,
            // A directory gone since it was listed: not the one asked for.
            Err(error) if next != dir && vanished(&error) => continue,
            Err(error) => return Err(error).wrap_err_with(|| next.display().to_string()),
        };
        for entry in listing {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if vanished(&error) => continue,
                Err(error) => return Err(error).wrap_err_with(|| next.display().to_string()),
            };
            let meta = match entry.path().symlink_metadata() {
                Ok(meta) => meta,
                Err(error) if vanished(&error) => continue,
                Err(error) => {
                    return Err(error).wrap_err_with(|| entry.path().display().to_string())
                }
            };
            if meta.is_dir() {
                open.push(entry.path());
            } else if meta.is_file() {
                let bytes = meta.blocks() * 512;
                found.bytes += bytes;
                found.files += 1;
                let name = entry
                    .path()
                    .strip_prefix(dir)
                    .expect("below dir")
                    .display()
                    .to_string();
                let kind = found.kinds.entry(kind_of(&name)).or_default();
                kind.0 += 1;
                kind.1 += bytes;
                files.push((name, bytes));
            }
        }
    }
    files.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    files.truncate(top);
    found.largest = files;
    Ok(found)
}

/// The bytes `du -s` printed, if it printed any.
pub fn parse_du(text: &str) -> Option<u64> {
    text.split_whitespace().next()?.parse().ok()
}

/// A total `du` gave, taken only if every complaint it made was a file or
/// directory that vanished or was swapped during the walk (which leaves the
/// total whole), or a line of sudo's own (a warning such as "unable to
/// resolve host"; sudo refusing leaves no total to take). Any other complaint
/// (a directory refused, an I/O error, too many open files) means it printed
/// only what it could see, a few KiB for a store it cannot open.
/// `du` is run with `LC_ALL=C`, so the words are the English ones (a sudoers
/// that resets the environment would translate them: the walk then fails
/// closed, with an error, never with a partial total).
pub fn accept_du(stdout: &str, stderr: &str) -> Option<u64> {
    let only_vanished = stderr
        .lines()
        .filter(|line| !line.trim().is_empty())
        .all(|line| {
            let line = line.trim_end();
            (line.starts_with("du: cannot ")
                && (line.ends_with(": No such file or directory")
                    || line.ends_with(": Not a directory")))
                || line.starts_with("sudo: unable to resolve host")
        });
    only_vanished.then(|| parse_du(stdout)).flatten()
}

/// Whether a walk's error is a file or directory gone since it was listed
/// (or swapped for a file): an engine running beside the walk removes them.
pub fn vanished(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// `du` of `dir` in allocated bytes, as root when it is not readable
/// as this user (Postgres keeps its files to itself). GNU `du` exits 1 when
/// a file vanishes while it walks (a temporary file, a merged-away
/// segment) yet prints the total: the total is taken whatever the exit.
pub fn du(dir: &Path) -> Result<u64> {
    let run = |sudo: bool| {
        let mut command = std::process::Command::new(if sudo { "sudo" } else { "du" });
        if sudo {
            command.args(["-n", "du"]);
        }
        command
            .env("LC_ALL", "C")
            .args(["-s", "-B1"])
            .arg(dir)
            .output()
    };
    for sudo in [false, true] {
        let output = run(sudo).wrap_err("du")?;
        if let Some(bytes) = accept_du(
            &String::from_utf8_lossy(&output.stdout),
            &String::from_utf8_lossy(&output.stderr),
        ) {
            return Ok(bytes);
        }
    }
    Err(eyre!(
        "du of {} failed, with and without sudo",
        dir.display()
    ))
}

/// What the engine's directories hold now (DW-638): per `(name, path)`,
/// `du`'s bytes and, where this user can read it, the walk of it (files and
/// the largest twelve). A directory that cannot be measured says why, in
/// place of its figures.
pub fn directories(dirs: &[(String, PathBuf)]) -> serde_json::Value {
    let mut out = serde_json::Map::new();
    for (name, dir) in dirs {
        let mut one = serde_json::Map::new();
        match du(dir) {
            Ok(bytes) => {
                one.insert("du_bytes".into(), bytes.into());
            }
            Err(error) => {
                one.insert("du_error".into(), format!("{error:#}").into());
            }
        }
        match tree(dir, 12) {
            Ok(tree) => {
                one.insert("walk".into(), serde_json::json!(tree));
            }
            Err(error) => {
                one.insert("walk_error".into(), format!("{error:#}").into());
            }
        }
        out.insert(name.clone(), one.into());
    }
    out.into()
}

/// Why a report from `directories` cannot be trusted, one line for each
/// directory that fails: it has no `du` figure, or (with `filled`) holds
/// nothing: Postgres by `du` under 8 MiB however it was measured, any other
/// directory by its walk's file count or `du` of 64 KiB or less (a refused
/// walk by `du` alone). Empty when every directory is fine.
pub fn unmeasured(report: &serde_json::Value, filled: bool) -> Vec<String> {
    let mut problems = Vec::new();
    let Some(dirs) = report.as_object() else {
        return vec!["no report".into()];
    };
    if dirs.is_empty() {
        return vec!["no directories".into()];
    }
    for (name, one) in dirs {
        let Some(du) = one["du_bytes"].as_u64() else {
            problems.push(format!("{name}: no du figure ({})", one["du_error"]));
            continue;
        };
        if !filled {
            continue;
        }
        // Postgres, whose initdb alone is tens of MB, is empty under 8 MiB
        // however it was measured; any other directory is empty at 64 KiB or
        // less (or, walked, with no files), refused walks included.
        let empty = match one["walk"]["files"].as_u64() {
            _ if name == "postgres" && du < 8 << 20 => true,
            Some(files) => files == 0 || du <= 65536,
            None => du <= 65536,
        };
        if empty {
            problems.push(format!("{name}: holds nothing"));
        }
    }
    problems
}

/// Read the containers' cgroups and the disk once.
pub fn read(cgroups: &[PathBuf], disk: &Path) -> Result<Reading> {
    let mut reading = Reading {
        disk_used: disk_used(disk)?,
        ..Reading::default()
    };
    for cgroup in cgroups {
        let stat = std::fs::read_to_string(cgroup.join("memory.stat"))
            .wrap_err_with(|| cgroup.display().to_string())?;
        let (anon, file) = memory_stat(&stat)?;
        reading.anon += anon;
        reading.file += file;
        reading.peak_including_cache += std::fs::read_to_string(cgroup.join("memory.peak"))
            .ok()
            .and_then(|text| text.trim().parse::<u64>().ok())
            .unwrap_or(0);
    }
    Ok(reading)
}

/// Samples taken every second, each counted towards the phase the run is
/// in when it is taken.
pub struct Sampler {
    /// The engine's directories, named, for `--disk-report`.
    pub dirs: Vec<(String, PathBuf)>,
    phase: Arc<Mutex<String>>,
    phases: Arc<Mutex<BTreeMap<String, PhaseMemory>>>,
    last: Arc<Mutex<Reading>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Sampler {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Sampler {
    /// Sample the containers whose cgroups are `cgroups` and the disk
    /// holding `disk`, starting in `phase`. A container restarted keeps
    /// its cgroup directory, so the paths stay good.
    /// `metrics`, when given, is a Prometheus endpoint whose
    /// `vellev_unflushed_rows`, `vellev_unflushed_bytes` and
    /// `vellev_tenants_unsettled` are printed with each trace line.
    pub fn start(
        cgroups: Vec<PathBuf>,
        disk: PathBuf,
        phase: &str,
        metrics: Option<String>,
    ) -> Sampler {
        let phase = Arc::new(Mutex::new(phase.to_string()));
        let phases: Arc<Mutex<BTreeMap<String, PhaseMemory>>> = Arc::default();
        let last: Arc<Mutex<Reading>> = Arc::default();
        let task = {
            let (phase, phases, last) = (phase.clone(), phases.clone(), last.clone());
            tokio::spawn(async move {
                let mut tick: u64 = 0;
                loop {
                    tick += 1;
                    // A container between a stop and a start has no cgroup
                    // to read: that second is not counted.
                    if let Ok(reading) = read(&cgroups, &disk) {
                        *last.lock().expect("last") = reading;
                        let name = phase.lock().expect("phase").clone();
                        if tick.is_multiple_of(30) {
                            let mut engine = String::new();
                            if let Some(url) = &metrics {
                                if let Ok(text) = reqwest::get(url.as_str())
                                    .await
                                    .and_then(|r| r.error_for_status())
                                {
                                    let text = text.text().await.unwrap_or_default();
                                    for name in [
                                        "vellev_unflushed_rows",
                                        "vellev_unflushed_bytes",
                                        "vellev_tenants_unsettled",
                                    ] {
                                        let value = crate::engine::Vellev::sample(&text, name)
                                            .unwrap_or(f64::NAN);
                                        engine.push_str(&format!("; {name} {value}"));
                                    }
                                }
                            }
                            eprintln!(
                                "memory ({name}): anon {:.0} MiB, file cache {:.0} MiB; disk used {:.1} GiB{engine}",
                                reading.anon as f64 / 1048576.0,
                                reading.file as f64 / 1048576.0,
                                reading.disk_used as f64 / 1073741824.0
                            );
                        }
                        let mut phases = phases.lock().expect("phases");
                        let seen = phases.entry(name).or_default();
                        seen.anon_peak = seen.anon_peak.max(reading.anon);
                        seen.file_peak = seen.file_peak.max(reading.file);
                        seen.disk_used_peak = seen.disk_used_peak.max(reading.disk_used);
                        seen.samples += 1;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            })
        };
        Sampler {
            dirs: Vec::new(),
            phase,
            phases,
            last,
            task,
        }
    }

    pub fn phase(&self, name: &str) {
        *self.phase.lock().expect("phase") = name.to_string();
    }

    pub fn last(&self) -> Reading {
        *self.last.lock().expect("last")
    }

    pub fn stop(self) -> BTreeMap<String, PhaseMemory> {
        self.task.abort();
        let phases = self.phases.lock().expect("phases").clone();
        phases
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anon_and_file_are_read_by_their_whole_names() {
        let stat = "anon_thp 5\nanon 1024\nfile_mapped 7\nfile 2048\nkernel 9\n";
        assert_eq!(memory_stat(stat).unwrap(), (1024, 2048));
        assert!(memory_stat("anon_thp 5\nfile 2\n").is_err());
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("sample-{name}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn a_tree_counts_every_file_below_it_and_names_the_largest() {
        let dir = scratch("tree");
        std::fs::create_dir_all(dir.join("a/b")).unwrap();
        std::fs::write(dir.join("small"), vec![1u8; 10]).unwrap();
        std::fs::write(dir.join("a/mid"), vec![1u8; 5000]).unwrap();
        std::fs::write(dir.join("a/b/big"), vec![1u8; 20000]).unwrap();
        let found = tree(&dir, 2).unwrap();
        assert_eq!(found.files, 3);
        assert_eq!(found.largest.len(), 2);
        assert_eq!(found.largest[0].0, "a/b/big");
        assert_eq!(found.largest[1].0, "a/mid");
        // Allocated bytes: at least the written bytes, in whole blocks.
        assert!(found.largest[0].1 >= 20000 && found.largest[0].1 < 20000 + 8192);
        assert!(found.bytes >= 25010);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_empty_tree_is_nothing_and_a_missing_one_is_an_error() {
        let dir = scratch("empty");
        assert_eq!(tree(&dir, 5).unwrap(), Tree::default());
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(tree(&dir, 5).is_err());
    }

    #[test]
    fn a_directory_that_cannot_be_read_fails_the_walk_whole() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("denied");
        std::fs::create_dir_all(dir.join("closed")).unwrap();
        std::fs::write(dir.join("closed/file"), b"x").unwrap();
        std::fs::set_permissions(dir.join("closed"), std::fs::Permissions::from_mode(0o000))
            .unwrap();
        let result = tree(&dir, 5);
        std::fs::set_permissions(dir.join("closed"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        // Running as root reads it all: the rule is for a user who cannot.
        if !std::process::Command::new("id")
            .arg("-u")
            .output()
            .map(|o| o.stdout == b"0\n")
            .unwrap_or(false)
        {
            assert!(result.is_err());
        }
    }

    #[test]
    fn a_missing_directory_is_named_and_an_empty_one_only_when_it_should_be_full() {
        let dirs = vec![
            ("store".to_string(), scratch("nostore")),
            ("cache".to_string(), PathBuf::from("/nonexistent/cache")),
        ];
        std::fs::remove_dir_all(&dirs[0].1).unwrap();
        let report = directories(&dirs);
        let problems = unmeasured(&report, false);
        assert_eq!(problems.len(), 2, "{problems:?}");
        assert!(problems[0].starts_with("cache") && problems[1].starts_with("store"));
    }

    #[test]
    fn an_empty_directory_passes_until_it_is_asked_to_be_full() {
        let dir = scratch("emptyreport");
        let report = directories(&[("store".to_string(), dir.clone())]);
        assert!(unmeasured(&report, false).is_empty());
        assert_eq!(
            unmeasured(&report, true),
            vec!["store: holds nothing".to_string()]
        );
        // One stray file is not a store.
        std::fs::write(dir.join("stray"), b"x").unwrap();
        let report = directories(&[("store".to_string(), dir.clone())]);
        assert_eq!(
            unmeasured(&report, true),
            vec!["store: holds nothing".to_string()]
        );
        std::fs::write(dir.join("segment"), vec![1u8; 100_000]).unwrap();
        let report = directories(&[("store".to_string(), dir.clone())]);
        assert!(unmeasured(&report, true).is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn du_output_is_read_even_when_du_exited_1_for_a_file_that_vanished() {
        // GNU du prints the total and exits 1 when a file goes while it walks.
        assert_eq!(parse_du("4096\t/data/store\n"), Some(4096));
        assert_eq!(parse_du("12884901888\t/data/cache\n"), Some(12884901888));
        assert_eq!(parse_du(""), None);
        assert_eq!(parse_du("du: cannot access 'x'\n"), None);
    }

    #[test]
    fn a_du_that_was_refused_a_directory_is_not_taken_for_a_total() {
        // Unreadable (Postgres's own, root's): du prints what it could see.
        assert_eq!(
            accept_du(
                "8192\t/d\n",
                "du: cannot read directory '/d/pg': Permission denied\n"
            ),
            None
        );
        // A file that vanished mid-walk: the total stands.
        assert_eq!(
            accept_du(
                "4096\t/d\n",
                "du: cannot access '/d/x.tmp': No such file or directory\n"
            ),
            Some(4096)
        );
        assert_eq!(accept_du("4096\t/d\n", ""), Some(4096));
        assert_eq!(accept_du("", "du: boom\n"), None);
    }

    #[test]
    fn only_postgres_is_judged_by_eight_mib_when_its_walk_is_refused() {
        let report = serde_json::json!({
            "store": { "du_bytes": 5_000_000u64, "walk_error": "denied" },
            "postgres": { "du_bytes": 5_000_000u64, "walk_error": "denied" },
        });
        assert_eq!(
            unmeasured(&report, true),
            vec!["postgres: holds nothing".to_string()]
        );
    }

    #[test]
    fn a_file_that_vanishes_during_a_walk_is_not_a_failed_walk() {
        assert!(vanished(&std::io::Error::from(
            std::io::ErrorKind::NotFound
        )));
        assert!(!vanished(&std::io::Error::from(
            std::io::ErrorKind::PermissionDenied
        )));
    }

    #[test]
    fn a_walk_refused_is_judged_by_du_alone() {
        let refused = serde_json::json!({
            "postgres": { "du_bytes": 4096, "walk_error": "denied" },
            "other": { "du_bytes": 90_000_000u64, "walk_error": "denied" },
        });
        assert_eq!(
            unmeasured(&refused, true),
            vec!["postgres: holds nothing".to_string()]
        );
        assert!(unmeasured(&serde_json::json!({}), false).len() == 1);
        assert!(unmeasured(&serde_json::Value::Null, false).len() == 1);
    }

    #[test]
    fn only_a_du_whose_every_complaint_is_a_vanished_file_is_a_total() {
        let gone = "du: cannot access '/d/tmp': No such file or directory\n";
        assert_eq!(accept_du("8192\t/d\n", gone), Some(8192));
        // Any other complaint, in any language, means a partial walk.
        for bad in [
            "du: cannot read directory '/d/x': Input/output error\n",
            "du: kann Verzeichnis '/d/x' nicht lesen: Keine Berechtigung\n",
            "du: cannot access '/d/y': Too many open files\n",
        ] {
            assert_eq!(accept_du("8192\t/d\n", bad), None, "{bad}");
            assert_eq!(
                accept_du("8192\t/d\n", &format!("{gone}{bad}")),
                None,
                "{bad}"
            );
        }
    }

    #[test]
    fn sudos_own_warnings_and_a_swapped_directory_do_not_throw_a_whole_total_away() {
        let warn = "sudo: unable to resolve host bench: Name or service not known\n";
        assert_eq!(accept_du("8192\t/d\n", warn), Some(8192));
        let gone_dir = "du: cannot read directory '/d/x': No such file or directory\n";
        assert_eq!(accept_du("8192\t/d\n", gone_dir), Some(8192));
        let swapped = "du: cannot access '/d/x/y': Not a directory\n";
        assert_eq!(accept_du("8192\t/d\n", swapped), Some(8192));
        // sudo refusing is not a total (and prints nothing on stdout).
        assert_eq!(accept_du("", "sudo: a password is required\n"), None);
        // sudo refusing is no total even if some stdout came with it; only
        // its host-name warning is let through.
        assert_eq!(
            accept_du("8192\t/d\n", "sudo: a password is required\n"),
            None
        );
        assert_eq!(
            accept_du(
                "8192\t/d\n",
                "sudo: unable to resolve host x: Name or service not known\n"
            ),
            Some(8192)
        );
        // du's walk itself breaking is not a vanished file.
        assert_eq!(
            accept_du(
                "8192\t/d\n",
                "du: fts_read failed: No such file or directory\n"
            ),
            None
        );
        // A complaint is judged by how it ends, not by a name in the path it quotes.
        assert_eq!(
            accept_du(
                "8192\t/d\n",
                "du: cannot read directory '/d/No such file or directory': Permission denied\n"
            ),
            None
        );
        // Whatever sudo says, a total is only taken from `du`'s stdout, and a du line is still judged.
        assert_eq!(
            accept_du(
                "8192\t/d\n",
                "sudo: unable to resolve host x\ndu: cannot read directory '/d/p': Permission denied\n"
            ),
            None
        );
        assert_eq!(
            accept_du(
                "8192\t/d\n",
                "du: cannot read directory '/d/x': Permission denied\n"
            ),
            None
        );
    }

    #[test]
    fn a_directory_swapped_for_a_file_during_a_walk_is_a_vanished_one() {
        assert!(vanished(&std::io::Error::from(
            std::io::ErrorKind::NotADirectory
        )));
        // The directory asked for being gone is still a failed walk.
        assert!(tree(Path::new("/definitely/not/here/vellev-bench"), 1).is_err());
    }

    #[test]
    fn the_empty_thresholds_hold_at_their_edges() {
        let walked = |name: &str, du: u64, files: u64| serde_json::json!({ name: { "du_bytes": du, "walk": { "files": files } } });
        let refused = |name: &str, du: u64| serde_json::json!({ name: { "du_bytes": du, "walk_error": "denied" } });
        let empty = |report: serde_json::Value| !unmeasured(&report, true).is_empty();
        // 64 KiB or less is empty, one byte more is not.
        assert!(empty(walked("store", 65536, 2)));
        assert!(!empty(walked("store", 65537, 2)));
        assert!(empty(walked("store", 0, 0)));
        assert!(empty(refused("store", 65536)));
        assert!(!empty(refused("store", 65537)));
        // Postgres is judged by 8 MiB whether or not it could be walked.
        assert!(empty(refused("postgres", (8 << 20) - 1)));
        assert!(!empty(refused("postgres", 8 << 20)));
        assert!(empty(walked("postgres", 1 << 20, 5)));
        assert!(!empty(walked("postgres", 8 << 20, 5)));
    }

    #[test]
    fn files_are_counted_by_kind_with_merged_segments_apart() {
        let dir = scratch("kinds");
        std::fs::create_dir_all(dir.join("t/0/vectors")).unwrap();
        for (name, size) in [
            ("t/0/vectors/1-2-aa-bb.vectors", 3000),
            ("t/0/vectors/1-2-aa-bb-merged.vectors", 9000),
            ("t/0/vectors/3-4-cc-dd.vectors", 3000),
            ("t/0/seg.segment", 100),
            ("t/0/log", 10),
        ] {
            std::fs::write(dir.join(name), vec![1u8; size]).unwrap();
        }
        let found = tree(&dir, 1).unwrap();
        assert_eq!(found.kinds["vectors"].0, 2);
        assert_eq!(found.kinds["merged.vectors"].0, 1);
        assert!(found.kinds["merged.vectors"].1 >= 9000);
        assert_eq!(found.kinds["segment"].0, 1);
        assert_eq!(found.kinds["none"].0, 1);
        assert_eq!(kind_of("a/b-merged.segment"), "merged.segment");
        assert_eq!(kind_of("a/b.c/d"), "none");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
