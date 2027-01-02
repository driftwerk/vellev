//! What the process and its cgroup really hold in memory, as Linux's files
//! say: the measure the node's own reckoning of its tenants (its memory
//! budget's) is checked against (resident accounting, PR 1).
//!
//! jemalloc counts only what the node's Rust code allocates. The local
//! embedding model, onnxruntime's, allocates through the C library's
//! `malloc`, about 1 GB of it, which only the process's and the cgroup's
//! figures show. Each file is read as the metrics are, and a figure whose
//! file is not there (macOS, or no cgroup v2) is not reported at all.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use vellev_node::{AnonBytes, HardLine};

/// Where the process's and its cgroup's memory are read from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryFiles {
    /// The process's status, as `/proc/self/status`.
    status: PathBuf,
    /// Its cgroup's (v2) directory, holding `memory.current` and the rest,
    /// if it has one.
    cgroup: Option<PathBuf>,
    /// The machine's memory, as `/proc/meminfo`.
    meminfo: PathBuf,
}

/// What the process and its cgroup hold now, as far as their files say.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Memory {
    /// The process's resident anonymous memory (`RssAnon`), in bytes.
    pub anon: Option<u64>,
    /// Its resident file-backed memory (`RssFile`), in bytes: mapped
    /// vectors and the binary among it.
    pub file: Option<u64>,
    /// The cgroup's memory now (`memory.current`).
    pub current: Option<u64>,
    /// The most it has held (`memory.peak`, kernels from 5.19).
    pub peak: Option<u64>,
    /// The cgroup's own limit (`memory.max`), unless it has none. A lower
    /// limit an ancestor sets binds it too, and is not this.
    pub max: Option<u64>,
    /// Its own high mark (`memory.high`), past which it is throttled and
    /// reclaimed from, unless it has none.
    pub high: Option<u64>,
    /// How often the cgroup was throttled, met its limit, ran out and had a
    /// process killed for it (`memory.events`), as many of those as it says.
    pub events: Vec<(&'static str, u64)>,
    /// Its anonymous and file-backed memory (`memory.stat`), in bytes.
    pub stat: Vec<(&'static str, u64)>,
}

/// A climb since the last stop, as a share of the limit, that has the line act
/// again without waiting.
const HARD_LINE_RISE: u64 = 2;
/// How far below the line, in percent of the limit, writes are refused.
const WRITES_UNDER: u8 = 10;
/// How often the node looks at its memory.
const HARD_LINE_LOOKS_EVERY: Duration = Duration::from_secs(1);
/// How long after a stop before the next: jemalloc's default decay, in which
/// what was freed leaves the anonymous memory.
const HARD_LINE_SETTLES_FOR: Duration = Duration::from_secs(10);

/// The share of the cgroup's limit that unflushed rows may take, unless set:
/// a flush needs up to twice as much again while it builds, and the node's
/// own code and a local model take much of the rest.
const UNFLUSHED_SHARE: u64 = 8;
/// One write holds at most one part in this many of the cgroup's limit: 128
/// MiB of 2 GiB, 256 MiB of 4 GiB.
const WRITE_SHARE: u64 = 16;
/// The share of the node's memory that writes waiting for their commit may
/// hold, unless set.
const WAITING_SHARE: u64 = 16;
/// What they may hold where the node's memory cannot be read.
const WAITING_UNREAD: u64 = 128 << 20;
/// The least memory for a node serving customers with large writes.
const FOR_LARGE_WRITES: u64 = 4 << 30;

impl MemoryFiles {
    /// The unflushed rows a node holds at most where nobody said: none where
    /// the cgroup has no limit of its own.
    pub fn unflushed_bytes(&self) -> Option<usize> {
        let max = self.read().max?;
        Some(usize::try_from(max / UNFLUSHED_SHARE).unwrap_or(usize::MAX))
    }

    /// The most writes waiting for their commit hold where nobody said, and
    /// what that was worked out from.
    pub fn waiting_bytes(&self) -> (usize, &'static str) {
        let meminfo = std::fs::read_to_string(&self.meminfo).ok();
        let total = meminfo.and_then(|meminfo| status_kib(&meminfo, "MemTotal:"));
        let total = total.map(|kib| kib.saturating_mul(1024));
        let (bytes, source) = match (self.read().max, total) {
            (Some(max), Some(total)) if total < max => {
                (total / WAITING_SHARE, "the machine's memory")
            }
            (Some(max), _) => (max / WAITING_SHARE, "the cgroup's memory.max"),
            (None, Some(total)) => (total / WAITING_SHARE, "the machine's memory"),
            (None, None) => (WAITING_UNREAD, "no memory to read"),
        };
        (usize::try_from(bytes).unwrap_or(usize::MAX), source)
    }

    /// The most one write may hold: none where the cgroup has no limit of
    /// its own.
    pub fn write_bytes(&self) -> Option<usize> {
        let max = self.read().max?;
        Some(usize::try_from(max / WRITE_SHARE).unwrap_or(usize::MAX))
    }

    /// The most one tenant's data may take, at `percent` of the cgroup's
    /// limit: none at 0, or where the cgroup has no limit of its own. Says
    /// so, once as the node starts, where the limit is too small for large
    /// writes.
    pub fn tenant_capacity(&self, percent: u8) -> Option<usize> {
        let max = self.read().max?;
        if max < FOR_LARGE_WRITES {
            tracing::warn!(
                memory_max = max,
                "this node has less than the 4 GiB a customer with large writes needs"
            );
        }
        let share = max / 100 * u64::from(percent) + max % 100 * u64::from(percent) / 100;
        (percent > 0).then(|| usize::try_from(share).unwrap_or(usize::MAX))
    }

    /// The hard line on anonymous memory at `percent` of the cgroup's limit:
    /// none at 0, or where the cgroup has no limit of its own.
    pub fn hard_line(self, percent: u8) -> Option<HardLine> {
        let max = self.read().max.filter(|_| percent > 0)?;
        let share = |percent: u64| max / 100 * percent + max % 100 * percent / 100;
        let at = share(u64::from(percent));
        Some(HardLine {
            at,
            merges_under: at,
            writes_at: share(u64::from(percent.saturating_sub(WRITES_UNDER))),
            rise: share(HARD_LINE_RISE),
            every: HARD_LINE_LOOKS_EVERY,
            settle: HARD_LINE_SETTLES_FOR,
            anon: Arc::new(self),
        })
    }
}

/// The cgroup's anonymous memory, which is what its limit is held against,
/// or this process's where the cgroup does not say.
impl AnonBytes for MemoryFiles {
    fn anon(&self) -> Option<u64> {
        let memory = self.read();
        let cgroup = memory.stat.iter().find(|(kind, _)| *kind == "anon");
        cgroup.map(|(_, bytes)| *bytes).or(memory.anon)
    }
}

/// The events of `memory.events` reported.
const EVENTS: [&str; 4] = ["high", "max", "oom", "oom_kill"];
/// The kinds of memory of `memory.stat` reported.
const KINDS: [&str; 3] = ["anon", "file", "file_dirty"];

impl MemoryFiles {
    /// This process's files: its status, and the cgroup `/proc/self/cgroup`
    /// names under `/sys/fs/cgroup`, if it names one of cgroup v2.
    pub fn of_this_process() -> Self {
        let cgroup = std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|named| cgroup_dir(Path::new("/sys/fs/cgroup"), &named));
        Self {
            status: PathBuf::from("/proc/self/status"),
            meminfo: PathBuf::from("/proc/meminfo"),
            cgroup,
        }
    }

    /// The files at these paths: a process's status, and its cgroup's
    /// directory if it has one. The machine's memory is the file `meminfo`
    /// beside the status.
    pub fn at(status: PathBuf, cgroup: Option<PathBuf>) -> Self {
        let meminfo = status.with_file_name("meminfo");
        Self {
            status,
            cgroup,
            meminfo,
        }
    }

    /// What the files say now.
    pub fn read(&self) -> Memory {
        let status = std::fs::read_to_string(&self.status).ok();
        let kib = |name: &str| status.as_deref().and_then(|text| status_kib(text, name));
        let mut memory = Memory {
            anon: kib("RssAnon:").and_then(|kib| kib.checked_mul(1024)),
            file: kib("RssFile:").and_then(|kib| kib.checked_mul(1024)),
            ..Memory::default()
        };
        let Some(cgroup) = &self.cgroup else {
            return memory;
        };
        let read = |name: &str| std::fs::read_to_string(cgroup.join(name)).ok();
        // Each is "max" where there is no bound, and so is left out.
        let bytes = |name: &str| read(name).and_then(|text| text.trim().parse().ok());
        memory.current = bytes("memory.current");
        memory.peak = bytes("memory.peak");
        memory.max = bytes("memory.max");
        memory.high = bytes("memory.high");
        if let Some(text) = read("memory.events") {
            memory.events = keyed(&text, &EVENTS);
        }
        if let Some(text) = read("memory.stat") {
            memory.stat = keyed(&text, &KINDS);
        }
        memory
    }
}

/// The directory of the cgroup v2 a process is in, under `root`, where
/// cgroup v2 is mounted, from what `/proc/self/cgroup` says (`named`): the
/// line `0::PATH`. None where memory is not on cgroup v2: a host with v1
/// alone has no such line, and a hybrid host has one but keeps memory on
/// v1 (a line `N:...memory...:PATH`), so that v2 has no memory files.
pub fn cgroup_dir(root: &Path, named: &str) -> Option<PathBuf> {
    let on_v1 = named.lines().any(|line| {
        let mut fields = line.splitn(3, ':');
        let (_, controllers) = (fields.next(), fields.next().unwrap_or(""));
        controllers
            .split(',')
            .any(|controller| controller == "memory")
    });
    if on_v1 {
        return None;
    }
    let path = v2_cgroup(named)?;
    Some(root.join(path.trim_start_matches('/')))
}

/// The path of the cgroup v2 a process is in, as `/proc/self/cgroup`
/// gives it: the line `0::PATH`.
fn v2_cgroup(named: &str) -> Option<&str> {
    named.lines().find_map(|line| line.strip_prefix("0::"))
}

/// The figure in kB on the status line `name`, as `RssAnon:   2000 kB`.
fn status_kib(status: &str, name: &str) -> Option<u64> {
    let line = status.lines().find_map(|line| line.strip_prefix(name))?;
    line.split_whitespace().next()?.parse().ok()
}

/// Each of `wanted` that a file of `key value` lines has, in that order.
fn keyed(text: &str, wanted: &[&'static str]) -> Vec<(&'static str, u64)> {
    wanted
        .iter()
        .filter_map(|key| {
            let value = text.lines().find_map(|line| {
                let (named, value) = line.split_once(' ')?;
                (named == *key).then(|| value.trim().parse().ok())?
            })?;
            Some((*key, value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Review of #165, M2: where a process's cgroup v2 directory is, from
    /// what `/proc/self/cgroup` says, under the cgroup v2 mount `root`.
    #[test]
    fn the_cgroup_directory_is_found_only_where_memory_is_on_cgroup_v2() {
        let root = Path::new("/sys/fs/cgroup");
        // A container in a cgroup namespace of its own.
        assert_eq!(cgroup_dir(root, "0::/\n"), Some(root.to_path_buf()));
        // A systemd service or scope, as on a host.
        assert_eq!(
            cgroup_dir(root, "0::/system.slice/x.scope\n"),
            Some(root.join("system.slice/x.scope"))
        );
        // A hybrid host: v2 is mounted beside v1, but memory is v1's, so
        // v2 has no memory files to read.
        let hybrid = "12:memory:/user.slice\n11:cpu,cpuacct:/user.slice\n0::/user.slice/x.scope\n";
        assert_eq!(cgroup_dir(root, hybrid), None);
        // A host with v1 alone.
        let v1 = "12:memory:/docker/abc\n4:pids:/docker/abc\n1:name=systemd:/docker/abc\n";
        assert_eq!(cgroup_dir(root, v1), None);
        // Nothing said.
        assert_eq!(cgroup_dir(root, ""), None);
    }

    /// On Linux, this process's own files are read: its anonymous and
    /// file-backed memory always, and its cgroup's memory where cgroup v2
    /// is mounted.
    #[cfg(target_os = "linux")]
    #[test]
    fn this_process_is_read_as_linux_has_it() {
        let memory = MemoryFiles::of_this_process().read();
        assert!(memory.anon.is_some_and(|bytes| bytes > 0), "{memory:?}");
        assert!(memory.file.is_some(), "{memory:?}");
        // Not in the root cgroup, which has no memory.current of its own.
        let own = std::fs::read_to_string("/proc/self/cgroup")
            .ok()
            .and_then(|named| cgroup_dir(Path::new("/sys/fs/cgroup"), &named))
            .map(|dir| dir.join("memory.current"));
        if own.is_some_and(|current| current.exists()) {
            assert!(memory.current.is_some_and(|bytes| bytes > 0), "{memory:?}");
        }
    }

    #[test]
    fn the_cgroup_v2_path_is_the_line_of_hierarchy_zero() {
        assert_eq!(v2_cgroup("0::/\n"), Some("/"));
        assert_eq!(
            v2_cgroup("12:memory:/old\n0::/system.slice/vellev.service\n"),
            Some("/system.slice/vellev.service")
        );
        assert_eq!(v2_cgroup("12:memory:/old\n"), None);
    }

    #[test]
    fn a_status_figure_is_read_in_kib_by_its_whole_name() {
        let status = "VmRSS:\t 3000 kB\nRssAnon:\t 2000 kB\nRssFile:\t 900 kB\n";
        assert_eq!(status_kib(status, "RssAnon:"), Some(2000));
        assert_eq!(status_kib(status, "RssFile:"), Some(900));
        assert_eq!(status_kib(status, "RssShmem:"), None);
    }

    /// A process's status and cgroup as these files say, `max` the cgroup's
    /// limit and `stat` its `memory.stat`, if it has one.
    fn files(max: &str, stat: Option<&str>) -> (tempfile::TempDir, MemoryFiles) {
        let dir = tempfile::tempdir().unwrap();
        let status = dir.path().join("status");
        std::fs::write(&status, "RssAnon:\t 2000 kB\n").unwrap();
        std::fs::write(dir.path().join("memory.max"), max).unwrap();
        if let Some(stat) = stat {
            std::fs::write(dir.path().join("memory.stat"), stat).unwrap();
        }
        let files = MemoryFiles::at(status, Some(dir.path().to_path_buf()));
        (dir, files)
    }

    /// One write holds a sixteenth at the most. A restart builds a write's
    /// log whole: with one of 243 MiB to replay, a 2 GiB node was killed on
    /// 5 of 6 first starts, so one that large is refused there.
    #[test]
    fn one_write_holds_a_sixteenth_of_the_cgroups_limit_at_the_most() {
        let most = |max: &str| files(max, None).1.write_bytes();
        assert_eq!(most("2147483648\n"), Some(128 << 20));
        assert_eq!(most("4294967296\n"), Some(256 << 20));
        assert_eq!(most("max\n"), None);
    }

    /// A tenant's capacity is the share asked of the cgroup's limit: none at
    /// 0, or with no limit.
    #[test]
    fn a_tenants_capacity_is_a_share_of_the_cgroups_limit() {
        let of = |max: &str, percent| files(max, None).1.tenant_capacity(percent);
        let percent = crate::config::DEFAULT_TENANT_MEMORY_PERCENT;
        let share = 2_147_483_648 * usize::from(percent) / 100;
        assert_eq!(of("2147483648\n", percent), Some(share));
        // The default itself: 512 MiB of live data on a node of 2 GiB.
        assert_eq!(of("2147483648\n", percent), Some(512 << 20));
        assert_eq!(of("1000000\n", 99), Some(990_000));
        assert_eq!(of("2147483648\n", 0), None);
        assert_eq!(of("max\n", percent), None);
    }

    /// The hard line is the share asked of the cgroup's limit, acting again
    /// at once on a climb of a fiftieth of the limit, and measured by the cgroup's
    /// anonymous memory, or the process's where it says none.
    #[test]
    fn the_hard_line_is_a_share_of_the_cgroups_limit() {
        let (_dir, limited) = files("1000000\n", Some("anon 4096\nfile 9\n"));
        let line = limited.clone().hard_line(85).unwrap();
        assert_eq!((line.at, line.rise), (850_000, 20_000));
        assert_eq!(line.every, Duration::from_secs(1));
        assert_eq!(line.settle, Duration::from_secs(10));
        assert_eq!(line.anon.anon(), Some(4096));
        assert!(limited.hard_line(0).is_none(), "0 is off");

        let (_dir, unsaid) = files("1000000\n", None);
        assert_eq!(unsaid.hard_line(85).unwrap().anon.anon(), Some(2000 * 1024));

        let (_dir, unbounded) = files("max\n", None);
        assert!(unbounded.hard_line(85).is_none(), "no limit, no line");
    }

    #[test]
    fn only_the_keys_wanted_are_read_and_a_key_is_never_a_prefix_of_another() {
        let events = "low 0\nhigh 3\nmax 4\noom 1\noom_kill 2\noom_group_kill 9\n";
        assert_eq!(
            keyed(events, &EVENTS),
            vec![("high", 3), ("max", 4), ("oom", 1), ("oom_kill", 2)]
        );
        assert_eq!(keyed("anon 5\n", &KINDS), vec![("anon", 5)]);
    }

    #[test]
    fn waiting_writes_are_bounded_by_the_smaller_of_the_cgroup_and_the_machine() {
        let dir = tempfile::tempdir().unwrap();
        let meminfo = dir.path().join("meminfo");
        let max = dir.path().join("memory.max");
        let files = MemoryFiles::at(dir.path().join("status"), Some(dir.path().into()));
        // Neither can be read.
        assert_eq!(files.waiting_bytes().0, 128 << 20);
        std::fs::write(&meminfo, "MemTotal:        4194304 kB\n").unwrap();
        assert_eq!(files.waiting_bytes().0, 256 << 20);
        std::fs::write(&max, "2147483648\n").unwrap();
        assert_eq!(files.waiting_bytes().0, 128 << 20);
        std::fs::write(&max, "8589934592\n").unwrap();
        assert_eq!(files.waiting_bytes().0, 256 << 20);
        std::fs::remove_file(&meminfo).unwrap();
        assert_eq!(files.waiting_bytes().0, 512 << 20);
    }
}
