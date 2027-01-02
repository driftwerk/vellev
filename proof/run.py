"""One run of the checks for the reopen wait: format, Clippy, the tests of
vellev-storage, vellev-node and vellev, then each new test with its part taken
out.

    python3 -I run.py HEAD STOP [JOBS]
    python3 -I run.py HEAD --check

HEAD is the full commit to run. STOP is a hard stop time in UTC, as
2027-01-02T07:00:00Z: whatever runs then is killed. JOBS is cargo's build
jobs, 8 if left out. --check only looks that every part to take out is there.

From the environment: RUN_WORKTREE, the checkout to run in; for a run,
RUN_TARGET, cargo's target folder, and RUN_LOGS, a folder not yet there, in one
that is; RUN_MEMORY_GB, the memory wanted available, 16 if not set.
"""

import datetime
import os
import pathlib
import signal
import subprocess
import sys

WORKTREE = pathlib.Path(os.environ["RUN_WORKTREE"])

LIB = "crates/vellev-node/src/lib.rs"
WAIT = "crates/vellev-node/src/panicked.rs"

NODE = ["-p", "vellev-node", "--test", "node"]
UNIT = ["-p", "vellev-node", "--lib"]
HTTP = ["-p", "vellev", "--test", "waiting_to_reopen"]
LOGGED = ["-p", "vellev", "--test", "waiting_logged"]
STORAGE = ["-p", "vellev-storage", "--lib"]
ANSWERS = ["-p", "vellev", "--lib"]

PARTITION = "crates/vellev-storage/src/partition.rs"
# How a panic off the async threads is told apart, and how it was not.
TOLD_APART = (
    ".map_err(StorageError::unjoined);\n    account::stepped();",
    ".map_err(|error| StorageError::Background(error.to_string()));\n    account::stepped();",
)
OPENED_COUNTS = "                        node.0.open_panicked(&id);\n"
AS_AN_ERROR = "an_open_given_a_panic_as_an_error_counts_it_once"
COMMITS_WAIT = "a_tenant_whose_commits_keep_panicking_waits"

RESTORES = "each_kind_of_restore_is_made_while_a_tenant_waits_and_ends_its_wait"
HTTP_RESTORE = "a_tenant_that_waits_is_restored_through_the_api"
COUNTED = "a_tenant_waiting_is_counted_until_its_wait_ends_and_its_open_s_panic_logged"

# What is taken out, the file, the text as it is, the text instead, the test.
TAKEN_OUT = [
    ("doubling", WAIT, ".saturating_mul(1 << more.min(16))", "",
     NODE, "the_wait_doubles_with_each_panic_up_to_five_minutes"),
    ("forgetting", WAIT,
     "        counted.retain(|_, counted| counted.last.elapsed() < FORGOTTEN_AFTER);\n", "",
     NODE, "a_tenant_s_panics_are_forgotten_half_an_hour_after_the_last"),
    ("restore-let-through", LIB,
     "self.tenant_for(tenant, Opener::Restore).await",
     "self.tenant_for(tenant, Opener::Request).await",
     NODE, RESTORES),
    ("restore-ends-wait", LIB,
     "                self.0.panicked.forget(tenant);\n", "",
     NODE, RESTORES),
    ("http-restore-let-through", LIB,
     "self.tenant_for(tenant, Opener::Restore).await",
     "self.tenant_for(tenant, Opener::Request).await",
     HTTP, HTTP_RESTORE),
    ("http-step-passes-restore", "crates/vellev/src/server.rs",
     "Err(error @ (NodeError::Opening { .. } | NodeError::CopyHeld { .. })) => {",
     "Err(error @ (NodeError::Opening { .. } | NodeError::CopyHeld { .. }\n"
     "            | NodeError::WaitingToReopen { .. })) => {",
     HTTP, HTTP_RESTORE),
    ("send-on", LIB,
     "self.holder(tenant).await.unwrap_or_else(",
     "Ok::<Option<NodeId>, NodeError>(None).unwrap_or_else(",
     NODE, "a_waiting_node_sends_a_write_on_to_the_node_that_took_the_tenant"),
    ("retry-after", "crates/vellev/src/problem.rs",
     "            | NodeError::WaitingToReopen { wait, .. } => {\n",
     "             => {\n",
     HTTP, "a_write_to_a_tenant_that_waits_is_told_how_long"),
    ("once-an-opening", LIB,
     ".get_or_init(|| self.panicked.add(&self.tenant));",
     ".get_or_init(|| self.panicked.add(&self.tenant));\n"
     "            if self.given_up.load(Ordering::Relaxed) > 0 {\n"
     "                self.panicked.add(&self.tenant);\n"
     "            }",
     UNIT, "tests::both_tasks_of_one_opening_panicking_count_once"),
    ("gauge-comes-down", WAIT,
     "counted.values().filter_map(Counted::left).count()",
     "counted.values().filter(|counted| counted.panics > 1).count()",
     LOGGED, COUNTED),
    ("open-panic-logged", LIB,
     "tracing::error!(tenant = %tenant, panics, ?wait, \"a tenant's open panicked\");",
     "let _ = (panics, wait);",
     LOGGED, COUNTED),
    ("errors-not-counted", LIB,
     "                    let failure = error.storage().map(StorageError::root);\n",
     "                    node.0.panicked.add(&id);\n"
     "                    let failure = error.storage().map(StorageError::root);\n",
     NODE, "an_open_that_fails_with_an_error_never_makes_a_tenant_wait"),
    ("load-panic-told-apart", PARTITION, *TOLD_APART,
     STORAGE, "partition::tests::a_load_whose_replay_panics_says_that_it_panicked"),
    ("flush-panic-told-apart", PARTITION, *TOLD_APART,
     STORAGE, "partition::tests::a_flush_whose_work_panics_fails_and_the_next_makes_it"),
    ("commit-panic-told-apart", PARTITION, *TOLD_APART,
     STORAGE, "partition::tests::a_commit_whose_work_panics_fails_and_closes_the_writer"),
    ("copy-panic-told-apart", "crates/vellev-storage/src/piecewise/made.rs",
     ".map_err(StorageError::unjoined)?",
     ".map_err(|error| StorageError::Background(error.to_string()))?",
     STORAGE, "piecewise::made::tests::work_that_panics_as_a_copy_is_made_says_that_it_panicked"),
    ("panic-error-counted", LIB, OPENED_COUNTS, "", NODE, AS_AN_ERROR),
    ("panic-error-counted-once", LIB, OPENED_COUNTS, OPENED_COUNTS * 2, NODE, AS_AN_ERROR),
    ("drop-forgets", LIB,
     "        self.0.keys.forget(tenant);\n        self.0.panicked.forget(tenant);\n",
     "        self.0.keys.forget(tenant);\n",
     NODE, "a_dropped_tenant_s_panics_are_forgotten"),
    ("panic-answered-alike", "crates/vellev/src/problem.rs",
     "        | E::Background(_)\n        | E::Panicked(_) => Code::Internal,\n",
     "        | E::Background(_) => Code::Internal,\n        E::Panicked(_) => Code::Unavailable,\n",
     ANSWERS, "problem::tests::work_that_panicked_is_answered_as_work_that_did_not_finish"),
    ("commit-panic-counted", LIB,
     "        self.count_commit_panic();\n", "",
     NODE, COMMITS_WAIT),
    ("commit-panic-on-its-task", PARTITION,
     "            if std::thread::panicking() {\n"
     "                self.panicked.store(true, Ordering::SeqCst);\n"
     "            }\n", "",
     NODE, COMMITS_WAIT),
    ("commit-panic-off-the-threads", PARTITION,
     "                self.panicked.store(true, Ordering::SeqCst);\n"
     "            }\n"
     "            Err(_) => {}\n",
     "            }\n"
     "            Err(_) => {}\n",
     STORAGE, "partition::tests::a_commit_whose_work_panics_fails_and_closes_the_writer"),
    ("only-a-panic-counted", PARTITION,
     "            Err(_) => {}\n        }\n        done\n",
     "            Err(_) => self.panicked.store(true, Ordering::SeqCst),\n"
     "        }\n        done\n",
     NODE, "a_commit_the_store_fails_never_makes_a_tenant_wait"),
    ("holder-unread", LIB,
     "self.holder(tenant).await.unwrap_or_else(|error| {\n"
     "                    tracing::warn!(%tenant, %error, \"a waiting tenant's holder was not read\");\n"
     "                    None\n"
     "                });",
     "self.holder(tenant).await?;",
     NODE, "a_tenant_that_waits_is_told_so_though_its_holder_cannot_be_read"),
    ("whole-seconds", LIB,
     ".wait.as_nanos().div_ceil(1_000_000_000).max(1)",
     ".wait.as_secs_f64()",
     NODE, "the_wait_is_told_in_whole_seconds_rounded_up"),
]

# Where taking the part out needs more than the one change to compile.
ALSO = {
    "retry-after": [(
        "            | NodeError::Behind(_) => Self::unavailable(error.to_string()),",
        "            | NodeError::WaitingToReopen { .. }\n"
        "            | NodeError::Behind(_) => Self::unavailable(error.to_string()),",
    )],
}


def taken_out(name, path, old, new):
    """The file's text with the part taken out."""
    text = (WORKTREE / path).read_text()
    for old, new in [(old, new), *ALSO.get(name, [])]:
        found = text.count(old)
        if found != 1:
            sys.exit(f"{name}: {old!r} is in {path} {found} times, not once")
        text = text.replace(old, new)
    return text


def git(*args):
    done = subprocess.run(["git", "-C", str(WORKTREE), *args], capture_output=True, text=True, check=True)
    return done.stdout.strip()


def ready(head):
    if git("rev-parse", "HEAD") != head:
        sys.exit(f"HEAD is {git('rev-parse', 'HEAD')}, not {head}")
    if git("status", "--porcelain"):
        sys.exit("the worktree is not clean")
    for name, path, old, new, _, _ in TAKEN_OUT:
        taken_out(name, path, old, new)


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    head = sys.argv[1]
    ready(head)
    if sys.argv[2] == "--check":
        print(f"ready: {len(TAKEN_OUT)} parts to take out, each found once")
        return
    stop = datetime.datetime.fromisoformat(sys.argv[2].replace("Z", "+00:00"))
    jobs = sys.argv[3] if len(sys.argv) > 3 else "8"
    now = lambda: datetime.datetime.now(datetime.timezone.utc)
    if stop.tzinfo is None or stop <= now():
        sys.exit("STOP must be a UTC time yet to come")
    available = next(
        int(line.split()[1]) // (1024 * 1024)
        for line in open("/proc/meminfo")
        if line.startswith("MemAvailable:")
    )
    wanted = int(os.environ.get("RUN_MEMORY_GB", "16"))
    if available < wanted:
        sys.exit(f"{available} GB of memory available, and {wanted} are wanted")
    target = os.environ["RUN_TARGET"]
    logs = pathlib.Path(os.environ["RUN_LOGS"])
    # Made once: a second run is not started over the first's logs.
    logs.mkdir()
    env = dict(
        os.environ,
        CARGO_TARGET_DIR=target,
        CARGO_BUILD_JOBS=jobs,
        CARGO_PROFILE_DEV_DEBUG="line-tables-only",
        CARGO_TERM_COLOR="never",
        RUST_BACKTRACE="1",
    )
    for signalled in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(signalled, lambda number, _: sys.exit(f"signal {number}"))

    def say(line):
        line = f"{now():%H:%M:%S} {line}"
        print(line, flush=True)
        with open(logs / "summary.txt", "a") as summary:
            summary.write(line + "\n")

    def cargo(name, *args):
        """Run cargo until it ends or STOP comes; its exit code and output."""
        left = (stop - now()).total_seconds()
        if left <= 0:
            say(f"STOPPED before {name}")
            sys.exit(3)
        log = logs / f"{name}.log"
        with open(log, "w") as out:
            running = subprocess.Popen(
                ["cargo", *args], cwd=WORKTREE, env=env, stdout=out,
                stderr=subprocess.STDOUT, start_new_session=True,
            )
            try:
                code = running.wait(timeout=left)
            except subprocess.TimeoutExpired:
                say(f"STOPPED during {name}: see {log}")
                sys.exit(3)
            finally:
                if running.poll() is None:
                    os.killpg(running.pid, signal.SIGKILL)
                    running.wait()
        return code, log.read_text(errors="replace")

    say(f"head {head}, jobs {jobs}, stop {stop:%Y-%m-%dT%H:%M:%SZ}")
    passed = True
    for name, args in [
        ("format", ["fmt", "--all", "--check"]),
        ("clippy", ["clippy", "--workspace", "--all-targets", "--locked", "--", "-D", "warnings"]),
        ("tests", ["test", "--locked", "--no-fail-fast",
                   "-p", "vellev-storage", "-p", "vellev-node", "-p", "vellev"]),
    ]:
        code, _ = cargo(name, *args)
        say(f"{name}: {'passed' if code == 0 else f'FAILED, exit {code}'}")
        passed &= code == 0
    if not passed:
        say("something failed, so nothing is taken out: report before running again")
        sys.exit(1)

    unseen = 0
    for name, path, old, new, target, test in TAKEN_OUT:
        original = (WORKTREE / path).read_text()
        try:
            (WORKTREE / path).write_text(taken_out(name, path, old, new))
            _, output = cargo(f"without-{name}", "test", "--locked", *target, "--", "--exact", test)
        finally:
            (WORKTREE / path).write_text(original)
        # A test that ran and failed, not a build that did.
        failed = "test result: FAILED. 0 passed; 1 failed" in output
        unseen += not failed
        say(f"without {name}: {test} {'failed, as it should' if failed else 'DID NOT FAIL AS A TEST'}")
    if git("status", "--porcelain"):
        say("the worktree is not as it was")
        sys.exit(2)
    say(f"done: {len(TAKEN_OUT) - unseen} of {len(TAKEN_OUT)} parts seen to be needed")
    sys.exit(1 if unseen else 0)


main()
