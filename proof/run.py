"""One run of the checks for a restore made without opening: format, Clippy, the tests of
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
BACKING = "crates/vellev-node/src/backing.rs"
CARRIED = "crates/vellev-storage/src/partition/unreplayed.rs"
STATE = "crates/vellev-storage/src/state.rs"

NODE = ["-p", "vellev-node", "--test", "node"]

REPLAY = "a_tenant_whose_replay_panics_is_restored_from_elsewhere_once_what_is_set_aside_is_named"
KEEPS = "a_restore_without_opening_keeps_ids_answers_and_the_chain_and_can_be_asked_again"
SHIPS = "shipping_goes_on_past_a_restore_without_opening_and_can_bring_back_what_it_set_aside"
REFUSED = "a_restore_without_opening_refused_leaves_the_tenant_this_node_serves_as_it_was"
UNREACHED = "a_restore_that_reaches_no_checkpoint_gives_out_no_id_made_after_what_it_restores"
HELD = "a_restore_without_opening_is_refused_where_another_node_holds_the_tenant"

# What is taken out, the file, the text as it is, the text instead, the test.
TAKEN_OUT = [
    # The fix itself: without it the tenant is opened first, which panics.
    ("without-opening", LIB,
     "let skipped = matches!(elsewhere, Some(Replay::Skipped { .. }));",
     "let skipped = false;",
     NODE, REPLAY),
    ("exact-end", LIB, "to == last =>", "to >= last =>", NODE, REPLAY),
    ("ids-from-the-time", STATE,
     "\n                .max(self.ids_from),", ",",
     NODE, REPLAY),
    # A fixed gap past the greater of what is carried and the target's own,
    # which does not add up over two restores.
    ("ids-past-a-fixed-gap", STATE,
     ".max(self.ids_from),",
     ".max((self.catalog.next_id().max(target.catalog.next_id()))\n"
     "                    + if self.ids_from > 0 { 1 << 20 } else { 0 }),",
     NODE, UNREACHED),
    # The gap added before the greater of the two is taken, not after.
    ("ids-before-the-target", STATE,
     "(self.catalog.next_id())\n"
     "                .max(target.catalog.next_id())\n"
     "                .max(self.ids_from),",
     "(self.catalog.next_id() + if self.ids_from > 0 { 1 << 20 } else { 0 })\n"
     "                .max(target.catalog.next_id()),",
     NODE, UNREACHED),
    ("whole-walk", CARRIED, " && !read_to_the_start", "",
     NODE, "a_walk_back_to_the_first_commit_counts_as_whole_without_a_checkpoint"),
    ("marker-cleared", LIB,
     "            self.node.0.opened().lost.remove(tenant);\n",
     "            let _ = tenant;\n",
     NODE, HELD),
    ("asked-before", CARRIED,
     "cursor = self.named_before(coordinator, expected).await?;",
     "cursor = None;",
     NODE, REPLAY),
    ("left-out-kept", CARRIED, "self.left_out.push(*id);", "let _ = id;", NODE, KEEPS),
    ("answers-kept", CARRIED,
     "answers.remember(log.position, answered.clone());", "let _ = answered;",
     NODE, KEEPS),
    ("chain-kept", CARRIED, "checkpoint: key,", "checkpoint: None,", NODE, KEEPS),
    ("shipping-not-rebased", LIB, "lost && !skipped", "lost", NODE, SHIPS),
    ("refused-before-letting-go", BACKING,
     "        held.set_aside(from, replay)?;\n", "",
     NODE, REFUSED),
]

# Where taking the part out needs more than the one change to compile.
ALSO = {}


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
