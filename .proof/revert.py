"""DW-1052 throwaway: take one fix out, leaving its test. Never merged."""
import subprocess
import sys

U = "crates/vellev-node/src/unflushed.rs"
L = "crates/vellev-node/src/lib.rs"
S = "crates/vellev-storage/src/state.rs"
D = "crates/vellev-storage/src/draft.rs"


def sub(path, old, new, times=1):
    text = open(path).read()
    assert text.count(old) == times, (path, old, text.count(old))
    open(path, "w").write(text.replace(old, new))


def lapsed_waiter_dropped():
    sub(U, "            if !tenant.held() {\n                lapsed.push(waits);\n",
        "            if !tenant.held() {\n                drop(waits);\n")
    sub(U, "        let mut lapsed = Vec::new();\n",
        "        let mut lapsed: Vec<Weak<TenantWork>> = Vec::new();\n")


def no_place_on_recovery():
    sub(L, "                    unflushed.take_place(&work);\n", "")


def vectorless_charged():
    base = subprocess.check_output(["git", "show", "4466003ef322fbcc956c0ad56a3f1a7d8407a5ff:" + D])
    open(D, "wb").write(base)
    sub(S, """        let made = draft.batch(mutations).is_ok();
        // None of a batch that cannot be made.
        let wanted = draft.wanted();
        let bytes = match made {
            true => draft.held_bytes(&wanted),
            false => mutations.iter().map(carried_bytes).sum(),
        };
""", """        let bytes = match draft.batch(mutations) {
            Ok(_) => draft.held_bytes(),
            Err(_) => mutations.iter().map(carried_bytes).sum(),
        };
        let (_, wanted) = draft.finish();
""")


def one_cause():
    sub(U, "        match node || !(work.failing() || !work.held()) {\n",
        "        match true || node {\n")


def no_wake_again():
    sub(U, "            let _ = work.flushes.try_send(());\n            return;\n",
        "            return;\n", 2)


def mark_not_due():
    sub(L, "std::mem::take(&mut asked) || early || work.flush_retried_at()",
        "std::mem::take(&mut asked) || work.flush_retried_at()")


def counted_though_unmakeable():
    sub(L, """        match self.work.writer.cannot_be_made(&batch.mutations) {
            Some(why) => self.work.told(why),
            None => {
                count();
                refused
            }
        }
""", """        count();
        match self.work.writer.cannot_be_made(&batch.mutations) {
            Some(why) => self.work.told(why),
            None => refused,
        }
""")


def lapsed_keeps_mark():
    sub(L, """                    if work.pressed.swap(false, Ordering::SeqCst) {
                        put_off = true;
""", """                    if work.pressed.load(Ordering::SeqCst) {
""")


globals()[sys.argv[1]]()
