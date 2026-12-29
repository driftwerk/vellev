"""DW-1214 scratch: does the trial's gate fail where it must? Needs no Docker.

Calls final.trial_gate, the function the trial itself ends with.
"""
import contextlib, io, sys

sys.argv = ["final.py", "trial", "1"]  # what final reads as it is imported
import final


def run(step, state="survived", rows="rows-match"):
    """A trial run as one_run returns it, with every expected line."""
    marks = {"walk-end": 1, "segments-loaded": 1, "walk-decoded": len(final.WRITES), "applied": len(final.WRITES)}
    if step == final.S2:
        marks["apply-decoded"] = len(final.WRITES)
    fields = [{"opt.dirty_decay_ms": "10000", "opt.muzzy_decay_ms": "0"},
              {"at": "sample", **{k: "1" for k in final.FIELDS}}]
    return {"step": step, "state": state, "rows": rows, "marks": marks, "fields": fields}


def gate(results):
    said = io.StringIO()
    with contextlib.redirect_stdout(said):
        code = final.trial_gate(results)
    return code, said.getvalue().splitlines()


def expect(results, code, *lines):
    got, said = gate(results)
    last = "TRIAL FAILED" if code else "TRIAL PASSED"
    if got != code or said != [*lines, last]:
        sys.exit(f"the gate is broken: exit {got} and {said}, where exit {code} and {[*lines, last]} were expected")


expect([run(final.S1), run(final.S2)], 0)
for at, step in enumerate((final.S1, final.S2)):
    for bad, named in (
        ({"state": "INVALID (never became ready)", "rows": "ROWS-UNKNOWN"}, "INVALID (never became ready)"),
        ({"state": "DIED-WHILE-COUNTING", "rows": "ROWS-UNKNOWN"}, "DIED-WHILE-COUNTING"),
        ({"rows": "ROWS-DIFFER"}, "ROWS-DIFFER"),
        ({"rows": "ROWS-UNKNOWN"}, "ROWS-UNKNOWN"),
    ):
        results = [run(final.S1), run(final.S2)]
        results[at] = run(step, **bad)
        expect(results, 1, f"TRIAL WRONG {step}: {named}")
    # A kill is a result: with every expected line it does not fail the gate.
    results = [run(final.S1), run(final.S2)]
    results[at] = run(step, state="KILLED", rows="ROWS-UNKNOWN")
    expect(results, 0)
    # With a line missing it does.
    del results[at]["marks"]["applied"]
    expect(results, 1, f"TRIAL MISSING {step}: mark applied: 0 of at least {len(final.WRITES)}")
print("the gate fails on each of the four and on a kill with a line missing, for either step, and passes otherwise",
      flush=True)
