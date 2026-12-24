#!/usr/bin/env python3
"""DW-1160: can a deployment move between two vellev images and back safely?

Made-up data only.

  run.py selftest                   the pass rules fail on the figures they must fail on
  run.py wayback  [--sabotage]      A: old, new, old, restarted, new (killed), old
  run.py restore  [--sabotage]      A: a backup of each version restored by the other
  run.py memory   production|steady [--sabotage]     B
  run.py backupmem                  B: memory and search speed while a backup runs
  run.py sched    switch|full [--sabotage row|off]   backups the node makes by itself
  run.py slowsql                    the steady load, with Postgres logging slow statements

Exit status: 0 pass, 1 fail, 2 no result.
"""
import argparse, json, os, sys, traceback

from common import OUT_DIR, Now, say

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("test", choices=["selftest", "wayback", "restore", "memory", "backupmem", "sched", "slowsql"])
    p.add_argument("load", nargs="?", choices=["production", "steady", "switch", "full", "back", "alone"])
    # row: one dropped before a comparison or count. kill: the node killed under load (memory).
    p.add_argument("--sabotage", choices=["row", "kill", "off", "oom"])
    a = p.parse_args()
    os.makedirs(OUT_DIR, exist_ok=True)
    name = "-".join(x for x in (a.test, a.load, f"sabotage-{a.sabotage}" if a.sabotage else None) if x)
    Now.out = f"{OUT_DIR}/{name}.txt"
    try:
        if a.test == "selftest":
            from selftest import selftest
            verdict, detail = selftest()
        elif a.test == "wayback":
            from wayback import wayback
            verdict, detail = wayback(a.sabotage)
        elif a.test == "restore":
            from restore import restore
            verdict, detail = restore(a.sabotage)
        elif a.test == "memory":
            from memory import memory
            verdict, detail = memory(a.load or "production", a.sabotage)
        elif a.test == "sched":
            from sched import sched
            verdict, detail = sched(a.load or "switch", a.sabotage)
        elif a.test == "slowsql":
            from slowsql import slowsql
            verdict, detail = slowsql()
        else:
            from backupmem import backupmem
            verdict, detail = backupmem()
    except Exception as error:
        say(traceback.format_exc())
        # Going back, a node that won't start or refuses what is asked of it is what the test is for.
        verdict = "fail" if a.test in ("wayback", "restore", "sched") and isinstance(error, RuntimeError) else "no result"
        detail = repr(error)
    say(f"RESULT {name}: {verdict.upper()}", json.dumps(detail))
    with open(f"{OUT_DIR}/{name}.json", "w") as f:
        json.dump({"verdict": verdict, "detail": detail}, f, indent=1)
    sys.exit({"pass": 0, "fail": 1}.get(verdict, 2))
