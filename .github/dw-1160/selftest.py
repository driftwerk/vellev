"""DW-1160: each rule fails on what it must fail on."""
from rules import memory_verdict, backup_verdict
from node import bad_lines
from compare import compare
from sample import unreclaimable


def selftest():
    def rounds(old, new, **change):
        made = [{"tag": f"{v}{i}", "version": v, "killed": False, "lost": [], "finished": True, "peak_mib": p}
                for v, peaks in (("old", old), ("new", new)) for i, p in enumerate(peaks)]
        made[-1].update(change)
        return made

    base = ([100, 110, 120], [110, 130, 130])
    assert memory_verdict(rounds(*base))[0] == "pass"
    assert memory_verdict(rounds([100, 110, 120], [131, 131, 131]))[0] == "fail"
    assert memory_verdict(rounds(*base, killed=True))[0] == "fail"
    assert memory_verdict(rounds(*base, lost=["one"]))[0] == "fail"
    assert memory_verdict(rounds(*base, finished=False))[0] == "no result"
    assert memory_verdict(rounds(*base)[:-1])[0] == "no result"

    def backups(new_adds=(100, 100, 128), new_p99=10.0, failed=0, **change):
        def made(v, i, adds, p99):
            return {"tag": f"{v}{i}", "version": v, "killed": False, "finished": True, "adds_mib": adds,
                    "searches_all": {"searches": 900, "failed": 0, "p99_ms": 10.0},
                    "searches_during": {"searches": 100, "failed": 0, "p99_ms": p99}}

        rs = [made("old", i, 300, 10.0) for i in range(3)] + [made("new", i, new_adds[i], new_p99) for i in range(3)]
        rs[-1]["searches_all"]["failed"] = failed
        rs[-1].update(change)
        return rs

    assert backup_verdict(backups())[0] == "pass"
    assert backup_verdict(backups(new_adds=(10, 10, 129)))[0] == "fail"
    assert backup_verdict(backups(killed=True))[0] == "fail"
    assert backup_verdict(backups(failed=1))[0] == "fail"
    assert backup_verdict(backups(new_p99=10.1))[0] == "fail"
    assert backup_verdict(backups(finished=False))[0] == "no result"

    error = '{"level":"ERROR","fields":{"message":"x"}}'
    assert bad_lines('{"level":"INFO"}\n' + error + "\nthread panicked at x\n") == [error, "thread panicked at x"]
    one = {"a/b": {"objects": {"1": "x", "2": "y"}, "keyword": [["1"]], "nearest": [["1"]]}}
    assert compare("selftest", one, one)
    for key, value in (("objects", {"1": "x"}), ("objects", {"1": "x", "2": "z"}),
                       ("objects", {"1": "x", "2": "y", "3": "z"}), ("keyword", [["2"]]), ("nearest", [["2"]])):
        assert not compare("selftest", one, {"a/b": {**one["a/b"], key: value}})
    stat = {"anon": 1, "shmem": 2, "sock": 4, "kernel": 100, "slab_reclaimable": 40}
    assert unreclaimable(stat) == 67
    return "pass", "the rules failed where they must"
