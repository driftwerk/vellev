"""The verdict's rules can each fail a run."""
import copy, os, sys, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import judge

RUN = {"build": "change", "arm": "throttle10", "throttle": "10", "rows": "ok",
       "after_load": "oomkilled=false running=true", "after_check": "oomkilled=false running=true"}
LOAD = {"cgroup_samples": 700, "peak_anon": 1 << 30, "took": 150,
        "throttle": {"started": 60, "writers_acked_before": 64}}
PROXY = {"refused_log": 500, "refused_other": 0, "windows": [[100.0, 110.0]], "landed_after_refusals": [9]}
LOGS = {"put_again": 3, "merge_stopped_at_line": 0, "let_go_at_line": 0}


def judged(where=None, **changed):
    parts = {"run": copy.deepcopy(RUN), "load": copy.deepcopy(LOAD), "proxy": copy.deepcopy(PROXY),
             "logs": copy.deepcopy(LOGS)}
    if where:
        parts[where].update(changed)
    return judge.judge_run(parts["run"], parts["load"], parts["proxy"], parts["logs"])


class Rules(unittest.TestCase):
    def test_the_line_is_the_nodes(self):
        self.assertEqual(judge.PASS_LINE, 1825361100)

    def test_a_good_run_passes(self):
        self.assertEqual(judged(), ([], []))

    def test_failures(self):
        for where, changed in [
            ("run", {"after_load": "oomkilled=true running=false"}),
            ("run", {"restart_2g": "oomkilled=true running=false"}),
            ("run", {"rows": "bad"}),
            ("load", {"peak_anon": judge.PASS_LINE}),
        ]:
            self.assertTrue(judged(where, **changed)[0], changed)

    def test_runs_that_prove_nothing(self):
        for where, changed in [
            ("run", {"rows": "unchecked"}),
            ("load", {"cgroup_samples": 0}),
            ("load", {"took": 65}),
            ("load", {"throttle": {"started": None}}),
            ("load", {"throttle": {"started": 60, "writers_acked_before": 63}}),
            ("proxy", {"refused_log": 0}),
            ("proxy", {"refused_other": 1}),
            ("proxy", {"windows": [[100.0, 105.0]]}),
            ("proxy", {"windows": []}),
            ("proxy", {"landed_after_refusals": [3]}),
            ("logs", {"put_again": 0}),
        ]:
            self.assertTrue(judged(where, **changed)[1], changed)


if __name__ == "__main__":
    unittest.main()
