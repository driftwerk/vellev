"""The verdict's rules can each fail a run."""
import contextlib, copy, datetime, io, json, os, sys, tempfile, unittest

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


BEGAN = 1_800_000_000


def logged(seconds, message):
    """A line as the node logs it, seconds after the load began."""
    at = datetime.datetime.fromtimestamp(BEGAN + seconds, datetime.timezone.utc)
    return json.dumps({"timestamp": at.isoformat().replace("+00:00", "Z"), "level": "INFO",
                       "fields": {"message": message}}) + "\n"


def stop(seconds):
    return logged(seconds, judge.STOPPED)


def let_go(seconds):
    return logged(seconds, judge.LET_GO)


class Line60(unittest.TestCase):
    def table(self, log, restart_log="", peak=None, build="change"):
        """(verdict, what was printed) of an arm of three good runs a build,
        with these logs and this peak in the runs of one build."""
        line = judge.node_line(60)
        with tempfile.TemporaryDirectory() as out:
            for which in ("main", "change"):
                for rep in (1, 2, 3):
                    mine = which == build
                    name = f"{out}/line60-{which}-{rep}"
                    files = {
                        "run.json": dict(RUN, build=which, arm="line60", throttle="30", line="60"),
                        "sum.json": dict(LOAD, began=BEGAN, peak_anon=peak if mine and peak else line),
                        "proxy.json": dict(PROXY, windows=[[BEGAN + 60, BEGAN + 90]]),
                    }
                    for suffix, content in files.items():
                        with open(f"{name}.{suffix}", "w") as f:
                            json.dump(content, f)
                    with open(f"{name}.node.log", "w") as f:
                        f.write(log if mine else stop(70) + let_go(70))
                    if mine and restart_log:
                        with open(f"{name}.restart-2g.node.log", "w") as f:
                            f.write(restart_log)
            said = io.StringIO()
            with contextlib.redirect_stdout(said):
                verdict = judge.table(out, "line60", 3)
            return verdict, said.getvalue()

    def test_a_stop_then_a_let_go_under_the_load_passes(self):
        verdict, said = self.table(stop(70) + let_go(70.001))
        self.assertEqual(verdict, 0, said)
        self.assertIn("reached True, under the throttle or 15 s after True", said)

    def test_let_go_before_the_stop_is_not_the_point(self):
        self.assertEqual(self.table(let_go(70) + stop(71))[0], 2)

    def test_only_in_the_row_check_is_not_the_point(self):
        self.assertEqual(self.table(stop(200) + let_go(201))[0], 2)

    def test_a_stop_under_the_load_and_a_let_go_after_it_is_not_the_point(self):
        self.assertEqual(self.table(stop(149) + let_go(151))[0], 2)

    def test_only_in_a_restart_log_is_not_the_point(self):
        # Times inside the load, so that only the file keeps them out.
        self.assertEqual(self.table("", restart_log=stop(70) + let_go(71))[0], 2)

    def test_outside_the_throttle_is_reported_and_does_not_decide(self):
        for log in (stop(20) + let_go(21), stop(104) + let_go(106)):
            verdict, said = self.table(log)
            self.assertEqual(verdict, 0, said)
            self.assertIn("reached True, under the throttle or 15 s after False", said)

    def test_307_mib_over_the_line_fails_the_change_only(self):
        line, log = judge.node_line(60), stop(70) + let_go(70)
        self.assertEqual(self.table(log, peak=line + (307 << 20) - 1)[0], 0)
        self.assertEqual(self.table(log, peak=line + (307 << 20))[0], 1)
        verdict, said = self.table(log, peak=line + (400 << 20), build="main")
        self.assertEqual(verdict, 0, said)
        self.assertIn("by 400.0 MiB", said)


if __name__ == "__main__":
    unittest.main()
