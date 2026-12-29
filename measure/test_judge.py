"""The verdict's rules can each fail a run."""
import contextlib, copy, datetime, io, json, os, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import judge

RUN = {"build": "change", "arm": "throttle10", "throttle": "10", "rows": "ok",
       "after_load": "oomkilled=false running=true", "after_check": "oomkilled=false running=true",
       "end_final": "exit=0 oomkilled=false running=true"}
def acked_at(at, tenants=64):
    return {f"t{t}": at for t in range(1, tenants + 1)}


# Long after any throttle these tests make.
LOAD = {"cgroup_samples": 700, "peak_anon": 1 << 30, "began": 1_800_000_000, "took": 150,
        "last_acked": acked_at(2_000_000_000),
        "cgroup_first": 0.3, "cgroup_last": 150.4, "cgroup_gap": 0.4,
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


    def test_a_restart_or_a_node_gone_after_the_check_stops_a_pass(self):
        for changed in [
            {"restart_2g": "oomkilled=false running=true"},
            {"after_check": "oomkilled=false running=false"},
            {"end_final": "exit=101 oomkilled=false running=false"},
            {"end_final": "gone"},
            {"end_before_2g": "exit=1 oomkilled=false running=false"},
        ]:
            self.assertTrue(judged("run", **changed)[0], changed)

    def test_a_state_not_recorded_proves_nothing(self):
        for key in ("after_check", "end_final"):
            run = {k: v for k, v in RUN.items() if k != key}
            self.assertTrue(judge.judge_run(run, LOAD, PROXY, LOGS)[1], key)

    def test_a_kill_at_the_first_start_is_a_kill(self):
        run = {"build": "change", "arm": "throttle10", "rows": "unchecked",
               "end_start": "exit=137 oomkilled=true running=false"}
        failed, nothing = judge.judge_run(run, {}, {}, LOGS)
        self.assertEqual(failed, ["killed for memory"])
        self.assertTrue(nothing)

    def test_samples_must_cover_the_load_without_a_long_gap(self):
        for changed in [{"cgroup_first": 2.1}, {"cgroup_last": 147.9}, {"cgroup_gap": 2.1},
                        {"cgroup_first": None}]:
            self.assertTrue(judged("load", **changed)[1], changed)
        self.assertEqual(judged("load", cgroup_first=2, cgroup_last=148, cgroup_gap=2), ([], []))

    def test_a_peak_over_the_line_fails_though_samples_are_missing(self):
        failed, nothing = judged("load", peak_anon=judge.PASS_LINE, cgroup_gap=30)
        self.assertTrue(failed and nothing)


    def test_the_change_must_have_all_64_acked_after_the_throttle(self):
        # PROXY's throttle ends at 110.
        def said(last_acked):
            return [why for why in judged("load", last_acked=last_acked)[1] if "after the throttle ended" in why]

        stuck = dict(acked_at(120.0), t7=105.0)
        for last_acked in (stuck, acked_at(110.0), acked_at(120.0, 63), {}):
            self.assertTrue(said(last_acked), last_acked)
        self.assertEqual(said(acked_at(110.1)), [])

    def test_sixteen_tenants_must_still_be_acked_in_the_final_30_s(self):
        # The load runs from 0 to 150: its final 30 s are from 120 on.
        def judged_with(at_the_end):
            last_acked = dict(acked_at(115.0), **acked_at(120.0, at_the_end))
            return judged("load", began=0, last_acked=last_acked)

        self.assertEqual(judged_with(16), ([], []))
        failed, nothing = judged_with(15)
        self.assertEqual((failed, len(nothing)), ([], 1))
        self.assertIn("final 30 s of the load: 15, under 16", nothing[0])
        for build, run in (("main", {"build": "main"}), ("killed", {"after_load": "oomkilled=true running=false"})):
            why = judge.judge_run(dict(RUN, **run), dict(LOAD, began=0, last_acked={}), PROXY, LOGS)[1]
            self.assertFalse([w for w in why if "final 30 s" in w], build)

    def test_a_missing_or_zero_peak_proves_nothing(self):
        for load in (dict(LOAD, peak_anon=0), {k: v for k, v in LOAD.items() if k != "peak_anon"}):
            for arm in ("throttle10", "line60"):
                nothing = judge.judge_run(dict(RUN, arm=arm), load, PROXY, LOGS)[1]
                self.assertIn("no peak of anon recorded", nothing, arm)

    def test_the_acks_of_main_and_of_a_killed_run_decide_nothing(self):
        load = dict(LOAD, last_acked={})
        self.assertEqual(judge.judge_run(dict(RUN, build="main", arm="throttle30", throttle="10"),
                                         load, PROXY, LOGS), ([], []))
        killed = dict(RUN, after_load="oomkilled=true running=false")
        self.assertFalse([why for why in judge.judge_run(killed, load, PROXY, LOGS)[1] if "acknowledged" in why])

    def test_a_killed_runs_samples_may_end_before_the_load_does(self):
        cover = "the memory samples do not cover the whole load"
        load = dict(LOAD, cgroup_last=40)
        killed = dict(RUN, after_load="oomkilled=true running=false")
        self.assertNotIn(cover, judge.judge_run(killed, load, PROXY, LOGS)[1])
        self.assertIn(cover, judge.judge_run(RUN, load, PROXY, LOGS)[1])
        # Its start and its gaps still count.
        self.assertIn(cover, judge.judge_run(killed, dict(load, cgroup_first=3), PROXY, LOGS)[1])


class Table(unittest.TestCase):
    def table(self, change={}, main={}, run={}):
        """(verdict, printed) of a throttle30 arm with these peaks and, in the
        change's runs, these records."""
        with tempfile.TemporaryDirectory() as out:
            for which, load in (("main", main), ("change", change)):
                for rep in (1, 2, 3):
                    name = f"{out}/throttle30-{which}-{rep}"
                    kept = dict(RUN, build=which, arm="throttle30", throttle="30")
                    files = {
                        "run.json": dict(kept, **(run if which == "change" else {})),
                        "sum.json": dict(LOAD, **load),
                        "proxy.json": dict(PROXY, windows=[[100.0, 130.0]], upstream_errors=7),
                    }
                    for suffix, content in files.items():
                        with open(f"{name}.{suffix}", "w") as f:
                            json.dump(content, f)
            said = io.StringIO()
            with contextlib.redirect_stdout(said):
                verdict = judge.table(out, "throttle30", 3)
            return verdict, said.getvalue()

    def test_how_many_were_acked_after_the_throttle_is_printed_for_every_run(self):
        verdict, said = self.table(main={"began": 0, "last_acked": acked_at(200.0, 5)})
        self.assertEqual(verdict, 0, said)
        self.assertEqual(said.count("tenants acked after the throttle 5,"), 3, said)
        self.assertEqual(said.count("tenants acked after the throttle 64,"), 3, said)
        self.assertEqual(said.count("tenants acked in the final 30 s 5,"), 3, said)
        self.assertEqual(said.count("tenants acked in the final 30 s 64,"), 3, said)

    def test_the_proxys_502s_are_printed(self):
        self.assertIn("proxy 502s 7", self.table()[1])

    def test_over_the_line_with_main_under_it_fails(self):
        self.assertEqual(self.table(change={"peak_anon": judge.PASS_LINE})[0], 1)

    def test_over_the_line_as_main_is_not_blamed_and_not_a_pass(self):
        over = {"peak_anon": judge.PASS_LINE}
        verdict, said = self.table(change=over, main=over)
        self.assertEqual(verdict, 2, said)
        self.assertIn("main went over the line too", said)

    def test_main_over_the_line_alone_does_not_stop_a_pass(self):
        self.assertEqual(self.table(main={"peak_anon": judge.PASS_LINE})[0], 0)

    def test_another_failure_still_fails_though_main_went_over(self):
        over = {"peak_anon": judge.PASS_LINE}
        self.assertEqual(self.table(change=over, main=over, run={"rows": "bad"})[0], 1)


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
        self.assertIn("reached True, under the throttle True", said)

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
            self.assertIn("reached True, under the throttle False", said)

    def test_a_pass_says_whether_the_point_was_met_while_the_throttle_was_on(self):
        said = self.table(stop(70) + let_go(71))[1]
        self.assertIn("VERDICT line60: PASS; a stop and let-go while the throttle was on: in 3 run(s)", said)
        # Just after it ended, which is not while it was on.
        said = self.table(stop(95) + let_go(96))[1]
        self.assertIn("VERDICT line60: PASS; no run of the change", said)
        self.assertIn("that case was not tested", said)

    def test_307_mib_over_the_line_fails_the_change_only(self):
        line, log = judge.node_line(60), stop(70) + let_go(70)
        self.assertEqual(self.table(log, peak=line + (307 << 20) - 1)[0], 0)
        self.assertEqual(self.table(log, peak=line + (307 << 20))[0], 1)
        verdict, said = self.table(log, peak=line + (400 << 20), build="main")
        self.assertEqual(verdict, 0, said)
        self.assertIn("by 400.0 MiB", said)


if __name__ == "__main__":
    unittest.main()
