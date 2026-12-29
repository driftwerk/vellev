"""How share.py scores a start. No node, no docker: python3 -B test_share.py"""
import json
import os
import subprocess
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
ARGS, sys.argv = sys.argv, ["share.py", "W", "1"]  # share.py reads its cell and job as it is imported

import rules  # noqa: E402
import share  # noqa: E402

NONE_BUILT = (0, 0, 0)
STOPPED = '{"fields":{"message":"at the memory line: a merge is stopped"}}'
LET_A_GO = '{"fields":{"message":"let go of a tenant at the memory line","tenant":"a"}}'


def scored(**changes):
    given = dict(killed=False, over_line=False, readings=[NONE_BUILT] * 3, expected=3, log="", answered=True,
                 gap=0.02, data="ok", wrong_content=False, void=None)
    given.update(changes)
    score, why, lost = share.verdict(**given)
    return score, lost


sys.argv = ["speed.py", "1"]
import speed  # noqa: E402

sys.argv = ARGS


class Judge(unittest.TestCase):
    def test_measured(self):
        self.assertEqual(scored(), ("measured", False))

    def test_over_the_line(self):
        self.assertEqual(scored(over_line=True), ("over", False))

    def test_killed_with_no_last_reading(self):
        readings = [NONE_BUILT, (None, None, None), (None, None, None)]
        self.assertEqual(scored(killed=True, readings=readings, answered=False), ("over", False))

    def test_killed_with_nothing_read_at_all(self):
        self.assertEqual(scored(killed=True, readings=[], log=None, answered=False), ("over", False))

    def test_over_counts_whatever_else_is_wrong(self):
        self.assertEqual(scored(over_line=True, gap=9.0, void="the disk is full", data="check failed"),
                         ("over", False))

    def test_over_or_killed_with_a_merge_shown_is_not_over(self):
        for shown in (dict(readings=[(1, 0, 0)] * 3), dict(readings=[(0, 1, 0)] * 3), dict(log=STOPPED)):
            self.assertEqual(scored(over_line=True, **shown), ("not measured", False), shown)
            self.assertEqual(scored(killed=True, **shown), ("not measured", False), shown)

    def test_a_merge_shown_under_the_line(self):
        self.assertEqual(scored(readings=[NONE_BUILT, NONE_BUILT, (5, 0, 0)]), ("not measured", False))
        self.assertEqual(scored(log=STOPPED), ("not measured", False))

    def test_a_missing_reading(self):
        for readings in ([NONE_BUILT] * 2, [NONE_BUILT, (None, 0, 0), NONE_BUILT],
                         [NONE_BUILT, NONE_BUILT, (0, None, 0)], [NONE_BUILT, NONE_BUILT, (0, 0, None)]):
            self.assertEqual(scored(readings=readings), ("not measured", False), readings)

    def test_other_things_not_had(self):
        for change in (dict(log=None), dict(answered=False), dict(gap=1.5), dict(data="check failed"),
                       dict(void="the disk is full")):
            self.assertEqual(scored(**change), ("not measured", False), change)

    def test_a_lost_or_wrong_row_beside_each_score(self):
        for change, score in ((dict(), "measured"), (dict(over_line=True), "over"),
                              (dict(gap=1.5), "not measured")):
            self.assertEqual(scored(data="data wrong", **change), (score, True))
            self.assertEqual(scored(wrong_content=True, **change), (score, True))

    def test_who_was_let_go(self):
        self.assertEqual(share.a_let_go(LET_A_GO, [NONE_BUILT]), "yes")
        self.assertEqual(share.a_let_go("", [(0, 0, 2)]), "unnamed")
        self.assertEqual(share.a_let_go("", [NONE_BUILT]), "no")
        self.assertEqual(share.a_let_go("", [(0, 0, None)]), "unknown")
        self.assertEqual(share.a_let_go(None, []), "unknown")


class OneStart(unittest.TestCase):
    """`one_start` itself, with all that touches the machine stood in for."""

    def start(self, anon_mib=1000, oom_kills=0, figures=NONE_BUILT, gone_after=None, data="ok"):
        said, reads = [], []

        class Sampler:
            anon = window = anon_mib << 20
            peak, over_at, read, gap = 0, None, 100, 0.02

            def figures(self):
                return "figures"

            def stop(self):
                pass

        Sampler.oom_kills = oom_kills

        def gauge(name, label=""):
            if name not in share.MERGE_FIGURES:
                return 0
            if not label and name == share.MERGE_FIGURES[0]:
                reads.append(name)
            if gone_after is not None and len(reads) > gone_after:
                return None
            return figures[share.MERGE_FIGURES.index(name)]

        class Ledger:
            rows = {}

            def __init__(self, *args, **kwargs):
                pass

            def lines(self):
                return 0

        stood = dict(
            restore=lambda: None, Ledger=Ledger, kernel_lines=lambda: [], create=mock.Mock(), start=Sampler,
            ready=lambda *a: True, require_no_decay=lambda n: None, gauge=gauge,
            read_both=lambda *a: (True, "read"), text_write=lambda *a: (True, "written"),
            running=lambda *a: not oom_kills, oom_killed=lambda *a: bool(oom_kills), inspect=lambda *a: "0",
            node_log=lambda *a: "", whole_log=lambda: "", report_kill=lambda *a, **k: None, sh=lambda *a, **k: "",
            check=lambda *a: data, say=said.append, say_unread=lambda *a: None, CHECKING=[])
        outside = mock.Mock(during=lambda *a: None)
        # Not patch.multiple: it takes "create" for an option of its own.
        with mock.patch.dict(share.__dict__, stood), mock.patch.object(share.time, "sleep"), \
                mock.patch.object(share, "WATCH", 0):
            got = share.one_start(1, None, 10, outside)
        return got, said, stood["create"]

    def test_measured_and_the_node_it_makes(self):
        got, said, create = self.start()
        self.assertEqual(got, ("measured", False, "no"))
        self.assertEqual(create.call_args.kwargs["extra"], [share.ALLOCATOR, "VELLEV_MERGE_BUILD_BYTES=1"])
        whens = [line.split(":")[0] for line in said if line.startswith("MERGES")]
        self.assertEqual(whens, ["MERGES start=1 text write", "MERGES start=1 read",
                                 "MERGES start=1 before the node is removed"])

    def test_killed_with_no_reading_after(self):
        got, _, _ = self.start(anon_mib=2030, oom_kills=1, gone_after=0)
        self.assertEqual(got[0], "over")

    def test_the_last_reading_missing(self):
        got, _, _ = self.start(gone_after=2)
        self.assertEqual(got[0], "not measured")

    def test_let_go_is_reported_apart(self):
        got, said, _ = self.start(figures=(0, 0, 1))
        self.assertEqual(got, ("measured", False, "unnamed"))
        self.assertTrue(any(line.startswith("LETGO") for line in said))

    def test_a_lost_row(self):
        got, said, _ = self.start(data="data wrong")
        self.assertEqual(got[:2], ("measured", True))
        self.assertTrue(any("LOST OR WRONG ROW" in line for line in said))


EVERY = rules.RESTART_STARTS


def drained(*values, start=100.0, step=0.1):
    return [(start + i * step, value) for i, value in enumerate(values)]


class Drain(unittest.TestCase):
    def test_a_time(self):
        samples = drained(0, 0, 9, 9, 0, 0)  # the stop is at 100.15
        kind, value = rules.drain_start(100.15, samples, 100.5, False)
        self.assertEqual(kind, "time")
        self.assertAlmostEqual(value, 0.25)

    def test_the_first_zero_that_stays(self):
        kind, value = rules.drain_start(100.05, drained(0, 9, 0, 9, 0, 0), 100.5, False)
        self.assertEqual(kind, "time")
        self.assertAlmostEqual(value, 0.35)

    def test_nothing_seen_held(self):
        kind, value = rules.drain_start(100.05, drained(0, 0, 0), 100.2, False)
        self.assertEqual((kind, round(value, 2)), ("time", 0.05))

    def test_no_result(self):
        for given in ((None, drained(0, 0), 100.1, False), (100.05, [], 100.1, False),
                      (99.0, drained(0, 0), 100.1, False), (100.05, drained(0, 0), 130.0, False),
                      (100.05, drained(0, 0, 0, step=0.6), 101.2, False), (100.05, drained(0, 9, 0), 100.2, True)):
            self.assertEqual(rules.drain_start(*given)[0], "no result", given)

    def test_over_whatever_else_is_missing(self):
        samples = [(100.0, 9), (103.0, 9), (106.0, 9)]
        self.assertEqual(rules.drain_start(100.5, samples, 130.0, True)[0], "over")

    def test_never(self):
        self.assertEqual(rules.drain_start(100.05, drained(0, 9, 9), 100.2, False)[0], "never")

    def test_the_verdict(self):
        def all_at(value):
            return {key: ("time", value) for key in EVERY}

        self.assertIn("5.0 s", rules.drain_verdict(all_at(2.0)))
        self.assertIn("6.0 s", rules.drain_verdict(all_at(3.0)))
        self.assertIn("10.0 s", rules.drain_verdict(all_at(5.0)))
        for bad in (("time", 5.1), ("over", 7.0), ("never", None)):
            self.assertIn("does not work", rules.drain_verdict({**all_at(1.0), (1, 1): bad}))
        missing = all_at(1.0)
        del missing[4, 3]
        self.assertEqual(rules.drain_verdict(missing), "no result")
        self.assertEqual(rules.drain_verdict({**all_at(1.0), (1, 1): ("no result", "x")}), "no result")
        self.assertIn("does not work",
                      rules.drain_verdict({**all_at(1.0), (1, 1): ("no result", "x"), (1, 2): ("over", 9.0)}))


class Together(unittest.TestCase):
    def test_the_verdict(self):
        good = {key: ("measured", False) for key in EVERY}
        self.assertEqual(rules.together_verdict(good), "pass")
        self.assertIn("option 4", rules.together_verdict({**good, (1, 1): ("over", False)}))
        self.assertEqual(rules.together_verdict({**good, (1, 1): ("not measured", False)}), "no result")
        self.assertEqual(rules.together_verdict({(1, 1): ("measured", False)}), "no result")
        self.assertIn("lost or wrong", rules.together_verdict({**good, (1, 1): ("measured", True)}))


class Speed(unittest.TestCase):
    def test_one_runner(self):
        self.assertEqual(rules.speed_runner([1.0] * 10 + [3.0] * 2), "passes")
        self.assertEqual(rules.speed_runner([1.0] * 9 + [3.0] * 3), "no result")
        self.assertEqual(rules.speed_runner([1.0] * 2 + [1.2] * 10), "too slow")
        self.assertEqual(rules.speed_runner([1.0] * 11), "not measured")
        self.assertEqual(rules.speed_runner([]), "not measured")

    def test_both_runners_must_pass(self):
        self.assertTrue(rules.speed_verdict({1: [1.0] * 12, 2: [1.1] * 12}).startswith("choice II"))
        for second in ([1.3] * 12, []):
            self.assertTrue(rules.speed_verdict({1: [1.0] * 12, 2: second}).startswith("choice I stays"))

    def test_the_order_is_swapped_and_the_ratio_is_decay_over_normal(self):
        ran = []

        def run(kind, name, bodies):
            ran.append(kind)
            return {"normal": 10.0, "decay0": 11.0}[kind], 0

        with mock.patch.object(speed, "say"):
            ratios = speed.pairs([], run)
        self.assertEqual(ran[:4], ["normal", "decay0", "decay0", "normal"])
        self.assertEqual([round(r, 2) for r in ratios], [1.1] * 12)

    def test_the_allocator_must_be_shown(self):
        line = "<jemalloc>: -- Set conf value: {}\n"
        read = line.format("confirm_conf:true")
        zero = read + line.format("dirty_decay_ms:0") + line.format("muzzy_decay_ms:0")
        self.assertIsNone(speed.wrong_allocator("normal", read))
        self.assertIsNone(speed.wrong_allocator("decay0", zero))
        for kind, log in (("normal", zero), ("decay0", read), ("normal", ""), ("decay0", None)):
            self.assertIsNotNone(speed.wrong_allocator(kind, log), (kind, log))


    def test_imports_as_its_job_runs_it(self):
        here = os.path.dirname(os.path.abspath(__file__))
        code = "import sys; sys.path.insert(0, sys.argv[1]); sys.argv = ['speed.py', '1']; import speed"
        got = subprocess.run([sys.executable, "-B", "-c", code, here], capture_output=True, text=True,
                             env={**os.environ, "TEST": "speed"})
        self.assertEqual(got.returncode, 0, got.stderr)

    def test_a_real_body(self):
        changes = json.loads(speed.body(1))["changes"]
        self.assertEqual(len(changes), speed.SIZES[1])
        self.assertEqual(changes[0]["id"], share.row_id(speed.TENANT, speed.SIZES[0]))

    def test_a_round_is_40000_rows_and_leaves_no_tail(self):
        ids = []
        for i in range(len(speed.SIZES)):
            changes = json.loads(speed.body(i))["changes"]
            ids += [change["id"] for change in changes]
        self.assertGreaterEqual(len(changes), speed.FLUSH_ROWS)  # the last write
        self.assertEqual((len(ids), len(set(ids))), (40_000, 40_000))

    def test_a_slow_warm_up_stops_the_job(self):
        for seconds, stops in ((120, False), (121, True)):
            with mock.patch.object(speed.time, "time", side_effect=[0, seconds]), \
                    mock.patch.object(speed, "say") as say, mock.patch.object(share, "void") as void:
                speed.warm_up([], lambda *a: None)
            self.assertEqual(void.called, stops, seconds)
            self.assertIn(f"seconds={seconds}.0", say.call_args.args[0])


class Logs(unittest.TestCase):
    def test_both_log_formats(self):
        said = 'JUDGE {"test": "speed", "job": 1, "pair": 1, "ratio": 1.0}'
        for before in ("", "\ufeff2026-01-01T00:00:00.0Z ", "speed, job 1\tTest\t2026-01-01T00:00:00.0Z ",
                       "speed, job 1\tTest\t\ufeff2026-01-01T00:00:00.0Z "):
            self.assertIsNotNone(rules.JUDGE.match(before + said), before)
        lines = ["speed, job %d\tTest\t2026-01-01T00:00:00.0Z " % job + said.replace('"job": 1', '"job": %d' % job)
                 for job in (1, 2) for _ in range(12)]
        self.assertTrue(rules.judged(lines)["C write speed"].startswith("choice II"))

    def test_the_lines_are_read(self):
        lines = ['2026-01-01T00:00:00.0Z JUDGE {"test": "drain", "job": %d, "start": %d, "kind": "time", "value": 1}'
                 % key for key in EVERY]
        got = rules.judged(lines)
        self.assertIn("5.0 s", got["A drain"])
        self.assertEqual(got["B together"], "no result")
        self.assertTrue(got["C write speed"].startswith("choice I stays"))


class Tests(unittest.TestCase):
    """`one_start` as each restart test runs it."""

    def test_together_sends_both_and_reads_only_b(self):
        read = mock.Mock(return_value=(True, "read"))
        with mock.patch.object(share, "read_both", read), mock.patch.object(share, "say"):
            ok, said = share.together({"b": 1}, "ledger", lambda: (True, "written"), [])
        self.assertTrue(ok)
        self.assertEqual(read.call_args.args[2], ("b",))

    def test_together_over_counts_even_with_a_merge_shown(self):
        with mock.patch.object(share, "TEST", "together"):
            got, said, create = OneStart.start(self, anon_mib=1800, figures=(1, 1, 0))
        self.assertEqual(got[0], "over")
        self.assertEqual(create.call_args.kwargs["extra"], [share.ALLOCATOR, share.NO_MERGES])
        self.assertTrue(any(line.startswith("JUDGE") and '"over"' in line for line in said))

    def test_together_needs_200_on_the_first_try_of_both(self):
        for write, read, measured in (("200@0.1s", "b: 200@0.1s", True),
                                      ("503@0.1s, 200@1.2s", "b: 200@0.1s", False),
                                      ("200@0.1s", "b: 503@0.1s, 200@1.2s", False)):
            first = []
            with mock.patch.object(share, "read_both", lambda *a: (True, read)), mock.patch.object(share, "say"):
                share.together({}, None, lambda: (True, write), first)
            self.assertEqual(first, [measured], (write, read))

    def test_together_scores_by_the_first_try(self):
        for first, anon, score in ((True, 1000, "measured"), (False, 1000, "not measured"), (False, 1800, "over")):
            def stood(ids, ledger, write, told):
                told.append(first)
                return True, "both"

            with mock.patch.object(share, "TEST", "together"), mock.patch.object(share, "together", stood):
                got, _, _ = OneStart.start(self, anon_mib=anon)
            self.assertEqual(got[0], score, (first, anon))

    def test_drain_runs_with_merges_and_prints_its_line(self):
        with mock.patch.object(share, "TEST", "drain"):
            got, said, create = OneStart.start(self)
        self.assertEqual(create.call_args.kwargs["extra"], [share.ALLOCATOR])
        self.assertTrue(any(line.startswith("JUDGE") and "no stop logged" in line for line in said))

    def test_the_first_stop_is_timed(self):
        log = 'x\n{"timestamp":"1970-01-01T00:01:40.500000Z","fields":{"message":"at the memory line: a merge is stopped"}}'
        self.assertEqual(share.first_stop(log), 100.5)
        self.assertIsNone(share.first_stop(""))


if __name__ == "__main__":
    unittest.main(argv=ARGS)
