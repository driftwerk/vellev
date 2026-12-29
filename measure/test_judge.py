"""Every rule of DESIGN-2.md can change a verdict: each limit just under and just
over, the floor, a reading that cannot be taken, and main over the same limit."""
import contextlib, copy, io, json, os, sys, tempfile, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import judge

MIB = judge.MIB
BEGAN = 1_800_000_000
ON = BEGAN + 70.0  # the throttle starts
TENANTS = judge.TENANTS
BASE = 500 * MIB  # live allocations before the throttle
STATE = "oomkilled=false running=true"


def run_record(build="change", arm="throttle10", **changed):
    seconds = {"throttle10": "10", "throttle30": "30"}[arm]
    return dict({"build": build, "arm": arm, "throttle": seconds, "rows": "ok", "after_load": STATE,
                 "after_check": STATE, "end_final": "exit=0 " + STATE}, **changed)


def made(arm="throttle10", held=180 * MIB, retry=0, answered=12.0, status=200, before=60, rows_later=None,
         refused_at=0.5, counters=0, anon_start=900 * MIB, acked_before=2.0, sent_at=0.05, peak=1200 * MIB):
    """(load, proxy, logs, data) of a good run, but for what is said. `held` is
    the live allocations the batches add, `retry` what is added after the held
    span's first second, `answered` when, after the throttle's start, the large
    batches are first answered."""
    seconds = {"throttle10": 10, "throttle30": 30}[arm]
    off = ON + seconds
    start = ON + refused_at
    end = min(ON + answered, off) - judge.LEFT_OUT
    fine = [{"at": ON - 0.1 * k - 0.005, "took": 0.004, "allocated": BASE, "unflushed_rows": 5000}
            for k in range(before, 0, -1)]
    at = start + 0.001
    while at + 0.004 <= end:
        extra = retry if at >= start + 1 else 0
        fine.append({"at": at, "took": 0.004, "allocated": BASE + held + extra,
                     "unflushed_rows": 5000 if rows_later is None else rows_later})
        at += 0.1
    cgroup = [{"t": round(k * 0.2, 2), "cg_anon": anon_start} for k in range(750)]
    large = {name: {"sent": ON + sent_at, "answers": [[ON + answered, status]]} for name in TENANTS}
    if status != 200:
        for name in TENANTS:
            large[name]["answers"].append([ON + answered + 2, 200])
    data = {"fine": fine, "cgroup": cgroup, "large": large,
            "acked_before": {name: ON - acked_before for name in TENANTS},
            "samples": [{"t": float(t), "writes_held_for_memory_total": counters if t >= 100 else 0,
                         "writes_held_at_memory_line_total": 0} for t in range(150)]}
    load = {"cgroup_samples": 750, "cgroup_first": 0.3, "cgroup_last": 149.8, "cgroup_gap": 0.4,
            "peak_anon": peak, "began": BEGAN, "took": 150, "last_acked": {n: BEGAN + 149.0 for n in TENANTS},
            "rows": 24000, "readings": 200, "reading_took": 0.004}
    proxy = {"refused_log": 500, "refused_other": 0, "windows": [[ON, off]], "landed_after_refusals": [9],
             "tenants_refused": {name: start for name in TENANTS}}
    return load, proxy, {"put_again": 3}, data


def judged(run=None, edit=None, **how):
    run = run or run_record()
    load, proxy, logs, data = made(arm=run["arm"], **how)
    if edit:
        edit(load, proxy, logs, data)
    failed, nothing = judge.judge_run(run, load, proxy, logs, data)
    return [limit for limit, _ in failed], nothing


def reading(build="change", edit=None, **how):
    load, proxy, logs, data = made(**how)
    if edit:
        edit(load, proxy, logs, data)
    return judge.readings(data, proxy, load, build)


class Rules(unittest.TestCase):
    def test_the_lines(self):
        self.assertEqual(judge.WRITE_LINE, 1_610_612_736)
        self.assertEqual(judge.NEAR_AT_START, 1336 * MIB)

    def test_a_good_run_passes(self):
        for arm in ("throttle10", "throttle30"):
            for build in ("main", "change"):
                how = {"answered": 16.0} if arm == "throttle30" else {}
                self.assertEqual(judged(run_record(build, arm), **how), ([], []), (arm, build))

    def test_limit_1_a_kill_a_restart_or_a_node_gone(self):
        for changed in [{"after_load": "oomkilled=true running=false"},
                        {"restart_2g": "oomkilled=false running=true"},
                        {"after_check": "oomkilled=false running=false"},
                        {"end_final": "exit=101 oomkilled=false running=false"},
                        {"end_before_2g": "exit=1 oomkilled=false running=false"}]:
            self.assertIn(1, judged(run_record(**changed))[0], changed)

    def test_limit_2_a_row_missing_or_wrong(self):
        self.assertEqual(judged(run_record(rows="bad"))[0], [2])

    def test_limit_3_the_write_line(self):
        self.assertEqual(judged(peak=judge.WRITE_LINE - 1)[0], [])
        self.assertEqual(judged(peak=judge.WRITE_LINE)[0], [3])

    def test_limit_4_a_write_held(self):
        self.assertEqual(judged(counters=0)[0], [])
        self.assertEqual(judged(counters=1)[0], [4])

    def test_limit_5_all_64_large_batches_and_tenants_at_the_end(self):
        def unanswered(load, proxy, logs, data):
            data["large"]["t7"]["answers"] = [[ON + 12, 503]]

        def late(load, proxy, logs, data):
            data["large"]["t7"]["answers"] = [[BEGAN + 150.1, 200]]

        def stopped(load, proxy, logs, data):
            load["last_acked"]["t7"] = BEGAN + 119.9

        def in_time(load, proxy, logs, data):
            load["last_acked"]["t7"] = BEGAN + 120.0

        for edit in (unanswered, late, stopped):
            self.assertEqual(judged(edit=edit)[0], [5], edit.__name__)
            self.assertEqual(judged(run_record("main"), edit=edit)[0], [], edit.__name__)
        self.assertEqual(judged(edit=in_time)[0], [])

    def test_limit_6_the_rise_after_the_first_second(self):
        # 150 MiB held, so that the rise does not take limit 7 over too.
        self.assertEqual(judged(held=150 * MIB, retry=40 * MIB)[0], [])
        self.assertEqual(judged(held=150 * MIB, retry=40 * MIB + 1)[0], [6])
        self.assertEqual(judged(run_record("main"), held=100 * MIB, retry=80 * MIB)[0], [])

    def test_limit_7_205_and_the_floor(self):
        self.assertEqual(judged(held=205 * MIB), ([], []))
        self.assertEqual(judged(held=205 * MIB + 1), ([7], []))
        self.assertEqual(judged(held=125 * MIB), ([], []))
        failed, nothing = judged(held=125 * MIB - 1)
        self.assertEqual((failed, len(nothing)), ([], 1))
        self.assertIn("under the floor", nothing[0])
        self.assertEqual(judged(run_record("main"), held=10 * MIB), ([], []))

    def test_runs_that_prove_nothing(self):
        def tenant_not_refused(load, proxy, logs, data):
            del proxy["tenants_refused"]["t9"]

        def refused_other(load, proxy, logs, data):
            proxy["refused_other"] = 1

        def short_throttle(load, proxy, logs, data):
            proxy["windows"][0][1] = ON + 9

        def two_throttles(load, proxy, logs, data):
            proxy["windows"].append([ON + 40, ON + 50])

        def no_throttle(load, proxy, logs, data):
            proxy["windows"] = []

        def load_ended(load, proxy, logs, data):
            load["took"] = 75

        def one_not_lately(load, proxy, logs, data):
            data["acked_before"]["t3"] = ON - 10.1

        def no_counts(load, proxy, logs, data):
            data["samples"] = []

        def held_by_then(load, proxy, logs, data):
            data["samples"][5]["writes_held_at_memory_line_total"] = 1

        def no_samples(load, proxy, logs, data):
            load["cgroup_samples"] = 99

        def a_gap(load, proxy, logs, data):
            load["cgroup_gap"] = 2.1

        def late_start(load, proxy, logs, data):
            load["cgroup_first"] = 2.1

        def no_peak(load, proxy, logs, data):
            load["peak_anon"] = 0

        for edit in (tenant_not_refused, refused_other, short_throttle, two_throttles, no_throttle, load_ended,
                     one_not_lately, no_counts, held_by_then, no_samples, a_gap, late_start, no_peak):
            for build in ("main", "change"):
                self.assertTrue(judged(run_record(build), edit=edit)[1], (edit.__name__, build))
        for key in ("after_check", "end_final"):
            run = run_record()
            del run[key]
            self.assertTrue(judged(run)[1], key)
        self.assertTrue(judged(run_record(rows="unchecked"))[1])

    def test_anon_when_the_throttle_starts(self):
        self.assertEqual(judged(anon_start=1336 * MIB - 1), ([], []))
        self.assertTrue(judged(anon_start=1336 * MIB)[1])

    def test_ten_seconds_before_the_throttle(self):
        self.assertEqual(judged(acked_before=10.0), ([], []))
        self.assertTrue(judged(acked_before=10.1)[1])

    def test_all_64_unanswered_at_once_for_5_s(self):
        def said(nothing):
            return [why for why in nothing if "unanswered at once" in why]

        self.assertEqual(said(judged(sent_at=1.0, answered=6.0)[1]), [])
        self.assertTrue(said(judged(sent_at=1.1, answered=6.0)[1]))
        self.assertEqual(said(judged(run_record("main"), sent_at=1.1, answered=6.0)[1]), [])

    def test_a_batch_answered_503_and_sent_again_is_not_unanswered_again(self):
        def answered_503_early(load, proxy, logs, data):
            # Sent again at once, and not answered for good until long after.
            data["large"]["t7"]["answers"] = [[ON + 3, 503], [ON + 12, 200]]

        nothing = judged(edit=answered_503_early)[1]
        self.assertTrue(any("unanswered at once" in why for why in nothing), nothing)
        self.assertEqual(judged()[1], [])

    def test_throttle10_needs_a_put_that_landed_on_a_later_try(self):
        def never(load, proxy, logs, data):
            proxy["landed_after_refusals"] = [3]

        def unlogged(load, proxy, logs, data):
            logs["put_again"] = 0

        for edit in (never, unlogged):
            self.assertTrue(judged(edit=edit)[1], edit.__name__)
            self.assertEqual(judged(run_record("change", "throttle30"), answered=16.0, edit=edit)[1], [])

    def test_a_run_that_never_started_is_no_run_and_a_kill_at_start_is_a_kill(self):
        run = {"build": "change", "arm": "throttle10", "rows": "unchecked",
               "end_start": "exit=137 oomkilled=true running=false"}
        failed, nothing = judge.judge_run(run, {}, {}, {}, {})
        self.assertEqual([limit for limit, _ in failed], [1])
        self.assertTrue(nothing)


class Readings(unittest.TestCase):
    def test_the_reading_is_held_less_before(self):
        taken = reading(held=180 * MIB, retry=3 * MIB)
        self.assertEqual(taken["reading"], 183 * MIB)
        self.assertEqual(taken["retry"], 3 * MIB)
        self.assertEqual(taken["anon"], 0)

    def test_the_span_ends_at_the_first_answer_of_any_status_or_the_throttles_end(self):
        def one_503(load, proxy, logs, data):
            data["large"]["t5"]["answers"].insert(0, [ON + 4, 503])

        load, proxy, logs, data = made()
        self.assertAlmostEqual(judge.held_span(data, proxy)[0][2], ON + 10 - 0.2, places=3)
        one_503(load, proxy, logs, data)
        self.assertAlmostEqual(judge.held_span(data, proxy)[0][2], ON + 3.8, places=3)

    def test_the_last_fifth_of_a_second_is_left_out(self):
        def spike(load, proxy, logs, data):
            data["fine"].append({"at": ON + 9.85, "took": 0.004, "allocated": BASE + 900 * MIB,
                                 "unflushed_rows": 9999})

        self.assertEqual(reading(edit=spike)["retry"], 0)

    def test_ten_readings_before(self):
        self.assertIsNotNone(reading(before=10)["reading"])
        self.assertIn("9 readings before", reading(before=9)["why"])
        self.assertTrue(judged(before=9)[1])

    def held_cut_to(self, count):
        def cut(load, proxy, logs, data):
            held = [s for s in data["fine"] if s["at"] > ON]
            data["fine"] = [s for s in data["fine"] if s["at"] < ON] + held[:count]

        return cut

    def test_ten_readings_while_held_for_the_change_and_three_for_main(self):
        self.assertIsNotNone(reading(edit=self.held_cut_to(10))["reading"])
        self.assertIn("9 readings while held", reading(edit=self.held_cut_to(9))["why"])
        self.assertIsNotNone(reading("main", edit=self.held_cut_to(3))["reading"])
        self.assertIn("2 readings while held", reading("main", edit=self.held_cut_to(2))["why"])

    def test_four_readings_in_the_first_second_and_fifteen_after(self):
        def shaped(first, later):
            def cut(load, proxy, logs, data):
                held = [s for s in data["fine"] if s["at"] > ON]
                early = [s for s in held if s["at"] < ON + 1.5]
                rest = [s for s in held if s["at"] >= ON + 1.5]
                data["fine"] = [s for s in data["fine"] if s["at"] < ON] + early[:first] + rest[:later]
            return cut

        self.assertIsNotNone(reading(edit=shaped(4, 15))["retry"])
        self.assertIsNone(reading(edit=shaped(3, 15))["retry"])
        self.assertIsNone(reading(edit=shaped(4, 14))["retry"])
        failed, nothing = judged(edit=shaped(4, 14))
        self.assertTrue(any("limit 6 could not be taken" in why for why in nothing), nothing)

    def test_rows_that_move_mean_no_reading(self):
        taken = reading(rows_later=5300)
        self.assertEqual((taken["reading"], taken["retry"]), (None, None))
        self.assertIn("unflushed_rows moved", taken["why"])
        self.assertEqual(len(judged(rows_later=5300)[1]), 2)

    def test_a_reading_without_unflushed_rows_is_no_sample(self):
        def without(keep_before, keep_held, gone):
            """unflushed_rows missing from all but so many readings each side."""
            def cut(load, proxy, logs, data):
                before = [s for s in data["fine"] if s["at"] < ON]
                held = [s for s in data["fine"] if s["at"] > ON]
                # Those before are kept from the latest, inside the 3 s.
                for s in before[:len(before) - keep_before] + held[keep_held:]:
                    # A figure that would move the reading, were it counted.
                    s["allocated"] = 0
                    gone(s)
            return cut

        for gone in (lambda s: s.update(unflushed_rows=None), lambda s: s.pop("unflushed_rows")):
            # Not zero and not a change: the others give the same reading.
            self.assertEqual(reading(edit=without(10, 40, gone))["reading"], 180 * MIB)
            # Not "unchanged" either: it does not make up the numbers.
            self.assertIn("9 readings before", reading(edit=without(9, 40, gone))["why"])
            self.assertIn("9 readings while held", reading(edit=without(10, 9, gone))["why"])
            self.assertIn("0 readings before", reading(edit=without(0, 0, gone))["why"])

    def test_a_figure_not_reported_or_a_span_too_short_means_no_reading(self):
        def silent(load, proxy, logs, data):
            for s in data["fine"]:
                s["allocated"] = None

        self.assertIsNone(reading(edit=silent)["reading"])
        self.assertIsNone(reading(answered=0.6)["reading"])


class Table(unittest.TestCase):
    def table(self, change={}, main={}, run={}, arm="throttle10", runs=3, edit=None, edit_main=None):
        """(verdict, printed) of an arm whose runs are as `made` says."""
        with tempfile.TemporaryDirectory() as out:
            for build, how in (("main", main), ("change", change)):
                for rep in range(1, runs + 1):
                    name = f"{out}/{arm}-{build}-{rep}"
                    load, proxy, logs, data = made(arm=arm, **how)
                    spoil = edit if build == "change" else edit_main
                    if spoil and rep == 1:
                        spoil(load, proxy, logs, data)
                    kept = run_record(build, arm, **(run if build == "change" else {}))
                    for suffix, content in (("run.json", kept), ("sum.json", load), ("proxy.json", proxy),
                                            ("json", data)):
                        with open(f"{name}.{suffix}", "w") as f:
                            json.dump(content, f)
                    with open(f"{name}.node.log", "w") as f:
                        f.write(judge.LOG_LINES["put_again"] + "\n")
            said = io.StringIO()
            with contextlib.redirect_stdout(said):
                verdict = judge.table(out, arm, 3)
            return verdict, said.getvalue()

    def test_a_good_arm_passes_and_quotes_what_it_must(self):
        verdict, said = self.table()
        self.assertEqual(verdict, 0, said)
        for text in ("peak anon", "at the throttle's start", "rise while throttled", "limit 7 reading 180.0 MiB",
                     "the same of anon", "limit 6 difference 0.0 MiB", "200 readings, median 4 ms",
                     "acked rows 24000", "tenants acked after the throttle 64"):
            self.assertIn(text, said)

    def test_limit_7_between_205_and_246_is_not_a_pass_and_not_a_fail(self):
        for held in (205 * MIB + 1, 246 * MIB - 1):
            verdict, said = self.table(change={"held": held})
            self.assertEqual(verdict, 2, said)
            self.assertIn("may be buffers", said)
        self.assertEqual(self.table(change={"held": 246 * MIB})[0], 1)

    def test_main_over_the_same_limit_is_not_blamed_and_not_a_pass(self):
        for over in ({"held": 246 * MIB}, {"peak": judge.WRITE_LINE}, {"counters": 1}):
            self.assertEqual(self.table(change=over)[0], 1, over)
            verdict, said = self.table(change=over, main=over)
            self.assertEqual(verdict, 2, said)
            self.assertIn("main was over limit", said)

    def test_main_over_205_excuses_a_change_at_246(self):
        verdict, said = self.table(change={"held": 246 * MIB}, main={"held": 205 * MIB + 1})
        self.assertEqual(verdict, 2, said)
        self.assertEqual(self.table(change={"held": 246 * MIB}, main={"held": 205 * MIB})[0], 1)

    def test_main_over_another_limit_excuses_nothing(self):
        self.assertEqual(self.table(change={"peak": judge.WRITE_LINE}, main={"counters": 1})[0], 1)

    def test_main_over_a_limit_alone_does_not_stop_a_pass(self):
        for over in ({"held": 300 * MIB}, {"peak": judge.WRITE_LINE}, {"counters": 1}):
            self.assertEqual(self.table(main=over)[0], 0, over)

    def test_limits_1_2_5_and_6_fail_whatever_main_did(self):
        self.assertEqual(self.table(run={"rows": "bad"}, main={"peak": judge.WRITE_LINE})[0], 1)
        self.assertEqual(self.table(change={"retry": 41 * MIB}, main={"retry": 41 * MIB})[0], 1)

    def test_mains_reading_not_taken_leaves_the_limit_on_the_change(self):
        held = {"answered": 0.8, "status": 503}
        verdict, said = self.table(main=held)
        self.assertEqual(verdict, 0, said)
        self.assertIn("limit 7 reading not taken", said)
        self.assertEqual(self.table(main=held, change={"held": 246 * MIB})[0], 1)

    def test_a_fail_stands_though_a_run_proves_nothing(self):
        def nothing_shown(load, proxy, logs, data):
            proxy["refused_other"] = 1

        self.assertEqual(self.table(run={"rows": "bad"}, edit=nothing_shown)[0], 1)
        self.assertEqual(self.table(edit=nothing_shown)[0], 2)

    def test_fewer_than_three_runs_of_either_build(self):
        verdict, said = self.table(runs=2)
        self.assertEqual(verdict, 2, said)
        self.assertIn("runs missing", said)

    def test_mains_peak_is_not_compared_unless_all_64_of_mains_came_back(self):
        def one_stayed_closed(load, proxy, logs, data):
            load["last_acked"]["t7"] = ON + 5

        self.assertNotIn("not set against", self.table()[1])
        verdict, said = self.table(edit_main=one_stayed_closed)
        self.assertEqual(verdict, 0, said)
        self.assertIn("not set against", said)


if __name__ == "__main__":
    unittest.main()
