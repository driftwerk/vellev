"""How share.py scores a start. No node, no docker: python3 -B test_share.py"""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
ARGS, sys.argv = sys.argv, ["share.py", "W", "1"]  # share.py reads its cell and job as it is imported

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


if __name__ == "__main__":
    unittest.main(argv=ARGS)
