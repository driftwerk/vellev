"""The row check across batches of different sizes: it passes what is right and
catches a dropped row and an altered one."""
import base64, os, struct, sys, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import rows


def expected(n):
    return f"words {n}", base64.b64encode(struct.pack("<3f", 1.0, n + 1.0, 0.5)).decode()


def row_id(n):
    return f"00000001-0000-4000-8000-{n:012x}"


def row(n):
    words, vector = expected(n)
    return {"id": row_id(n), "properties": {"body": words}, "vector_base64": vector}


# One row, one row, a large batch, one row; then a refused one and an unanswered one.
ACKED = [[0, 1], [1, 1], [2, 300], [302, 1]]
REFUSED = [[303, 1]]
UNKNOWN = [[304, 300]]


def checked(held):
    return rows.check("t1", ACKED, REFUSED, UNKNOWN, held, expected, row_id)


class Mixed(unittest.TestCase):
    def test_every_acknowledged_row_across_mixed_sizes_passes(self):
        line, bad = checked([row(n) for n in range(303)])
        self.assertEqual(bad, 0, line)
        self.assertIn("acked 303 held 303 missing 0 wrong 0", line)

    def test_an_unanswered_batch_may_be_held(self):
        line, bad = checked([row(n) for n in range(303)] + [row(n) for n in range(304, 604)])
        self.assertEqual(bad, 0, line)
        self.assertIn("unanswered 300 of which held 300", line)

    def test_a_dropped_row_is_caught_in_a_large_and_in_a_small_batch(self):
        for gone in (0, 150, 302):
            line, bad = checked([row(n) for n in range(303) if n != gone])
            self.assertEqual(bad, 1, line)
            self.assertIn("missing 1 wrong 0", line)

    def test_an_altered_row_is_caught(self):
        for altered in (1, 150, 301):
            for change in ({"properties": {"body": "other"}}, {"vector_base64": expected(altered + 7)[1]}):
                held = [dict(row(n), **(change if n == altered else {})) for n in range(303)]
                line, bad = checked(held)
                self.assertEqual(bad, 1, line)
                self.assertIn("missing 0 wrong 1", line)

    def test_a_row_refused_or_never_sent_or_held_twice_is_caught(self):
        for extra, said in ((303, "refused_yet_held 1"), (604, "never_sent_yet_held 1"),
                            (5, "never_sent_yet_held 1")):
            line, bad = checked([row(n) for n in range(303)] + [row(extra)])
            self.assertEqual(bad, 1, line)
            self.assertIn(said, line)


if __name__ == "__main__":
    unittest.main()
