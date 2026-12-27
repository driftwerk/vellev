"""The rules the scaled fixture is held to (DW-638): copy 0 is the source,
the rest are noised copies with their own ids, buckets and owners, and the
same seed gives the same bytes. On a tiny fixture. Run from the repository
root:

    python3 -m unittest discover -s scripts/bench-fixture -p 'test_*.py'
"""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import numpy as np

import scale
import truth

D = truth.DIMENSIONS
ROWS = 30


def source(root, dimensions=D):
    """A 30 row fixture in two shards of 20 and 10, owners 0..7, one deleted."""
    rng = np.random.default_rng(3)
    v = rng.standard_normal((ROWS, dimensions))
    v = (v / np.linalg.norm(v, axis=1, keepdims=True)).astype("<f4")
    (root / "text").mkdir(parents=True)
    (root / "vectors" / "passages").mkdir(parents=True)
    (root / "vectors" / "queries").mkdir(parents=True)
    with open(root / "text" / "passages.jsonl", "w") as f:
        for n in range(ROWS):
            f.write(json.dumps({"id": n, "text": f"t{n}", "title": f"a{n // 5}", "url": f"u{n // 5}",
                                "bucket": n % 100, "owner": n % 8, "deleted": n == 7}) + "\n")
    v[:20].tofile(root / "vectors" / "passages" / "00000.f32")
    v[20:].tofile(root / "vectors" / "passages" / "00001.f32")
    (root / "text" / "queries.jsonl").write_text('{"id": 0, "text": "q"}\n')
    (root / "text" / "warmup.jsonl").write_text('{"id": 1, "text": "w"}\n')
    v[:1].tofile(root / "vectors" / "queries" / "00000.f32")
    (root / "vectors" / "warmup").mkdir()
    v[1:2].tofile(root / "vectors" / "warmup" / "00000.f32")
    return v


def vectors(root):
    shards = sorted((root / "vectors" / "passages").glob("*.f32"))
    return np.concatenate([np.fromfile(s, dtype="<f4").reshape(-1, D) for s in shards])


def passages(root):
    with open(root / "text" / "passages.jsonl") as f:
        return [json.loads(line) for line in f]


def digests(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file() and not p.is_symlink()}


class ScaleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.src = Path(self.tmp.name) / "src"
        self.dst = Path(self.tmp.name) / "dst"
        self.v = source(self.src)

    def tearDown(self):
        self.tmp.cleanup()

    def test_copy_zero_is_the_source_exactly(self):
        scale.main(self.src, self.dst, copies=3, noise=0.3, seed=5)
        self.assertEqual(passages(self.dst)[:ROWS], passages(self.src))
        self.assertTrue(np.array_equal(vectors(self.dst)[:ROWS], self.v))

    def test_ids_are_unique_and_in_order_and_rows_are_copies_times_source(self):
        scale.main(self.src, self.dst, copies=3, noise=0.3, seed=5)
        rows = passages(self.dst)
        self.assertEqual([r["id"] for r in rows], list(range(3 * ROWS)))
        self.assertEqual(len(vectors(self.dst)), 3 * ROWS)

    def test_a_copy_has_its_own_owner_and_bucket_and_keeps_text_and_deleted(self):
        scale.main(self.src, self.dst, copies=3, noise=0.3, seed=5)
        rows = passages(self.dst)
        for k in (1, 2):
            for n in range(ROWS):
                r, s = rows[k * ROWS + n], rows[n]
                self.assertEqual(r["bucket"], r["id"] % 100)
                self.assertEqual(r["owner"], (s["owner"] + k) % 8)
                self.assertEqual((r["text"], r["title"], r["url"], r["deleted"]),
                                 (s["text"], s["title"], s["url"], s["deleted"]))

    def test_noised_copies_are_unit_vectors_near_the_source_and_not_equal(self):
        scale.main(self.src, self.dst, copies=3, noise=0.3, seed=5)
        got = vectors(self.dst)
        for k in (1, 2):
            copy = got[k * ROWS : (k + 1) * ROWS]
            self.assertTrue(np.allclose(np.linalg.norm(copy, axis=1), 1.0, atol=1e-5))
            cos = (copy * self.v).sum(axis=1)
            # noise of norm 0.3 on a unit vector: cosine about 0.96
            self.assertTrue((cos > 0.90).all() and (cos < 0.999).all(), cos)
        self.assertFalse(np.array_equal(got[ROWS : 2 * ROWS], got[2 * ROWS :]))

    def test_the_same_seed_gives_the_same_bytes_and_another_seed_does_not(self):
        other = Path(self.tmp.name) / "dst2"
        third = Path(self.tmp.name) / "dst3"
        scale.main(self.src, self.dst, copies=3, noise=0.3, seed=5)
        scale.main(self.src, other, copies=3, noise=0.3, seed=5)
        scale.main(self.src, third, copies=3, noise=0.3, seed=6)
        self.assertEqual(digests(self.dst), digests(other))
        self.assertNotEqual(digests(self.dst), digests(third))

    def test_scale_json_holds_the_sha256_of_every_file_it_wrote(self):
        scale.main(self.src, self.dst, copies=2, noise=0.3, seed=5)
        said = json.loads((self.dst / "scale.json").read_text())
        self.assertEqual(said["rows"], 2 * ROWS)
        self.assertEqual(said["copies"], 2)
        wrote = digests(self.dst)
        wrote.pop("scale.json")
        self.assertEqual(said["sha256"], wrote)

    def test_one_copy_is_the_source_and_queries_are_linked(self):
        scale.main(self.src, self.dst, copies=1, noise=0.3, seed=5)
        self.assertEqual(passages(self.dst), passages(self.src))
        self.assertEqual((self.dst / "text" / "queries.jsonl").read_text(),
                         (self.src / "text" / "queries.jsonl").read_text())
        self.assertTrue((self.dst / "vectors" / "queries" / "00000.f32").exists())

    def test_a_source_row_count_takes_the_first_rows_only_cutting_a_shard(self):
        # 25 of 30: shard 0 whole (20), shard 1 cut to 5.
        scale.main(self.src, self.dst, copies=2, noise=0.3, seed=5, rows=25)
        got = passages(self.dst)
        self.assertEqual([r["id"] for r in got], list(range(50)))
        self.assertEqual(passages(self.dst)[:25], passages(self.src)[:25])
        self.assertEqual(len(vectors(self.dst)), 50)
        self.assertTrue(np.array_equal(vectors(self.dst)[:25], self.v[:25]))
        # Copy 1's row 0 is near the source's row 0, not row 25.
        self.assertGreater(float(vectors(self.dst)[25] @ self.v[0]), 0.9)
        said = json.loads((self.dst / "scale.json").read_text())
        self.assertEqual((said["source_rows"], said["rows"]), (25, 50))

    def test_more_rows_than_the_source_has_is_refused(self):
        with self.assertRaises(ValueError):
            scale.main(self.src, self.dst, copies=2, noise=0.3, seed=5, rows=31)

    def test_a_destination_that_already_holds_a_fixture_is_refused(self):
        scale.main(self.src, self.dst, copies=3, noise=0.3, seed=5)
        with self.assertRaises(ValueError):
            scale.main(self.src, self.dst, copies=2, noise=0.3, seed=5)
        # What was there is untouched.
        self.assertEqual(len(vectors(self.dst)), 3 * ROWS)

    def test_a_source_text_shorter_than_its_vectors_is_refused(self):
        lines = (self.src / "text" / "passages.jsonl").read_text().splitlines(keepends=True)
        (self.src / "text" / "passages.jsonl").write_text("".join(lines[:20]))
        with self.assertRaises(ValueError):
            scale.main(self.src, self.dst, copies=2, noise=0.3, seed=5)

    def refused(self, saying):
        with self.assertRaisesRegex(ValueError, saying):
            scale.main(self.src, self.dst, copies=2, noise=0.3, seed=5, rows=10)
        self.assertFalse(self.dst.exists())

    def test_a_shard_with_a_partial_row_is_refused_before_anything_is_written(self):
        with open(self.src / "vectors" / "passages" / "00001.f32", "ab") as f:
            f.write(bytes(4))
        self.refused("no whole number of rows")

    def test_warm_up_vectors_that_do_not_match_their_questions_are_refused(self):
        self.v[:2].tofile(self.src / "vectors" / "warmup" / "00000.f32")
        self.refused("warmup: 1 questions and 2 vectors")

    def test_whole_rows_of_the_wrong_dimensions_are_refused_by_the_questions(self):
        # 3 rows of 1024 are exactly 4 of 768, and no manifest says 1024.
        np.zeros((3, 1024), "<f4").tofile(self.src / "vectors" / "passages" / "00000.f32")
        np.zeros((3, 1024), "<f4").tofile(self.src / "vectors" / "passages" / "00001.f32")
        np.zeros((3, 1024), "<f4").tofile(self.src / "vectors" / "queries" / "00000.f32")
        (self.src / "text" / "queries.jsonl").write_text('{"id": 0, "text": "q"}\n' * 3)
        self.refused("queries: 3 questions and 4 vectors")

    def test_noise_must_be_positive_and_copies_at_least_one(self):
        with self.assertRaises(ValueError):
            scale.main(self.src, self.dst, copies=0, noise=0.3, seed=5)
        with self.assertRaises(ValueError):
            scale.main(self.src, self.dst, copies=2, noise=0.0, seed=5)


class Dimensions(unittest.TestCase):
    def test_a_source_of_other_dimensions_is_scaled_at_them_and_says_so(self):
        with tempfile.TemporaryDirectory() as tmp:
            src, dst = Path(tmp) / "src", Path(tmp) / "dst"
            source(src, 1024)
            (src / "vectors" / "manifest.json").write_text('{"dimensions": 1024}')
            said = scale.main(src, dst, 2, 0.3, 1)
            self.assertEqual(truth.dimensions_of(dst / "vectors"), 1024)
            self.assertEqual(said["rows"], 2 * ROWS)
            self.assertEqual(truth.read_rows(dst / "vectors" / "passages", dimensions=1024).shape,
                             (2 * ROWS, 1024))


if __name__ == "__main__":
    unittest.main()
