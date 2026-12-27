"""A larger fixture made from the real one (DW-638), for a run at a size the
published fixture does not reach:

    python3 scale.py SRC DST --copies 10 [--rows N] [--noise 0.3] [--seed 20261224]

SRC is the unpacked fixture (text/, vectors/), of which the first N rows (all
its vectors by default) are used; DST is what it writes, laid out the same, so that truth.py and the benchmark read it as they read SRC.

Copy 0 is SRC exactly. Copy k adds to each vector a gaussian vector of norm
`noise` (drawn from a generator seeded by seed, k and the shard) and
renormalises; its ids run on from the copy before (k * rows + the source
id), its bucket is its id's mod 100 as prepare.py gives it, its owner the
source's plus k (mod 8), and its text, title, url and deleted flag are the
source row's. Queries and warm-up are SRC's, linked.

Latency, memory, disk and restart on it are real for this size and shape.
Recall is not comparable with SRC's: a copy of a point is the point's own
near neighbour. The same seed gives the same bytes; scale.json holds the
sha256 of every file written.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path

import numpy as np

import truth


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while block := f.read(1 << 24):
            h.update(block)
    return h.hexdigest()


def noised(vectors, noise, rng):
    """`vectors` plus a gaussian vector of norm `noise` each, renormalised."""
    n = rng.standard_normal(vectors.shape)
    n *= noise / np.linalg.norm(n, axis=1, keepdims=True)
    out = vectors.astype(np.float64) + n
    out /= np.linalg.norm(out, axis=1, keepdims=True)
    return out.astype("<f4")


def main(src, dst, copies, noise, seed, rows=None):
    if copies < 1:
        raise ValueError("copies must be at least 1")
    if not noise > 0:
        raise ValueError("noise must be above 0")
    src, dst = Path(src), Path(dst)
    dimensions = truth.dimensions_of(src / "vectors")
    shards = truth.shards(src / "vectors" / "passages")
    sizes = [truth.count_rows(s, dimensions) for s in shards]
    have = sum(sizes)
    # A source read at the wrong dimensions can hold whole rows by chance:
    # its questions say whether it does.
    for name in ("queries", "warmup"):
        text = src / "text" / f"{name}.jsonl"
        asked = 0
        if text.exists():
            with open(text) as f:
                asked = sum(1 for _ in f)
        held = sum(truth.count_rows(s, dimensions) for s in truth.shards(src / "vectors" / name))
        if asked != held:
            raise ValueError(f"{name}: {asked} questions and {held} vectors of {dimensions} dimensions")
    if rows is None:
        rows = have
    if not 1 <= rows <= have:
        raise ValueError(f"{rows} rows asked of a source with {have}")
    if (dst / "text" / "passages.jsonl").exists() or any((dst / "vectors" / "passages").glob("*.f32")):
        raise ValueError(f"{dst} already holds a fixture: use a new directory")
    (dst / "text").mkdir(parents=True, exist_ok=True)
    (dst / "vectors" / "passages").mkdir(parents=True, exist_ok=True)
    written = []

    with open(dst / "text" / "passages.jsonl", "w") as out:
        for k in range(copies):
            seen = 0
            with open(src / "text" / "passages.jsonl") as f:
                for n, line in enumerate(f):
                    if n == rows:
                        break
                    seen += 1
                    row = json.loads(line)
                    if row["id"] != n:
                        raise ValueError(f"source row {n} has id {row['id']}")
                    if k:
                        row["id"] = k * rows + n
                        row["bucket"] = row["id"] % 100
                        row["owner"] = (row["owner"] + k) % 8
                    out.write(json.dumps(row) + "\n")
            if seen != rows:
                raise ValueError(f"the source text has {seen} rows, not the {rows} of its vectors")
    written.append(dst / "text" / "passages.jsonl")

    # Shards up to the one holding row `rows`, the last cut to fit.
    used, left = [], rows
    for shard, size in zip(shards, sizes):
        if left <= 0:
            break
        take = min(left, size)
        used.append((shard, take))
        left -= take
    for k in range(copies):
        for s, (shard, take) in enumerate(used):
            v = np.fromfile(shard, dtype="<f4", count=take * dimensions).reshape(-1, dimensions)
            if k:
                v = noised(v, noise, np.random.default_rng([seed, k, s]))
            path = dst / "vectors" / "passages" / f"{k * len(used) + s:05}.f32"
            v.tofile(path)
            written.append(path)

    manifest = dst / "vectors" / "manifest.json"
    manifest.write_text(json.dumps({"dimensions": dimensions}) + "\n")
    written.append(manifest)

    for name in ("queries", "warmup"):
        link = dst / "text" / f"{name}.jsonl"
        if (src / "text" / f"{name}.jsonl").exists() and not link.exists():
            link.symlink_to((src / "text" / f"{name}.jsonl").resolve())
        for shard in sorted((src / "vectors" / name).glob("*.f32")):
            (dst / "vectors" / name).mkdir(parents=True, exist_ok=True)
            link = dst / "vectors" / name / shard.name
            if not link.exists():
                link.symlink_to(shard.resolve())

    said = {
        "rows": rows * copies,
        "source_rows": rows,
        "copies": copies,
        "noise": noise,
        "seed": seed,
        "sha256": {str(p.relative_to(dst)): sha256(p) for p in written},
    }
    (dst / "scale.json").write_text(json.dumps(said, indent=1, sort_keys=True) + "\n")
    return said


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("src")
    parser.add_argument("dst")
    parser.add_argument("--copies", type=int, required=True)
    parser.add_argument("--rows", type=int, default=None)
    parser.add_argument("--noise", type=float, default=0.3)
    parser.add_argument("--seed", type=int, default=20261224)
    args = parser.parse_args()
    main(args.src, args.dst, args.copies, args.noise, args.seed, args.rows)
