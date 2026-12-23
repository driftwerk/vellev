"""What a benchmark run says of the hard gate (design r2, §8), for
benchmark.yml.

    python3 gate.py RESULTS >> "$GITHUB_OUTPUT"

Prints gate=passed, gate=failed or gate=not-reached. A run that measured
no gate (one engine alone) writes results without one, and a run that
stopped early writes none: both are not-reached. A results file that is
there and cannot be read is not-reached too, and fails the step.
"""

import json
import sys
from pathlib import Path


def verdict(path):
    path = Path(path)
    if not path.exists():
        return "not-reached"
    with open(path) as f:
        results = json.load(f)
    if not isinstance(results, dict):
        raise ValueError("the results are not an object")
    if "gate" not in results:
        return "not-reached"
    gate = results["gate"]
    return "passed" if isinstance(gate, dict) and gate.get("passed") is True else "failed"


if __name__ == "__main__":
    try:
        found = verdict(sys.argv[1])
    except (OSError, ValueError) as error:
        print("gate=not-reached")
        sys.exit(f"::error::the results cannot be read: {error}")
    print(f"gate={found}")
