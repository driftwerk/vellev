"""What benchmark.yml is told of the hard gate, on hand-made results. Run
with the other fixture tests."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

GATE = Path(__file__).with_name("gate.py")


def run(text):
    """gate.py on a results file holding `text`, or on no file for None."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "results.json"
        if text is not None:
            path.write_text(text)
        done = subprocess.run([sys.executable, str(GATE), str(path)], capture_output=True, text=True)
        return done.stdout, done.returncode


class Gate(unittest.TestCase):
    def test_a_gate_that_passed(self):
        self.assertEqual(run(json.dumps({"gate": {"passed": True}})), ("gate=passed\n", 0))

    def test_a_gate_that_failed(self):
        for gate in ({"passed": False}, {}, None):
            self.assertEqual(run(json.dumps({"gate": gate})), ("gate=failed\n", 0), gate)

    def test_one_engine_alone_measures_no_gate(self):
        alone = {"kind": "vellev alone: no comparison, no gate", "engine": {}}
        self.assertEqual(run(json.dumps(alone)), ("gate=not-reached\n", 0))

    def test_no_results_file_is_not_a_pass(self):
        self.assertEqual(run(None), ("gate=not-reached\n", 0))

    def test_results_that_cannot_be_read_are_not_a_pass_and_fail_the_step(self):
        for text in ("", '{"gate": {"passed": tr', "[]"):
            self.assertEqual(run(text), ("gate=not-reached\n", 1), text)


if __name__ == "__main__":
    unittest.main()
