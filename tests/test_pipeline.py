import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

from cathay_pipeline import process


class PipelineTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.input = ROOT / "sample_data"
        self.output = Path(tmp.name) / "output"

    def test_aggregation(self):
        for day in (1, 2, 3):
            self.run_day(day)

        self.assertTrue((self.output / "daily_success.csv").exists())
        self.assertTrue((self.output / "history.json").exists())

    def test_rerun_and_backfill(self):
        for day in (1, 2, 3):
            self.run_day(day)

        baseline = self.output_bytes()
        for day in (3, 1, 2):
            self.run_day(day)
            self.assertEqual(self.output_bytes(), baseline)

    def test_invalid_files(self):
        self.run_day(1)
        baseline = self.output_bytes()

        for day, reason in ((4, "no data rows"), (5, "< 50")):
            with self.assertRaisesRegex(ValueError, reason):
                self.run_day(day)
            self.assertEqual(self.output_bytes(), baseline)

    def run_day(self, day):
        process(f"2026-06-{day:02d}", self.input, self.output)

    def output_bytes(self):
        return (self.output / "daily_success.csv").read_bytes()


if __name__ == "__main__":
    unittest.main()
