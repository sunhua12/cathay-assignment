import shutil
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
        self.tmp = Path(tmp.name)
        self.input = ROOT / "sample_data"
        self.output = self.tmp / "output"

    def test_aggregation(self):
        for day in (1, 2, 3):
            self.run_day(day)

        self.assertEqual(
            self.summary_lines(),
            [
                "transaction_date,transaction_count,total_amount",
                "2026-06-01,6,3050.00",
                "2026-06-02,2,1900.00",
                "2026-06-03,3,2600.00",
            ],
        )
        self.assertTrue((self.output / "history.json").exists())

    def test_lookback_window_preserves_older_dates(self):
        staged_input = self.tmp / "input"
        shutil.copytree(self.input, staged_input)
        (staged_input / "transactions_20260604.csv").write_text(
            "transaction_id,customer_id,transaction_time,amount,status,currency\n"
            "TXN0020,C001,2026-06-04 09:00:00,500,SUCCESS,TWD\n",
            encoding="utf-8",
        )

        for day in (1, 2, 3):
            process(f"2026-06-{day:02d}", staged_input, self.output)

        summary_path = self.output / "daily_success.csv"
        summary_path.write_text(
            summary_path.read_text(encoding="utf-8").replace("2026-06-01,6,3050.00", "2026-06-01,99,9999.00"),
            encoding="utf-8",
        )

        process("2026-06-04", staged_input, self.output)
        self.assertEqual(
            self.summary_lines(),
            [
                "transaction_date,transaction_count,total_amount",
                "2026-06-01,99,9999.00",
                "2026-06-02,2,1900.00",
                "2026-06-03,3,2600.00",
                "2026-06-04,1,500.00",
            ],
        )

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

        for day, exc_type, reason in (
            (4, ValueError, "no data rows"),
            (5, ValueError, "< 50"),
            (6, FileNotFoundError, "file not found"),
        ):
            with self.assertRaisesRegex(exc_type, reason):
                self.run_day(day)
            self.assertEqual(self.output_bytes(), baseline)

    def run_day(self, day: int):
        process(f"2026-06-{day:02d}", self.input, self.output)

    def summary_lines(self) -> list[str]:
        return (self.output / "daily_success.csv").read_text(encoding="utf-8").splitlines()

    def output_bytes(self) -> bytes:
        return (self.output / "daily_success.csv").read_bytes()


if __name__ == "__main__":
    unittest.main()
