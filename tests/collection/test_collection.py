"""Offline collection checks: no Kafka, Docker, AWS, or original data required."""
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from openpyxl import Workbook

spec = importlib.util.spec_from_file_location("prepare_data", Path(__file__).resolve().parents[2] / "scripts/prepare_data.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class CollectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.data = Path(self.temp.name) / "data"
        self.data.mkdir()
        book = Workbook()
        sheet = book.active
        sheet.append(module.HEADERS)
        sheet.append(["536365", "A", "example", 2, "2010-12-01T08:00:00", 10, None, "United Kingdom"])
        sheet.append(["C536366", "A", "example", -1, "2010-12-01T09:00:00", 10, "synthetic-customer", "United Kingdom"])
        xlsx = self.data / "Online Retail.xlsx"
        book.save(xlsx)
        book.close()
        with zipfile.ZipFile(self.data / "online_retail.zip", "w") as archive:
            archive.write(xlsx, xlsx.name)
        self.digest = hashlib.sha256(xlsx.read_bytes()).hexdigest()
        self.log = Path(self.temp.name) / "collection.json"

    def test_success_counts_match_saved_lines(self):
        with patch.object(module, "EXPECTED_XLSX_SHA256", self.digest):
            result = module.collect(2, self.data, self.log)
        lines = (self.data / "prepared/events.jsonl").read_text().splitlines()
        self.assertEqual(len(lines), result["saved_count"])
        self.assertEqual(result["failed_count"], 0)
        self.assertEqual(result["source_mode"], "cached_archive")
        self.assertEqual(json.loads(self.log.read_text())["status"], "success")
        self.assertGreaterEqual(result["elapsed_seconds"], 0)
        samples = json.loads((self.data / "sample.json").read_text())
        self.assertEqual(set(samples), {"sale"})
        self.assertIsNone(samples["sale"]["customer_id"])
        self.assertIn(samples["sale"], [json.loads(line) for line in lines])

    def test_failed_selection_preserves_previous_output_and_logs_failure(self):
        target = self.data / "prepared/events.jsonl"
        target.parent.mkdir()
        target.write_text("previous successful output\n")
        with patch.object(module, "EXPECTED_XLSX_SHA256", self.digest):
            with self.assertRaises(ValueError):
                module.collect(1, self.data, self.log)
        self.assertEqual(target.read_text(), "previous successful output\n")
        self.assertFalse(target.with_suffix(".jsonl.partial").exists())
        result = json.loads(self.log.read_text())
        self.assertEqual((result["status"], result["saved_count"], result["failed_count"]), ("failed", 0, 1))

    def test_source_checksum_failure_is_logged_before_reading_rows(self):
        with patch.object(module, "EXPECTED_XLSX_SHA256", "0" * 64):
            with self.assertRaises(ValueError):
                module.collect(2, self.data, self.log)
        result = json.loads(self.log.read_text())
        self.assertEqual(result["error_type"], "ValueError")
        self.assertEqual(result["failed_count"], 1)
        self.assertEqual(result["saved_count"], 0)


if __name__ == "__main__":
    unittest.main()
