import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from openpyxl import Workbook

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from events import HEADERS, snapshot, convert
from stream import decode, send_file

ROW = ["A", "SKU", "item", 1, "2020-01-01 12:00:00", 2, "private", "UK"]


class StreamTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def prepare(self, name, rows):
        book = Workbook()
        book.active.append(HEADERS)
        for row in rows:
            book.active.append(row)
        path = self.root / name
        book.save(path)
        return snapshot(path, 0, self.root)

    def test_overlap(self):
        a = self.prepare("a.xlsx", [ROW])
        b = self.prepare("b.xlsx", [["B", *ROW[1:]], ROW, [None, *ROW[1:]]])
        self.assertNotEqual(a, b)
        self.assertEqual(json.loads((b/"manifest.json").read_text())["invalid"], 1)
        def last(folder):
            line = (folder/"events.jsonl").read_text().splitlines()[-1]
            self.assertNotIn("private", line)
            return json.loads(line)["event"]
        self.assertEqual(last(a), last(b))

    def test_numbers_and_time(self):
        self.assertEqual(convert(ROW), convert([*ROW[:3], "1.00", "2020-01-01T12:00:00", "2.0", *ROW[6:]]))

    def test_invalid(self):
        for value in [b"bad", b"{}", None]:
            self.assertEqual(decode(SimpleNamespace(value=value))[2], "invalid_message")

    def test_ack_lost(self):
        db, producer = Mock(), Mock()
        from contextlib import nullcontext
        db.transaction.return_value = nullcontext()
        folder = self.prepare("a.xlsx", [ROW, ROW])
        meta = json.loads((folder/"manifest.json").read_text())
        db.execute.return_value.fetchone.return_value = (0, meta["checksum"], 2)
        producer.send.return_value.get.side_effect = [True, TimeoutError()]
        args = SimpleNamespace(topic="retail.test", batch="a", chunk=2, rate=0)
        with self.assertRaises(TimeoutError):
            send_file(db, producer, args, folder)
        self.assertFalse(any("UPDATE progress" in call.args[0] for call in db.execute.call_args_list))
