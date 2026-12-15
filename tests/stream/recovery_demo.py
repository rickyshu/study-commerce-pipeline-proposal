"""Inject two exceptions around real commits on a fresh local test topic."""
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4
from openpyxl import Workbook

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import stream
from events import HEADERS


def run(*args):
    with patch.object(sys, "argv", ["demo", *args, "--topic", topic]):
        stream.main()


def must_fail(*args):
    try:
        run(*args)
    except ConnectionError as exc:
        print(exc)
    else:
        raise AssertionError("injection did not run")


class LostAck(stream.KafkaProducer):
    def send(self, *args, **kwargs):
        super().send(*args, **kwargs).get(timeout=60)
        raise ConnectionError("injected after broker ACK, before progress commit")


if __name__ == "__main__":
    topic = "retail.demo." + uuid4().hex[:10]
    with tempfile.TemporaryDirectory() as tmp:
        files = []
        for name, invoices in [("one", ["A", "B"]), ("two", ["B", "D"])]:
            book = Workbook()
            book.active.append(HEADERS)
            for invoice in invoices:
                book.active.append([invoice, "SKU", "synthetic", 1, "2020-01-01 12:00:00", 2, None, "UK"])
            path = Path(tmp) / (name + ".xlsx")
            book.save(path)
            files.append(str(path))
        with patch.object(stream, "KafkaProducer", LostAck):
            must_fail("send", *files)
        run("report")
        run("send", *files)
        run("send", *files)
        with patch.object(stream.KafkaConsumer, "commit", side_effect=ConnectionError("injected before offset commit")):
            must_fail("consume")
        run("report")
        run("consume")
