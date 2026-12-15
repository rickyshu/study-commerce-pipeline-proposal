"""Prepare immutable private snapshots for replay. V1 remains reproducible separately."""
import hashlib
import json
import os
import tempfile
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from openpyxl import load_workbook
from prepare_data import HEADERS, ROOT, text

STORE = ROOT / "data/stream"
FIELDS = ("invoice_no", "stock_code", "event_time", "quantity", "unit_price")


def number(value):
    d = Decimal(str(value))
    if not d.is_finite() or abs(d.adjusted()) > 30:
        raise ValueError("invalid number")
    return format(d, "f").rstrip("0").rstrip(".") if d.as_tuple().exponent < 0 else format(d, "f")


def identify(event):
    key = json.dumps([event[k] for k in FIELDS], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(key.encode()).hexdigest()


def convert(values):
    invoice, sku, desc, qty, dt, price, _, country = values
    event = dict(invoice_no=(text(invoice) or "").strip(), stock_code=(text(sku) or "").strip(),
                 event_time=datetime.fromisoformat(str(dt)).isoformat(),
                 quantity=number(qty), unit_price=number(price),
                 description=text(desc), country=text(country), currency="GBP")
    if not event["invoice_no"] or not event["stock_code"] or "." in event["quantity"]:
        raise ValueError("invalid key or quantity")
    event["event_id"] = identify(event)
    return event


def snapshot(path, limit, store=STORE):
    store.mkdir(parents=True, exist_ok=True)
    with path.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    name = f"v2-{digest}-{limit or 'all'}"
    dest = store / name
    if dest.exists():
        return dest
    book = load_workbook(path, read_only=True, data_only=True)
    try:
        rows = book.active.iter_rows(values_only=True)
        if list(next(rows, ())) != HEADERS:
            raise ValueError("Unexpected XLSX schema")
        with tempfile.TemporaryDirectory(dir=store) as tmp:
            folder = Path(tmp) / name
            folder.mkdir()
            count = rejected = 0
            out = folder / "events.jsonl"
            with out.open("w") as events, (folder / "invalid.jsonl").open("w") as errors:
                for row, values in enumerate(rows, 2):
                    if limit and row > limit + 1:
                        break
                    try:
                        event = convert(values)
                    except (ValueError, InvalidOperation, TypeError) as exc:
                        rejected += 1
                        print(json.dumps(dict(source_row=row, reason=type(exc).__name__)), file=errors)
                        continue
                    print(json.dumps(dict(source_row=row, event=event), ensure_ascii=False), file=events)
                    count += 1
            with out.open("rb") as f:
                checksum = hashlib.file_digest(f, "sha256").hexdigest()
            with path.open("rb") as f:
                if hashlib.file_digest(f, "sha256").hexdigest() != digest:
                    raise ValueError("input changed during read")
            meta = dict(source=path.name, sha256=digest, count=count, invalid=rejected, checksum=checksum)
            (folder / "manifest.json").write_text(json.dumps(meta))
            os.rename(folder, dest)
    finally:
        book.close()
    return dest
