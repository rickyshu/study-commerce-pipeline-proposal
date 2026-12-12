"""Download UCI's original XLSX and prepare a deterministic first-N-row replay sample."""
import argparse
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import platform
import time
import urllib.request
import zipfile

from openpyxl import load_workbook

URL = "https://archive.ics.uci.edu/static/public/352/online%2Bretail.zip"
EXPECTED_XLSX_SHA256 = "43465a06f2ccf7c8b5bd2892bc7defb52f97487934fe93b16ae4c3936424676d"
ROOT = Path(__file__).resolve().parents[1]
HEADERS = ["InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country"]


def text(value):
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def prepare(limit, data=None, metrics=None):
    metrics = metrics if metrics is not None else {}
    if limit < 1:
        raise ValueError("limit must be positive")
    data = Path(data) if data is not None else ROOT / "data"
    data.mkdir(parents=True, exist_ok=True)
    archive = data / "online_retail.zip"
    metrics["source_mode"] = "cached_archive" if archive.exists() else "download"
    if not archive.exists():
        temporary = archive.with_suffix(".download")
        urllib.request.urlretrieve(URL, temporary)
        temporary.replace(archive)
    with zipfile.ZipFile(archive) as source:
        name = next(n for n in source.namelist() if n.endswith(".xlsx"))
        xlsx = data / "Online Retail.xlsx"
        if not xlsx.exists():
            xlsx.write_bytes(source.read(name))
    digest = hashlib.sha256(xlsx.read_bytes()).hexdigest()
    if digest != EXPECTED_XLSX_SHA256:
        raise ValueError("Original XLSX checksum changed; inspect the source version before preparing new identities")
    book = load_workbook(xlsx, read_only=True, data_only=True)
    sheet = book.active
    rows = sheet.iter_rows(values_only=True)
    if list(next(rows)) != HEADERS:
        book.close()
        raise ValueError("Unexpected source columns")
    target = data / "prepared"
    target.mkdir(parents=True, exist_ok=True)
    output = target / "events.jsonl"
    temporary_output = output.with_suffix(".jsonl.partial")
    profile, sample_profile, examples = Counter(), Counter(), {}
    try:
        with temporary_output.open("w", encoding="utf-8") as handle:
            for row_number, values in enumerate(rows, 2):
                row = dict(zip(HEADERS, values))
                profile["rows"] += 1
                is_cancel = str(row["InvoiceNo"]).upper().startswith("C")
                profile["cancellation_rows"] += int(is_cancel)
                for field in HEADERS:
                    if row[field] is None:
                        profile[f"missing_{field}"] += 1
                if row["UnitPrice"] is not None and Decimal(str(row["UnitPrice"])) <= 0:
                    profile["nonpositive_price_rows"] += 1
                if row_number-1 > limit:
                    continue
                event = {"event_id": hashlib.sha256(f"{digest}:{row_number}".encode()).hexdigest(),
                         "source_sha256": digest, "source_row": row_number,
                         "invoice_no": text(row["InvoiceNo"]), "stock_code": text(row["StockCode"]),
                         "description": text(row["Description"]), "quantity": text(row["Quantity"]),
                         "event_time": row["InvoiceDate"].isoformat() if isinstance(row["InvoiceDate"], datetime) else text(row["InvoiceDate"]),
                         "unit_price": text(row["UnitPrice"]), "customer_id": text(row["CustomerID"]),
                         "country": text(row["Country"]), "currency": "GBP"}
                handle.write(json.dumps(event, ensure_ascii=False) + "\n")
                sample_profile["rows"] += 1
                sample_profile["cancellation_rows"] += int(is_cancel)
                sample_profile["missing_customer_id"] += int(row["CustomerID"] is None)
                # Publish only unchanged rows with no customer identifier and a positive price.
                # Full local output retains source fields and is excluded from Git.
                if event["customer_id"] is None and row["UnitPrice"] is not None and Decimal(str(row["UnitPrice"])) > 0:
                    examples.setdefault("cancellation" if is_cancel else "sale", event)
        if sample_profile["cancellation_rows"] == 0:
            raise ValueError("Sample has no cancellations; increase --limit")
        if not examples:
            raise ValueError("No customer-ID-free public sample; increase --limit")
        temporary_output.replace(output)
        metrics.update(saved_count=sample_profile["rows"], scanned_count=profile["rows"])
    finally:
        book.close()
        temporary_output.unlink(missing_ok=True)
    report = {"source_url": URL, "source_page": "https://archive.ics.uci.edu/dataset/352/online+retail",
              "doi": "10.24432/C5BW33", "license": "CC BY 4.0", "xlsx_sha256": digest,
              "selection": f"first {limit} data rows in worksheet order; not a representative random sample",
              "original_profile": dict(profile), "sample_profile": dict(sample_profile),
              "public_sample_policy": "unchanged selected rows with null CustomerID and positive UnitPrice; at most one per event category",
              "events_sha256": hashlib.sha256(output.read_bytes()).hexdigest()}
    (data / "provenance.json").write_text(json.dumps(report, ensure_ascii=False, indent=2)+"\n")
    (data / "sample.json").write_text(json.dumps(examples, ensure_ascii=False, indent=2)+"\n")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return report


def collect(limit=10000, data=None, log_file=None):
    """Always record this run's outcome; never count later Spark rejects as failures."""
    started = time.perf_counter()
    data = Path(data) if data is not None else ROOT / "data"
    log_file = Path(log_file) if log_file is not None else ROOT / "artifacts/collection-last.json"
    metrics = {"started_at": datetime.now(timezone.utc).isoformat(), "requested_count": limit,
               "saved_count": 0, "failed_count": 0, "scanned_count": 0,
               "output": "prepared/events.jsonl (relative to data directory)",
               "python_version": platform.python_version(), "status": "running"}
    try:
        prepare(limit, data, metrics)
        metrics["status"] = "success"
        return metrics
    except Exception as error:
        # Fail fast: one observed collection/validation/storage error, not estimated lost rows.
        metrics.update(status="failed", failed_count=1, error_type=type(error).__name__)
        raise
    finally:
        metrics["finished_at"] = datetime.now(timezone.utc).isoformat()
        metrics["elapsed_seconds"] = round(time.perf_counter() - started, 3)
        log_file.parent.mkdir(parents=True, exist_ok=True)
        temporary_log = log_file.with_suffix(log_file.suffix + ".partial")
        temporary_log.write_text(json.dumps(metrics, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        temporary_log.replace(log_file)
        print("COLLECTION_SUMMARY " + json.dumps(metrics, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=10000)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--log-file", type=Path, default=ROOT / "artifacts/collection-last.json")
    args = parser.parse_args()
    collect(args.limit, args.data_dir, args.log_file)
