#!/usr/bin/env python3
"""Inventory every raw export from Parquet footers and CSV records.

Raw files are opened read-only. Parquet payload columns are not scanned; the
footer provides schema and row counts. CSV headers define the recorded fields.
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from atomic_io import atomic_write_text


def source_family(path: Path, relative: Path) -> str:
    parts = relative.parts
    if parts[0] == "clickstream":
        if len(parts) > 1 and parts[1].startswith("year="):
            return "clickstream_legacy"
        if len(parts) > 1 and parts[1].startswith("ingest_date="):
            return "clickstream_platform"
    if parts[0] == "orders" and len(parts) > 1 and parts[1].startswith("export_date="):
        export_date = parts[1].split("=", 1)[1]
        return "orders_legacy" if export_date < "2025-08-02" else "orders_platform"
    if relative.as_posix() == "reference/products.parquet":
        return "reference_products"
    if relative.as_posix() == "reference/promotions.csv":
        return "reference_promotions"
    if relative.as_posix() == "corrections/finance_corrections.csv":
        return "finance_corrections"
    raise ValueError(f"Unrecognized raw source path: {relative}")


def inventory(path: Path, root: Path) -> dict:
    relative = path.relative_to(root)
    family = source_family(path, relative)
    size = path.stat().st_size
    if path.suffix.lower() == ".parquet":
        parquet = pq.ParquetFile(path)
        schema = [{"name": field.name, "type": str(field.type),
                   "nullable": field.nullable}
                  for field in parquet.schema_arrow]
        rows = parquet.metadata.num_rows
        fmt = "parquet"
    elif path.suffix.lower() == ".csv":
        with path.open(encoding="utf-8", newline="") as source:
            reader = csv.reader(source)
            header = next(reader, None)
            if not header:
                raise ValueError(f"CSV export has no header: {relative}")
            rows = sum(1 for _ in reader)
        schema = [{"name": name, "type": "source-defined CSV field"}
                  for name in header]
        fmt = "csv"
    else:
        raise ValueError(f"Unsupported raw source format: {relative}")
    return {"path": relative.as_posix(), "source_family": family,
            "format": fmt, "row_count": rows, "bytes": size, "schema": schema}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=Path("/home/jovyan/data/history"))
    parser.add_argument("--out", type=Path, default=Path("/home/jovyan/work/source_inventory.json"))
    args = parser.parse_args()
    root = args.data_root.resolve()
    if not root.is_dir():
        parser.error(f"Data root does not exist or is not a directory: {root}")
    paths = sorted(path for path in root.rglob("*")
                   if path.is_file() and path.suffix.lower() in {".parquet", ".csv"})
    if not paths:
        parser.error(f"No Parquet or CSV exports found under: {root}")
    entries = [inventory(path, root) for path in paths]
    totals = defaultdict(lambda: {"files": 0, "rows": 0, "bytes": 0})
    schemas = {}
    for entry in entries:
        family = entry["source_family"]
        schema = entry.pop("schema")
        if family in schemas and schemas[family] != schema:
            raise ValueError(f"Inconsistent schema within source family {family}: {entry['path']}")
        schemas[family] = schema
        total = totals[family]
        total["files"] += 1
        total["rows"] += entry["row_count"]
        total["bytes"] += entry["bytes"]
    required_families = {
        "clickstream_legacy", "clickstream_platform", "orders_legacy",
        "orders_platform", "reference_products", "reference_promotions",
        "finance_corrections",
    }
    missing_families = sorted(required_families - schemas.keys())
    if missing_families:
        raise ValueError(
            "Incomplete source history; missing export families: "
            + ", ".join(missing_families)
        )
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "data_root": str(root),
        "inventory_method": (
            "Parquet metadata footers and CSV header/record scan; "
            "raw inputs not modified"
        ),
        "file_count": len(entries),
        "totals_by_source_family": dict(sorted(totals.items())),
        "schema_contracts_by_source_family": dict(sorted(schemas.items())),
        "files": entries,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(args.out, json.dumps(report, indent=2))
    print(json.dumps({k: v for k, v in report.items() if k != "files"}, indent=2))


if __name__ == "__main__":
    main()
