"""Acquire and verify a Parquet snapshot of the official simulated transactions."""

import json
import platform
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

SOURCE_URL = "https://github.com/Fraud-Detection-Handbook/simulated-data-raw.git"
SOURCE_REVISION = "6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a"
OUTPUT_PATH = Path("data/bronze") / f"transactions-{SOURCE_REVISION[:12]}.parquet"

SOURCE_SCHEMA = pa.schema(
    [
        ("TRANSACTION_ID", pa.int64()),
        ("TX_DATETIME", pa.timestamp("ns")),
        ("CUSTOMER_ID", pa.int64()),
        ("TERMINAL_ID", pa.int64()),
        ("TX_AMOUNT", pa.float64()),
        ("TX_TIME_SECONDS", pa.int64()),
        ("TX_TIME_DAYS", pa.int64()),
        ("TX_FRAUD", pa.int64()),
        ("TX_FRAUD_SCENARIO", pa.int64()),
    ]
)
PARQUET_SCHEMA = SOURCE_SCHEMA.set(1, pa.field("TX_DATETIME", pa.timestamp("us")))


def convert_pickles(source_dir: Path, output_path: Path) -> dict[str, object]:
    """Convert daily files from a trusted checkout and publish a verified snapshot."""
    source_files = sorted(source_dir.glob("*.pkl"))
    if not source_files:
        raise ValueError(f"No daily pickle files found in {source_dir}")

    daily_tables = []
    source_dtypes = None
    source_row_count = 0
    for path in source_files:
        frame = pd.read_pickle(path)
        dtypes = frame.dtypes.astype(str).to_dict()
        if source_dtypes is None:
            source_dtypes = dtypes
        if dtypes != source_dtypes:
            raise ValueError(f"Unexpected pandas dtypes in {path.name}: {dtypes}")
        table = pa.Table.from_pandas(frame, preserve_index=False)
        if not table.schema.equals(SOURCE_SCHEMA):
            raise ValueError(
                f"Unexpected transaction schema in {path.name}: {table.schema}"
            )
        source_row_count += len(frame)
        daily_tables.append(table)

    # Spark supports microsecond timestamps. The safe cast rejects precision loss.
    transactions = pa.concat_tables(daily_tables).cast(PARQUET_SCHEMA, safe=True)
    if not source_row_count:
        raise ValueError("The daily pickle files contain no transactions")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_path.parent) as temporary_dir:
        staged_path = Path(temporary_dir) / output_path.name
        pq.write_table(transactions, staged_path, compression="snappy")
        with pq.ParquetFile(staged_path) as parquet:
            parquet_row_count = parquet.metadata.num_rows
            if parquet_row_count != source_row_count:
                raise ValueError(
                    "Parquet row count differs from the daily pickle files"
                )
            if not parquet.schema_arrow.equals(PARQUET_SCHEMA, check_metadata=True):
                raise ValueError(
                    "Parquet schema differs from the expected transaction schema"
                )
            if not parquet.read().equals(transactions):
                raise ValueError("Parquet values differ from the daily pickle files")
        output_bytes = staged_path.stat().st_size
        staged_path.replace(output_path)

    timestamp_range = pc.min_max(transactions["TX_DATETIME"]).as_py()
    label_counts = pc.value_counts(transactions["TX_FRAUD"]).to_pylist()
    return {
        "source_file_count": len(source_files),
        "source_first_file": source_files[0].name,
        "source_last_file": source_files[-1].name,
        "source_row_count": source_row_count,
        "parquet_row_count": parquet_row_count,
        "source_dtypes": source_dtypes,
        "parquet_dtypes": {field.name: str(field.type) for field in PARQUET_SCHEMA},
        "timestamp_min": timestamp_range["min"],
        "timestamp_max": timestamp_range["max"],
        "fraud_label_counts": {item["values"]: item["counts"] for item in label_counts},
        "distinct_transaction_ids": pc.count_distinct(
            transactions["TRANSACTION_ID"]
        ).as_py(),
        "output_path": str(output_path.resolve()),
        "output_bytes": output_bytes,
    }


def main() -> None:
    with TemporaryDirectory(prefix="fdh-transactions-") as temporary_dir:
        checkout = Path(temporary_dir)
        subprocess.run(["git", "init", "--quiet"], cwd=checkout, check=True)
        subprocess.run(
            ["git", "fetch", "--quiet", "--depth=1", SOURCE_URL, SOURCE_REVISION],
            cwd=checkout,
            check=True,
        )
        subprocess.run(
            ["git", "checkout", "--quiet", "--detach", "FETCH_HEAD"],
            cwd=checkout,
            check=True,
        )
        revision = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=checkout, text=True
        ).strip()
        if revision != SOURCE_REVISION:
            raise ValueError(
                f"Expected source revision {SOURCE_REVISION}, got {revision}"
            )
        statistics = convert_pickles(checkout / "data", OUTPUT_PATH)

    report = {
        "source_url": SOURCE_URL,
        "source_revision": revision,
        "python_version": platform.python_version(),
        "pandas_version": pd.__version__,
        "pyarrow_version": pa.__version__,
        **statistics,
    }
    print(json.dumps(report, indent=2, default=str))


if __name__ == "__main__":
    main()
