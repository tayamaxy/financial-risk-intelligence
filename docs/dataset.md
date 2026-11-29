# Dataset

The data source is the Fraud Detection Handbook's simulated credit
card transaction dataset. The simulator produces customer and terminal
activity and injects fraud using rules involving high transaction amounts,
compromised terminals, and compromised customers. Benchmark performance
will describe the simulation and its fraud rules.

- [Pinned official dataset revision](https://github.com/Fraud-Detection-Handbook/simulated-data-raw/tree/6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a)
- [Handbook simulator and schema](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html)

## Local acquisition

From the repository root, use Git, local network access to GitHub, and the
project's Python 3.12 environment.

```sh
source .venv/bin/activate
python -m pip install -e '.[dev]'
python -m financial_risk.acquire_transactions
```

The module fetches and checks out commit
`6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a` from the official repository in a
temporary directory. Pickle loading is limited to this trusted source because
deserialization can execute code. The module reads daily files in filename order
and writes one Snappy-compressed Parquet file to the Git-ignored path below.
It skips pandas index serialization because the transaction identifier is
already a source column.

```text
data/bronze/transactions-6e67dbd0a3bf.parquet
```

Before replacing this file on disk, the module checks the Parquet row count,
ordered schema, and all values against the combined source records. It prints
the dataset statistics and library versions as JSON. The same Git revision
fixes the source records. Parquet file bytes can vary with library versions.

## Observed local snapshot

This conversion ran with Python 3.12.6, pandas 2.3.3, and PyArrow 26.0.1.

| Measure | Observed value |
| --- | --- |
| Daily source files | 183, from `2018-04-01.pkl` through `2018-09-30.pkl` |
| Rows in source and Parquet | 1,754,155 each |
| Distinct transaction IDs | 1,754,155 |
| Earliest event | `2018-04-01 00:00:31` |
| Latest event | `2018-09-30 23:59:57` |
| Genuine transactions (`TX_FRAUD = 0`) | 1,739,474 (99.1631%) |
| Fraudulent transactions (`TX_FRAUD = 1`) | 14,681 (0.8369%) |
| Output size | 35,437,571 bytes (33.80 MiB) |

Two local acquisitions with these versions produced SHA-256
`1022b6104e1998cf6abb483c6a3100315530d57f685ba9da65a3eab1c6e82650`.

| Field | Meaning | Pickle dtype | Parquet / Bronze type |
| --- | --- | --- | --- |
| `TRANSACTION_ID` | Transaction identifier | `int64` | `int64` / `BIGINT` |
| `TX_DATETIME` | Transaction event timestamp | `datetime64[ns]` | `timestamp[us]` / `TIMESTAMP_NTZ` |
| `CUSTOMER_ID` | Simulated customer identifier | `object` (integers) | `int64` / `BIGINT` |
| `TERMINAL_ID` | Simulated terminal identifier | `object` (integers) | `int64` / `BIGINT` |
| `TX_AMOUNT` | Transaction amount | `float64` | `double` / `DOUBLE` |
| `TX_TIME_SECONDS` | Seconds since simulation start | `object` (integers) | `int64` / `BIGINT` |
| `TX_TIME_DAYS` | Days since simulation start | `object` (integers) | `int64` / `BIGINT` |
| `TX_FRAUD` | Binary fraud target | `int64` | `int64` / `BIGINT` |
| `TX_FRAUD_SCENARIO` | Simulator scenario identifier | `int64` | `int64` / `BIGINT` |

The timestamp conversion checks that changing from nanoseconds to microseconds
preserves every value. The Parquet timestamp annotation records local time
(`isAdjustedToUTC=false`), which Spark infers as `TIMESTAMP_NTZ`.
[Spark timestamp inference](https://spark.apache.org/docs/latest/sql-migration-guide.html)

## Upload and ingest in Databricks Free Edition

1. In **Workspace**, right-click the destination folder, choose **Import**, and
   select [`notebooks/002_bronze_ingestion.py`](../notebooks/002_bronze_ingestion.py)
   from this checkout. Open the imported notebook and connect to **Serverless**.
   [Databricks notebook import](https://docs.databricks.com/aws/en/notebooks/notebook-export-import)
2. Run the **Initialize Unity Catalog** code cell by itself. It creates
   `financial_risk`, `financial_risk.bronze`, and the managed volume
   `financial_risk.bronze.raw_files` if they are absent and permissions allow.
3. In the sidebar, choose **New → Add or upload data → Upload files to a volume**.
   Under **Files**, select the local
   `data/bronze/transactions-6e67dbd0a3bf.parquet`. Set **Destination volume**
   to `/Volumes/financial_risk/bronze/raw_files` and click **Upload**.
   Keep the filename and place the file at the volume root.
   [Databricks volume upload](https://docs.databricks.com/aws/en/volumes/volume-files#upload-files-to-a-volume)
4. Confirm the file appears at
   `/Volumes/financial_risk/bronze/raw_files/transactions-6e67dbd0a3bf.parquet`.
   Return to the notebook and run **Ingest the snapshot**, then **Verify Bronze**.
   Verify Bronze should report 1,754,155 rows, the timestamp range and fraud
   counts above, and the nine expected columns.
5. To verify rerun behavior in the workspace, rerun **Ingest the snapshot** and
   **Verify Bronze** for the same uploaded file. The row count should stay
   at 1,754,155. Each completed replacement creates a Delta version.

Catalog creation requires `CREATE CATALOG` and managed storage. Schema and
volume creation require the corresponding create privileges. Upload and
ingestion require catalog and schema usage, `WRITE VOLUME` for upload,
`READ VOLUME` for ingestion, and permission to create or replace the target
table and read it for verification. If setup fails, have the workspace owner
provision the named objects or grant the required privileges. If an owner
provisions the objects and catalog creation still fails for your user, use
the same notebook with the three creation statements skipped. The notebook
uses the uploaded file, Spark, and Unity Catalog; Databricks outbound network
access is unnecessary. Cloud execution, including workspace privileges and the
rerun check, remains unverified.
[Catalog requirements](https://docs.databricks.com/aws/en/catalogs/create-catalog)
[Volume privileges](https://docs.databricks.com/aws/en/volumes/privileges)

## Validation and evaluation considerations

- Keep all source columns in Bronze. Exclude `TX_FRAUD_SCENARIO` from model inputs.
- Use event time for chronological splits and point-in-time features.
  Define and record a label availability assumption before modeling.
