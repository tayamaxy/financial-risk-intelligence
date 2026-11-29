# Architecture

## Repository foundation

The `financial_risk` package lives under `src/`, and tests exercise the
installed package. GitHub holds the versioned source. Local development and
Databricks Free Edition both target Python 3.12. See the
[README](../README.md#github-and-databricks-workflow) for synchronization.

## Dataset acquisition and Bronze

The pinned official Git revision supplies daily pickle files. Local Python
combines them into one verified Parquet snapshot under the ignored `data/`
directory. The operator uploads that file to the managed
`financial_risk.bronze.raw_files` volume. The Databricks notebook uses PySpark
to read that specific file and validate its schema, row count, timestamp
range, and fraud label distribution.

The notebook writes all columns and rows to the managed Delta table
`financial_risk.bronze.transactions` using
`CREATE OR REPLACE TABLE ... USING DELTA AS SELECT ...`. This atomically
replaces the full snapshot and records the upstream Git revision as a table
property. Rerunning with the same file keeps the same records and creates a
new Delta version. Keep the uploaded revision-named file in place while
ingestion runs. Delta tables have no guaranteed read order, so consumers
should specify an order when required. Databricks execution is pending.
[Databricks table replacement semantics](https://docs.databricks.com/aws/en/tables/operations/drop-table#when-to-replace-a-table)

See the [dataset runbook](dataset.md#upload-and-ingest-in-databricks-free-edition)
for the manual handoff.

## Planned system

| Stage | Responsibility |
| --- | --- |
| Data preparation | Validate the transaction schema, identifiers, timestamps, and labels before building datasets for experiments. |
| Feature engineering | Compute customer and terminal history as of each prediction time. Include label-derived history only after the labels would be available. |
| Modeling | Compare supervised fraud baselines. Evaluate whether expected amount regression improves fraud ranking. Explore anomaly detection and customer segmentation. |
| Evaluation | Use chronological splits and Average Precision for initial fraud ranking. Compare performance across time and assess uncertainty, business cost, and explanations. |
| Model lifecycle | Track the first training run in MLflow, then develop model versioning, batch inference, and monitoring. |
| Applications | Explore a tool-calling ML engineering agent and a dashboard for reviewing risk and model performance. |

Reusable local logic belongs in the package. Notebooks will call that logic for
exploration, experiments, and visualization. Record architectural choices in
the [decision log](decision-log.md) as implementation advances.
