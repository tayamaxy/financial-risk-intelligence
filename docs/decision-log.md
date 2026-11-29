# Decision log

Record the context, decision, and consequences of architectural and
methodological choices here.

## 001 — Repository foundation

- Context — Local development uses Python 3.12.6 and Databricks Free Edition
  uses Python 3.12.3. Both need to use the same project source.
- Decision — Use a standard `src/` layout, setuptools packaging, and Python
  3.12 compatibility across patch releases. Put pytest and Ruff in the
  optional `dev` extra. Synchronize source through GitHub and Databricks
  Git folders.
- Consequences — An editable install makes the package importable during
  local development. The initial package has zero runtime dependencies.

## 002 — Pinned source and full Bronze snapshot

- Context — The official dataset is published as daily pickles. Databricks
  Free Edition restricts outbound internet access.
- Decision — Fetch the exact official Git commit locally, read the trusted
  pickles with pandas, and write one verified PyArrow Parquet snapshot. Use
  signed 64-bit integers for identifiers, time offsets, and labels, double
  precision for amounts, and timezone-naive microsecond timestamps for Spark.
- Decision — Manually stage the revision-named file in a managed Unity Catalog
  volume. Replace the complete managed Delta table in one operation and record
  the source Git revision in the table properties.
- Consequences — The full source can be reproduced from the pinned commit.
  Sequential reruns leave one complete snapshot and create Delta history.
  Cloud execution requires the uploaded file and Unity Catalog permissions.

## 003 — Training-window exploratory data analysis

- Context — EDA informs feature hypotheses before experimental design.
  Using future observations for that purpose would compromise evaluation.
- Decision — Pin the Bronze Delta version per run. Inspect the full snapshot
  for structure and date metadata, then restrict descriptive analysis to a
  provisional calendar-based training split. Define final windows and fraud
  label maturity during experimental design.
- Decision — Use all training rows for Spark aggregations. Collect grouped
  summaries and cap the transaction-level plotting samples by fraud class.
  Use transaction weights and population variances to decompose amount
  variability. Keep scenario codes confined to diagnostics.
- Consequences — The EDA describes simulated training activity and helps
  formulate features to evaluate under a separate point-in-time protocol.
