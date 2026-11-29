# Experiment log

No modeling experiments have been run.

For each experiment, record the hypothesis, Git commit, dataset revision,
execution environment, chronological split boundaries, label availability
assumption, baseline, configuration, random seeds, and MLflow run ID.
Report metrics with their evaluation window and relevant uncertainty.
Record the interpretation and any resulting decision.

## Task 003 — Exploratory data analysis

- Status — Databricks execution pending. The analysis has no modeling run.
- Research questions and hypotheses — See the [EDA report](eda-report.md).
- Input — `financial_risk.bronze.transactions`, ingested from upstream commit
  `6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a`. Record the Delta version and
  notebook code revision when run.
- Configuration — Rounded 70% and 85% calendar-day cut points, training only
  for descriptive analysis, Spark quantile accuracy 10,000, 60 histogram bins,
  and a cap of 5,000 sampled transactions per class with hash seed 20261129.
- Interpretation — Pending Databricks output. Final split boundaries and
  label availability assumptions remain open for experimental design.
