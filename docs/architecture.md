# Architecture

## Repository foundation

The `financial_risk` package lives under `src/`, and tests exercise the
installed package. GitHub holds the versioned source. Local development and
Databricks Free Edition both target Python 3.12. See the
[README](../README.md#github-and-databricks-workflow) for synchronization.

## Planned system

| Stage | Responsibility |
| --- | --- |
| Data preparation | Validate the transaction schema, identifiers, timestamps, and labels before building datasets for experiments. |
| Feature engineering | Compute customer and terminal history as of each prediction time. Include label-derived history only after the labels would be available. |
| Modeling | Compare supervised fraud baselines. Evaluate whether expected amount regression improves fraud ranking. Explore anomaly detection and customer segmentation. |
| Evaluation | Use chronological splits and Average Precision for initial fraud ranking. Compare performance across time and assess uncertainty, business cost, and explanations. |
| Model lifecycle | Track the first training run in MLflow, then develop model versioning, batch inference, and monitoring. |
| Applications | Explore a tool-calling ML engineering agent and a dashboard for reviewing risk and model performance. |

Reusable logic belongs in the package. Notebooks will call that logic for
exploration, experiments, and visualization. Record architectural choices in
the [decision log](decision-log.md) as implementation advances.
