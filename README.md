# Financial Risk Intelligence

Financial Risk Intelligence is a machine learning engineering portfolio project for
monitoring simulated financial transactions and evaluating fraud detection methods.
It focuses on mathematical reasoning, reproducible experiments, and the engineering
needed to take a model from a baseline to monitored batch inference.

## Roadmap

1. Validate transaction data and build point-in-time features.
2. Establish supervised fraud classification baselines using chronological splits
   and account for delayed fraud labels. Evaluate whether expected transaction
   amount regression adds value to fraud detection.
3. Explore anomaly detection and customer segmentation. Compare models
   statistically, evaluate business costs, and explain model predictions.
4. Track experiments in MLflow from the first training run, then develop model
   lifecycle management, batch inference, and monitoring.
5. Explore a tool-calling ML engineering agent and a financial risk dashboard.

The repository includes local dataset acquisition, Databricks Bronze
ingestion, and a training-window EDA notebook. See the
[architecture](docs/architecture.md), [dataset runbook](docs/dataset.md), and
[EDA report and Databricks run instructions](docs/eda-report.md).

## Technology stack

| Area | Tools |
| --- | --- |
| Local development | macOS, Python 3.12.6, pytest, Ruff, Codex Desktop |
| Cloud execution | Databricks Free Edition, Python 3.12.3 |
| Version control | Git and GitHub |
| Modeling and tracking (planned) | Established Python ML libraries and MLflow |
| Data source | Fraud Detection Handbook simulated transactions |

## Local development

From the repository root, activate the existing `.venv`. If it is absent,
create it with `python3.12 -m venv .venv` first.

```sh
source .venv/bin/activate
python --version
python -m pip install -e '.[dev]'
python -m pytest
ruff check .
ruff format --check .
```

Develop reusable logic in `src/financial_risk/` and use notebooks for
exploration, experiments, and visualization. Keep tests under `tests/`.
Review changes and run local checks before committing.

## GitHub and Databricks workflow

1. Connect GitHub credentials in Databricks and create a Git folder from the
   project's GitHub repository URL. Keep credentials in the platform's Git
   integration settings. [Databricks Git integration guide](https://docs.databricks.com/aws/en/repos/repos-setup)
2. After reviewing and testing a local change, commit and push it to a GitHub
   branch. In the Databricks Git folder, select that branch and use **Pull**.
   Check the branch history to confirm the commit before running an experiment.
   [Databricks Git folder operations](https://docs.databricks.com/aws/en/repos/git-operations-with-repos)
3. For changes authored in Databricks, review the diff, commit and push from
   the Git folder, then pull the branch into the local clone. Save or commit
   pending edits before switching branches or pulling.
4. Record the Git commit and runtime with each training run. Keep dataset
   files, credentials, and generated model artifacts outside Git.

## Project records

- [Architectural decisions](docs/decision-log.md)
- [Experiments](docs/experiment-log.md)
- [Agent-assisted development](docs/agent-development-log.md)
