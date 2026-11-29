# Financial Risk Intelligence coding instructions

## Engineering

- Use English in code, comments, documentation, notebooks, and commit messages.
- Use established machine learning libraries for standard algorithms.
- Keep reusable logic in Python modules. Use notebooks for exploration,
  experimentation, and visualization.
- Prefer simple, modular, maintainable, testable implementations. Avoid
  unnecessary abstractions, dependencies, and infrastructure.
- Support Python 3.12 locally and on Databricks where applicable. Use the
  existing local `.venv` when available.
- Never commit credentials, raw datasets, virtual environments, or large model
  artifacts.
- Run `python -m pytest`, `ruff check .`, and `ruff format --check .` for
  applicable changes and report actual results.

## Machine learning

- Prevent temporal and target leakage. Build point-in-time features using
  information available at prediction time.
- Use chronological splits. Fit preprocessing transformations only on the
  appropriate training data for each split.
- Account for delayed fraud label availability when constructing features,
  training models, and evaluating predictions.
- Exclude fraud scenario identifiers from model inputs.
- Establish meaningful baselines before introducing complex models.
- Record reproducible experiment configurations, including data versions,
  split boundaries, parameters, and random seeds where applicable.
- Use Average Precision as the initial primary fraud classification ranking
  metric. Start MLflow tracking with the first model training experiment.
- Never fabricate metrics, experimental results, or execution outcomes.
  Clearly label assumptions, describe simulated data as such, and report
  observed results with their evaluation context.

## Agent-assisted development

- The human developer owns business problem formulation, mathematical
  reasoning, architectural decisions, model and metric selection,
  experimental design, code review and validation, and interpretation of
  experimental results.
- The coding agent assists with implementation, testing, debugging,
  refactoring, documentation, and experiment automation.
- Treat AI-generated code as an implementation proposal that needs review
  and validation.
- Record meaningful examples in `docs/agent-development-log.md`, including
  generated implementations, detected issues, validation, and corrections.
- Maintain `docs/decision-log.md` and `docs/experiment-log.md`.
- Avoid unnecessary approval checkpoints. Surface major architectural or
  methodological decisions for the human developer to make.
