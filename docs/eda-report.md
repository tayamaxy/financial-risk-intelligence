# Task 003 — Transaction EDA

**Status:** Databricks execution and empirical findings are pending. The analysis
uses simulated Fraud Detection Handbook transactions from
`financial_risk.bronze.transactions` at a recorded Delta version.

## Research questions and hypotheses

| Question | Hypothesis to check in the training window |
| --- | --- |
| How imbalanced is the fraud label? | Fraud is rare enough for a constant legitimate prediction to achieve high accuracy. |
| How do amounts vary within and across fraud classes? | Amounts are right-skewed, and fraud amounts differ from legitimate amounts partly because the simulator injects amount rules. |
| Does activity vary with time? | Volume and prevalence vary across days and hours. Inspect counts alongside prevalence because small denominators can make rates unstable. |
| Do customers and terminals show different activity patterns? | Spending level, spending variability, activity frequency, and terminal diversity vary across customers and may describe different behaviors. |
| Is there a basis for investigating expected transaction amount? | Differences between customer means explain some training-set amount variance. The weighted decomposition describes that window. Predictive value requires a separate chronological experiment. |
| What patterns trace back to each scenario? | Amount, customer and terminal summaries will reflect the simulator's rules and their overlap. Customer-relative deviations and recent terminal activity warrant separate evaluation as potential signals. |

These are descriptive research questions. Associations and differences in the
figures do not establish causal effects or transfer to real transactions.
[Fraud Detection Handbook simulator](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html)

## Analysis design

- Inspect the full snapshot for schema, structural quality and calendar
  coverage. Derive the three half-open windows by cutting the inclusive calendar
  span at rounded 70% and 85% offsets while keeping at least one day per window.
  The table below shows expected windows for the dates recorded by ingestion.
  The notebook calculates them from the selected Delta version. Only training
  rows feed the statistical cells.
- Aggregate training rows in Spark. Use approximate Spark quantiles with
  accuracy 10,000 and population variance and standard deviation. Keep all
  amounts, including extremes. Histograms use the full training window with 60
  bins. Log1p compresses the right tail to show the bulk more clearly. Per-class
  box plots and empirical CDFs use at most 5,000 rows per class, ranked by
  transaction ID hash with seed 20261129 and transaction ID as the tie-breaker.
- Weight customer variance and squared deviations of customer means by each
  customer's share of training transactions. Check that their sum agrees
  with independently calculated population variance.

| Window | First day, inclusive | End day, exclusive | Calendar days |
| --- | --- | --- | ---: |
| Train | 2018-04-01 | 2018-08-07 | 128 |
| Validation | 2018-08-07 | 2018-09-04 | 28 |
| Test | 2018-09-04 | 2018-10-01 | 27 |

## Preliminary leakage assessment

| Item | Treatment in subsequent design |
| --- | --- |
| Fraud classification | Predict the eventual `TX_FRAUD` label. At authorization, assume the amount, event time, and customer and terminal identifiers are available. Confirm the prediction point during experimental design. |
| Amount regression | Predict the next observed `TX_AMOUNT` using information already available at the forecast cutoff. For an authorization-time expected-amount task, define which current non-amount fields are available and use the observed amount afterward to calculate a residual. |
| Direct target leakage | Exclude fraud labels and scenario codes for the scored event from model inputs. For regression, exclude the realized amount and its transforms. Keep scenario codes for diagnostics only. |
| Historical aggregations | Use only prior events observable at the scoring cutoff. Define timestamp tie handling and exclude the current row. The EDA's full-window profiles include later observations relative to any earlier score. |
| Delayed labels and splits | Bronze supplies eventual labels without label availability timestamps. Set the delay assumption, final split boundaries, label maturity cutoffs, and any time gaps in experimental design. Historical label features require labels available by scoring time. Training labels must be available by fitting time and evaluation labels must be mature at assessment. |
| Simulator shortcuts | Treat the fixed threshold, amount multiplier and compromise rules as facts about the generator. Audit raw IDs and elapsed offsets for simulator order and memorization. Evaluate any potentially generalizable behavior separately. |

## Run in Databricks Free Edition

1. Confirm that **Verify Bronze** succeeds in
   [Task 002](dataset.md#upload-and-ingest-in-databricks-free-edition). The
   notebook account needs `USE CATALOG` on `financial_risk`,
   `USE SCHEMA` on `financial_risk.bronze`, and `SELECT` on the table.
2. In **Workspace**, create a project folder with subfolders `notebooks`
   and `src/financial_risk`. Under `notebooks`, choose **Import** and upload
   [003_exploratory_data_analysis.py](../notebooks/003_exploratory_data_analysis.py)
   as a source notebook. Under `src/financial_risk`, use **Import** to upload
   [eda.py](../src/financial_risk/eda.py) and
   [__init__.py](../src/financial_risk/__init__.py) as Python workspace files.
   With an existing Databricks Git folder containing these files, use its
   existing directory layout. [Workspace file import](https://docs.databricks.com/aws/en/files/workspace-basics)
3. Open the notebook and connect to **Serverless**. In the **Environment**
   panel, select **Standard** with environment version **4** for Python 3.12
   and the bundled PySpark client, NumPy, pandas, and Matplotlib.
   [Serverless environment 4](https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/four)
4. In the setup cell, set `workspace_src` to the absolute path to the
   project's `src` folder, for example
   `Path("/Workspace/Users/name@example.com/financial-risk-intelligence/src")`.
   Keep `delta_version_override = None` for the latest Bronze version or set
   it to a recorded retained version to reproduce a prior run. The current
   table source revision is reported as current metadata. For a historical
   version, use that version's ingestion record to establish source provenance.
5. Select **Run all**. If the quality gate raises an error, review the printed
   violations and repair the Bronze snapshot before proceeding. On success,
   record the notebook code revision, source revision, Delta version, runtime
   versions, printed split and settings, and variance closure check in the
   [experiment log](experiment-log.md). Review the training output and add
   supported findings here with their time window and denominators.

## Findings

Pending Databricks execution and review.
