# Databricks notebook source
# MAGIC %md
# MAGIC # Task 003 — Exploratory data analysis
# MAGIC Inspect the Bronze snapshot, then explore simulated transaction behavior
# MAGIC within the provisional training window. See `docs/eda-report.md` for setup
# MAGIC and the research questions. Run all cells top to bottom on Serverless.

# COMMAND ----------

import math
import platform
import sys
from pathlib import Path

import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

table = "financial_risk.bronze.transactions"
delta_version_override = None  # Set to a recorded version to reproduce a run.
expected_source_revision = "6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a"

# Set the absolute /Workspace/.../src path to the folder with financial_risk.
workspace_src = Path("/Workspace/REPLACE_WITH_PROJECT_PATH/src")
if not (workspace_src / "financial_risk" / "eda.py").is_file():
    raise FileNotFoundError(f"Set workspace_src to the source folder: {workspace_src}")
sys.path.insert(0, str(workspace_src))

from financial_risk.eda import chronological_boundaries, decompose_variance  # noqa: E402

spark = SparkSession.getActiveSession()
if spark is None:
    raise RuntimeError("Connect this notebook to Databricks serverless compute.")

latest_version = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
delta_version = (
    latest_version if delta_version_override is None else delta_version_override
)
bronze = spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(delta_version)}")
latest_source_revision = spark.sql(
    f"SHOW TBLPROPERTIES {table} ('source.git_revision')"
).first()["value"]
quantile_accuracy = 10_000
sample_seed = 20261129
sample_per_class = 5_000
histogram_bins = 60
print(
    {
        "table": table,
        "delta_version": delta_version,
        "expected_ingestion_source_revision": expected_source_revision,
        "current_table_source_revision": latest_source_revision,
        "python": platform.python_version(),
        "spark": spark.version,
        "pyspark": pyspark.__version__,
        "pandas": pd.__version__,
        "numpy": np.__version__,
        "matplotlib": matplotlib.__version__,
        "quantile_accuracy": quantile_accuracy,
        "sample_seed": sample_seed,
        "sample_per_class": sample_per_class,
        "histogram_bins": histogram_bins,
    }
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Full snapshot structure and data quality
# MAGIC Check identifiers, the expected label and scenario domains, timestamp
# MAGIC offsets from midnight on the first observed date, and finite nonnegative
# MAGIC amounts. NaN counts as missing and zero is a valid amount. The
# MAGIC fraud/scenario consistency check tests the schema convention across rows.
# MAGIC It yields a count of violations only. Resolve quality violations upstream
# MAGIC before running the statistical cells.

# COMMAND ----------

expected_schema = [
    ("TRANSACTION_ID", "bigint"),
    ("TX_DATETIME", "timestamp_ntz"),
    ("CUSTOMER_ID", "bigint"),
    ("TERMINAL_ID", "bigint"),
    ("TX_AMOUNT", "double"),
    ("TX_TIME_SECONDS", "bigint"),
    ("TX_TIME_DAYS", "bigint"),
    ("TX_FRAUD", "bigint"),
    ("TX_FRAUD_SCENARIO", "bigint"),
]
bronze.printSchema()
if bronze.dtypes != expected_schema:
    raise ValueError(f"Unexpected Bronze schema: {bronze.dtypes}")

structure = bronze.agg(
    F.count("*").alias("transactions"),
    F.min("TX_DATETIME").alias("first_timestamp"),
    F.max("TX_DATETIME").alias("last_timestamp"),
    F.count_distinct("TRANSACTION_ID").alias("distinct_transaction_ids"),
    F.count_distinct("CUSTOMER_ID").alias("unique_customers"),
    F.count_distinct("TERMINAL_ID").alias("unique_terminals"),
).first()
print(structure.asDict())
if structure["first_timestamp"] is None:
    raise ValueError("Bronze has no transaction timestamps.")

first_day = structure["first_timestamp"].date()
last_day = structure["last_timestamp"].date()
amount = F.col("TX_AMOUNT")
missing = {
    name: F.col(name).isNull() | F.isnan(name)
    if name == "TX_AMOUNT"
    else F.col(name).isNull()
    for name, _ in expected_schema
}
invalid = {
    "negative_transaction_id": F.col("TRANSACTION_ID") < 0,
    "negative_customer_id": F.col("CUSTOMER_ID") < 0,
    "negative_terminal_id": F.col("TERMINAL_ID") < 0,
    "negative_or_infinite_amount": (~F.isnan(amount))
    & ((amount < 0) | (amount == float("inf"))),
    "invalid_fraud_label": ~F.col("TX_FRAUD").isin(0, 1),
    "invalid_scenario_code": ~F.col("TX_FRAUD_SCENARIO").isin(0, 1, 2, 3),
    "inconsistent_fraud_and_scenario": (F.col("TX_FRAUD") == 0)
    != (F.col("TX_FRAUD_SCENARIO") == 0),
    "inconsistent_day_offset": F.col("TX_TIME_DAYS")
    != F.datediff(F.to_date("TX_DATETIME"), F.lit(first_day)),
    "inconsistent_second_offset": F.col("TX_TIME_SECONDS")
    != F.expr("timestampdiff(SECOND, simulation_start, TX_DATETIME)"),
}
quality = (
    bronze.withColumn("simulation_start", F.lit(first_day).cast("timestamp_ntz"))
    .agg(
        *(
            F.count_if(condition).alias(f"missing_{name}")
            for name, condition in missing.items()
        ),
        *(F.count_if(condition).alias(name) for name, condition in invalid.items()),
    )
    .first()
    .asDict()
)
duplicate_rows = (
    structure["transactions"]
    - quality["missing_TRANSACTION_ID"]
    - structure["distinct_transaction_ids"]
)
duplicate_ids = 0
if duplicate_rows:
    duplicate_ids = (
        bronze.where(F.col("TRANSACTION_ID").isNotNull())
        .groupBy("TRANSACTION_ID")
        .count()
        .where(F.col("count") > 1)
        .count()
    )
print(pd.Series(quality, name="affected_rows").to_string())
print({"duplicate_ids": duplicate_ids, "rows_beyond_first_per_id": duplicate_rows})
if duplicate_rows or any(quality.values()):
    raise ValueError("Resolve the Bronze quality violations above before continuing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Provisional chronological split
# MAGIC Cut the inclusive date span at rounded 70% and 85% calendar-day offsets,
# MAGIC leaving at least one calendar day per window.
# MAGIC Windows include the start date and exclude the end date. All descriptive
# MAGIC statistics and plots below use the training window. Final split boundaries,
# MAGIC label maturity, and any gaps belong to experimental design.

# COMMAND ----------

boundaries = chronological_boundaries(first_day, last_day)
splits = [
    (split, start, end, (end - start).days)
    for split, start, end in zip(
        ("train", "validation", "test"), boundaries[:-1], boundaries[1:], strict=True
    )
]
print(
    pd.DataFrame(splits, columns=["split", "start", "end_exclusive", "days"]).to_string(
        index=False
    )
)
_, train_start, train_end, train_days = splits[0]
training_calendar = pd.date_range(train_start, periods=train_days, name="tx_date")
training = bronze.where(
    (F.col("TX_DATETIME") >= F.lit(train_start).cast("timestamp_ntz"))
    & (F.col("TX_DATETIME") < F.lit(train_end).cast("timestamp_ntz"))
).withColumn("tx_date", F.to_date("TX_DATETIME"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Target distribution
# MAGIC Constant majority-class predictions score well on accuracy under strong
# MAGIC imbalance even though they provide no useful fraud ranking. Use Average
# MAGIC Precision as the initial ranking metric in later experiments.

# COMMAND ----------

fraud_labels = {0: "Legitimate", 1: "Fraud"}
target_counts = {
    row["TX_FRAUD"]: row["count"]
    for row in training.groupBy("TX_FRAUD").count().collect()
}
legitimate = target_counts.get(0, 0)
fraud = target_counts.get(1, 0)
training_rows = legitimate + fraud
print(
    {
        "legitimate": legitimate,
        "fraud": fraud,
        "fraud_prevalence": fraud / training_rows,
        "majority_to_minority_ratio": max(legitimate, fraud) / min(legitimate, fraud)
        if min(legitimate, fraud)
        else None,
        "majority_class_accuracy": max(legitimate, fraud) / training_rows,
    }
)
fig, ax = plt.subplots(figsize=(6, 3))
bars = ax.bar(list(fraud_labels.values()), [legitimate, fraud])
ax.bar_label(bars, fmt="{:,.0f}")
ax.margins(y=0.15)
ax.set(ylabel="Transactions", title="Training class distribution")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Transaction amounts
# MAGIC Variance and standard deviation use population definitions. Spark
# MAGIC quantiles are approximate at the reported accuracy setting, and Spark
# MAGIC kurtosis is excess kurtosis. Both histograms count every training row and
# MAGIC span the full observed support. Log1p compresses the right tail and
# MAGIC preserves zeros for visualization. No outliers are removed.
# MAGIC
# MAGIC Box plots and empirical cumulative distributions use up to the reported
# MAGIC sample cap per fraud class. Within each class, rank by a seeded hash of
# MAGIC the unique transaction ID, then ID as a tie-breaker. The per-class empirical
# MAGIC CDFs normalize separately, so their sizes do not encode class prevalence.

# COMMAND ----------

quantile_levels = [0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99]
amount_stats = (
    training.agg(
        F.avg(amount).alias("mean"),
        F.stddev_pop(amount).alias("standard_deviation"),
        F.var_pop(amount).alias("variance"),
        F.min(amount).alias("minimum"),
        F.max(amount).alias("maximum"),
        F.percentile_approx(amount, quantile_levels, quantile_accuracy).alias(
            "quantiles"
        ),
        F.skewness(amount).alias("skewness"),
        F.kurtosis(amount).alias("excess_kurtosis"),
    )
    .first()
    .asDict()
)
quantiles = amount_stats.pop("quantiles")
amount_stats["median"] = quantiles[3]
amount_stats["interquartile_range"] = quantiles[4] - quantiles[2]
print(pd.Series(amount_stats).to_string())
print(pd.Series(quantiles, index=quantile_levels, name="amount_quantile").to_string())

raw_upper = amount_stats["maximum"] or 1.0
log_upper = math.log1p(raw_upper)
histogram = (
    training.select(
        "TX_FRAUD",
        F.least(
            F.lit(histogram_bins - 1), F.floor(amount / raw_upper * histogram_bins)
        ).alias("raw_bin"),
        F.least(
            F.lit(histogram_bins - 1),
            F.floor(F.log1p(amount) / log_upper * histogram_bins),
        ).alias("log_bin"),
    )
    .groupBy("TX_FRAUD", "raw_bin", "log_bin")
    .count()
    .toPandas()
)
fig, axes = plt.subplots(2, 2, figsize=(12, 7), layout="constrained")
for column, (bin_name, upper, label) in enumerate(
    [
        ("raw_bin", raw_upper, "Transaction amount"),
        ("log_bin", log_upper, "log1p(transaction amount)"),
    ]
):
    edges = np.linspace(0, upper, histogram_bins + 1)
    overall = (
        histogram.groupby(bin_name)["count"]
        .sum()
        .reindex(range(histogram_bins), fill_value=0)
    )
    axes[0, column].stairs(overall, edges)
    axes[0, column].set(xlabel=label, ylabel="Transactions")
    for fraud_class, counts in histogram.groupby("TX_FRAUD"):
        bin_counts = (
            counts.groupby(bin_name)["count"]
            .sum()
            .reindex(range(histogram_bins), fill_value=0)
        )
        axes[1, column].stairs(
            bin_counts / bin_counts.sum(), edges, label=fraud_labels[fraud_class]
        )
    axes[1, column].set(xlabel=label, ylabel="Fraction within class")
    axes[1, column].legend()
fig.suptitle("Training transaction amount distributions")
plt.show()

sample_order = [
    F.xxhash64(F.lit(sample_seed), "TRANSACTION_ID"),
    F.col("TRANSACTION_ID"),
]
amount_sample = (
    training.where(F.col("TX_FRAUD") == 0)
    .orderBy(*sample_order)
    .limit(sample_per_class)
    .unionByName(
        training.where(F.col("TX_FRAUD") == 1)
        .orderBy(*sample_order)
        .limit(sample_per_class)
    )
    .select("TX_FRAUD", "TX_AMOUNT")
    .toPandas()
)
fig, axes = plt.subplots(1, 2, figsize=(11, 4), layout="constrained")
boxes, box_labels = [], []
for fraud_class, group in amount_sample.groupby("TX_FRAUD"):
    values = np.sort(np.log1p(group["TX_AMOUNT"].to_numpy()))
    label = f"{fraud_labels[fraud_class]} (n={len(values):,})"
    boxes.append(values)
    box_labels.append(label)
    axes[1].step(
        values, np.arange(1, len(values) + 1) / len(values), where="post", label=label
    )
axes[0].boxplot(boxes, tick_labels=box_labels, showfliers=True)
axes[0].set(ylabel="log1p(transaction amount)", title="Box plots by class")
axes[1].set(
    xlabel="log1p(transaction amount)", ylabel="Empirical cumulative probability"
)
axes[1].legend()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Temporal patterns
# MAGIC Use the simulator's recorded local clock and Monday through Sunday weeks.
# MAGIC Each prevalence is fraud count divided by transaction count in the bin.
# MAGIC Empty bins have zero volume and undefined prevalence and amount statistics.

# COMMAND ----------


def activity_by(*periods):
    return (
        training.groupBy(*periods)
        .agg(
            F.count("*").alias("transactions"),
            F.sum("TX_FRAUD").alias("fraud"),
            F.avg(amount).alias("mean"),
            F.percentile_approx(amount, [0.25, 0.50, 0.75], quantile_accuracy).alias(
                "quartiles"
            ),
        )
        .withColumn("fraud_prevalence", F.col("fraud") / F.col("transactions"))
    )


daily = activity_by("tx_date").toPandas()
daily["tx_date"] = pd.to_datetime(daily["tx_date"])
daily[["q1", "median", "q3"]] = pd.DataFrame(
    daily.pop("quartiles").tolist(), index=daily.index
)
daily = daily.set_index("tx_date").reindex(training_calendar)
daily[["transactions", "fraud"]] = (
    daily[["transactions", "fraud"]].fillna(0).astype(int)
)
print(daily.to_string())
fig, axes = plt.subplots(3, 1, figsize=(12, 8), sharex=True, layout="constrained")
axes[0].plot(daily.index, daily["transactions"])
axes[0].set(ylabel="Transactions")
axes[1].plot(daily.index, daily["fraud_prevalence"] * 100)
axes[1].set(ylabel="Fraud prevalence (%)")
axes[2].fill_between(
    daily.index, daily["q1"], daily["q3"], alpha=0.25, label="25th–75th percentile"
)
axes[2].plot(daily.index, daily["mean"], label="Mean")
axes[2].plot(daily.index, daily["median"], label="Median")
axes[2].set(xlabel="Transaction date", ylabel="Transaction amount")
axes[2].legend()
fig.suptitle("Daily training activity")
plt.show()

weekday_labels = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
fig, axes = plt.subplots(2, 2, figsize=(12, 6), layout="constrained")
for column, (key, expression, labels) in enumerate(
    [
        ("hour", F.hour("TX_DATETIME"), list(range(24))),
        ("weekday", F.pmod(F.dayofweek("TX_DATETIME") + 5, F.lit(7)), weekday_labels),
    ]
):
    activity = activity_by(expression.alias(key)).drop("quartiles", "mean").toPandas()
    activity = activity.set_index(key).reindex(range(len(labels)))
    activity[["transactions", "fraud"]] = (
        activity[["transactions", "fraud"]].fillna(0).astype(int)
    )
    activity.index = pd.Index(labels, name=key)
    print(activity.to_string())
    axes[0, column].bar(labels, activity["transactions"])
    axes[0, column].set(ylabel="Transactions")
    axes[1, column].bar(labels, activity["fraud_prevalence"] * 100)
    axes[1, column].set(ylabel="Fraud prevalence (%)")
axes[1, 0].set(xlabel="Hour of day")
axes[1, 1].set(xlabel="Day of week")
fig.suptitle("Training activity by hour and weekday")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customer and terminal behavior
# MAGIC Candidate segmentation measures include spending level and variability,
# MAGIC active days, transactions per active day, and terminal diversity. The
# MAGIC calendar-day frequency uses a common denominator across customers.
# MAGIC These profiles describe the full training window. Any eventual prediction
# MAGIC feature must recompute its inputs as of the prediction time.
# MAGIC
# MAGIC Histories represent low, middle and high volume ranks. Sort customers by
# MAGIC count and then customer ID. Select the rows at floor(p × (n − 1)) for
# MAGIC p = 0.10, 0.50, and 0.90. Plot their daily volumes and amounts.

# COMMAND ----------

customers = (
    training.groupBy("CUSTOMER_ID")
    .agg(
        F.count("*").alias("transactions"),
        F.avg(amount).alias("mean_amount"),
        F.percentile_approx(amount, 0.5, quantile_accuracy).alias("median_amount"),
        F.var_pop(amount).alias("amount_variance"),
        F.stddev_pop(amount).alias("amount_sd"),
        F.count_distinct("tx_date").alias("active_days"),
        F.count_distinct("TERMINAL_ID").alias("unique_terminals"),
    )
    .withColumn("transactions_per_calendar_day", F.col("transactions") / train_days)
    .withColumn(
        "transactions_per_active_day", F.col("transactions") / F.col("active_days")
    )
    .orderBy("transactions", "CUSTOMER_ID")
    .toPandas()
)
metric_labels = {
    "transactions": "Transactions per customer",
    "mean_amount": "Mean transaction amount",
    "median_amount": "Median transaction amount",
    "amount_sd": "Transaction amount population SD",
    "active_days": "Active days",
    "transactions_per_calendar_day": "Transactions per calendar day",
    "transactions_per_active_day": "Transactions per active day",
    "unique_terminals": "Unique terminals per customer",
}
print(customers[list(metric_labels)].describe().T.to_string())
fig, axes = plt.subplots(2, 4, figsize=(15, 7), layout="constrained")
for ax, (metric, label) in zip(axes.flat, metric_labels.items(), strict=True):
    ax.hist(customers[metric], bins=30)
    ax.set(xlabel=label, ylabel="Customers")
fig.suptitle("Training customer profiles")
plt.show()

terminal_counts = training.groupBy("TERMINAL_ID").count().toPandas()["count"]
print(terminal_counts.describe().rename("transactions_per_terminal").to_string())
fig, ax = plt.subplots(figsize=(7, 4), layout="constrained")
ax.hist(np.log1p(terminal_counts), bins=40)
ax.set(
    xlabel="log1p(transactions per terminal)",
    ylabel="Terminals",
    title="Training terminal volume",
)
plt.show()

ranks = {
    percentile: int(
        customers.iloc[math.floor(percentile * (len(customers) - 1))]["CUSTOMER_ID"]
    )
    for percentile in (0.10, 0.50, 0.90)
}
print(pd.Series(ranks, name="selected_customer_id").to_string())
history = (
    training.where(F.col("CUSTOMER_ID").isin(list(ranks.values())))
    .groupBy("CUSTOMER_ID", "tx_date")
    .agg(F.count("*").alias("transactions"), F.avg(amount).alias("mean"))
    .toPandas()
)
history["tx_date"] = pd.to_datetime(history["tx_date"])
fig, axes = plt.subplots(2, 1, figsize=(12, 6), sharex=True, layout="constrained")
for percentile, customer_id in ranks.items():
    profile = (
        history[history["CUSTOMER_ID"] == customer_id]
        .set_index("tx_date")
        .reindex(training_calendar)
    )
    label = f"{percentile:.0%} rank · customer {customer_id}"
    axes[0].plot(profile.index, profile["transactions"].fillna(0), label=label)
    axes[1].plot(profile.index, profile["mean"], marker=".", markersize=3, label=label)
axes[0].set(ylabel="Transactions")
axes[0].legend()
axes[1].set(xlabel="Transaction date", ylabel="Daily mean amount")
fig.suptitle("Representative training customer histories")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regression suitability
# MAGIC For customer $c$ with $n_c$ transactions and $N$ training transactions
# MAGIC overall, the empirical weight is $w_c=n_c/N$. With amount $X$ and
# MAGIC customer $C$, the population identity is
# MAGIC
# MAGIC $$
# MAGIC \operatorname{Var}(X)
# MAGIC = \sum_c w_c\,\operatorname{Var}(X\mid C=c)
# MAGIC + \sum_c w_c\,(\mu_c-\mu)^2,
# MAGIC \qquad \mu=\sum_c w_c\mu_c.
# MAGIC $$
# MAGIC
# MAGIC A singleton contributes zero within-customer variance. The between-customer
# MAGIC share measures descriptive differences within this training window.
# MAGIC Assess predictive value separately using earlier transactions and held-out
# MAGIC future amounts under the eventual experimental protocol.

# COMMAND ----------

components = decompose_variance(
    customers[["transactions", "mean_amount", "amount_variance"]].itertuples(
        index=False, name=None
    )
)
total_variance = amount_stats["variance"]
reconstructed_variance = components.within_customer + components.between_customer
print(
    {
        "total_population_variance": total_variance,
        "within_customer_component": components.within_customer,
        "between_customer_component": components.between_customer,
        "between_customer_share": components.between_customer_share,
        "closure_difference": total_variance - reconstructed_variance,
    }
)
if not math.isclose(total_variance, reconstructed_variance, rel_tol=1e-9, abs_tol=1e-9):
    raise ValueError("The weighted variance components do not sum to the total.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Simulated fraud scenario diagnostics
# MAGIC Use `TX_FRAUD_SCENARIO` only to investigate the simulator's final labels.
# MAGIC Scenario 0 provides a legitimate reference. The documented rules flag
# MAGIC amounts above 220, mark activity at compromised terminals, and multiply
# MAGIC selected compromised-customer amounts by five. Later rules can overwrite
# MAGIC earlier scenario codes, so an amount above 220 can occur under other codes.
# MAGIC Unusual spending relative to customer history and clusters of terminal
# MAGIC activity are candidate signals whose usefulness needs separate validation.
# MAGIC The simulator's thresholds, multipliers and compromise schedules describe
# MAGIC its construction. Exclude the scenario identifier from every model input.
# MAGIC [Fraud Detection Handbook simulator](https://fraud-detection-handbook.github.io/fraud-detection-handbook/Chapter_3_GettingStarted/SimulatedDataset.html)

# COMMAND ----------

scenario_labels = {
    0: "Legitimate",
    1: "Amount rule",
    2: "Compromised terminal",
    3: "Compromised customer",
}
scenarios = (
    training.groupBy("TX_FRAUD_SCENARIO")
    .agg(
        F.count("*").alias("transactions"),
        F.avg(amount).alias("mean_amount"),
        F.percentile_approx(amount, [0.25, 0.50, 0.75], quantile_accuracy).alias(
            "amount_quartiles"
        ),
        F.count_if(amount > 220).alias("amounts_above_220"),
        F.count_distinct("CUSTOMER_ID").alias("customers"),
        F.count_distinct("TERMINAL_ID").alias("terminals"),
    )
    .orderBy("TX_FRAUD_SCENARIO")
    .toPandas()
)
scenarios["scenario"] = scenarios["TX_FRAUD_SCENARIO"].map(scenario_labels)
scenarios["share_of_fraud"] = (
    scenarios["transactions"].where(scenarios["TX_FRAUD_SCENARIO"] > 0) / fraud
)
scenarios["fraction_above_220"] = (
    scenarios.pop("amounts_above_220") / scenarios["transactions"]
)
print(scenarios.to_string(index=False))

scenario_daily = (
    training.where(F.col("TX_FRAUD") == 1)
    .groupBy("tx_date", "TX_FRAUD_SCENARIO")
    .count()
    .toPandas()
)
scenario_daily["tx_date"] = pd.to_datetime(scenario_daily["tx_date"])
scenario_daily = (
    scenario_daily.pivot(index="tx_date", columns="TX_FRAUD_SCENARIO", values="count")
    .reindex(index=training_calendar, columns=[1, 2, 3])
    .fillna(0)
    .rename(columns=scenario_labels)
)
ax = scenario_daily.plot(
    figsize=(12, 4), title="Daily training fraud counts by simulator scenario"
)
ax.set(xlabel="Transaction date", ylabel="Fraud transactions")
plt.tight_layout()
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preliminary leakage assessment
# MAGIC - **Fraud classification target** is the eventual `TX_FRAUD` label.
# MAGIC   At authorization, the current amount, event timestamp, and customer
# MAGIC   and terminal identifiers can be assumed observable for this exercise.
# MAGIC   The transaction ID is a join key. Raw IDs and simulation offsets can
# MAGIC   encode generator order or identity and need separate justification.
# MAGIC - **Pre-transaction regression target** is the next observed `TX_AMOUNT`.
# MAGIC   Use past amounts and context known at the forecast cutoff. If the task
# MAGIC   becomes an expected-amount estimate at authorization, decide which
# MAGIC   non-amount event context is known and use the observed amount only
# MAGIC   afterward to compute a residual for fraud assessment.
# MAGIC - **Direct leakage** includes the current fraud label, scenario identifier,
# MAGIC   and any derivative of either. For amount regression the realized amount
# MAGIC   and any of its transforms are target information.
# MAGIC - **Temporal leakage** includes using future events, full-window customer
# MAGIC   or terminal profiles, or later-split data to build historical features.
# MAGIC   Aggregate only eligible events strictly before scoring. Define ordering
# MAGIC   for tied timestamps from observed ordering information if available.
# MAGIC - **Label delay** is unspecified by the Bronze schema. Define a delay and
# MAGIC   evaluation maturity cutoff during experimental design. Use historical
# MAGIC   labels only when available at the scoring cutoff, and ensure training
# MAGIC   targets are available at fit time. Define any required split gaps then.
# MAGIC - **Simulator shortcuts** include reproducing the fixed amount rule,
# MAGIC   compromise schedules, or ordering encoded in source identifiers. Treat
# MAGIC   apparent associations as simulation evidence and validate them separately.
