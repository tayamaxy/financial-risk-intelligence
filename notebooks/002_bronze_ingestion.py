# Databricks notebook source
# MAGIC %md
# MAGIC # Task 002 — Bronze transaction ingestion
# MAGIC Run **Initialize Unity Catalog**, then upload the local Parquet snapshot to
# MAGIC the volume root. Run **Ingest the snapshot** and **Verify Bronze** in order.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Unity Catalog

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()
if spark is None:
    raise RuntimeError("Connect this notebook to Databricks serverless compute.")

source_revision = "6e67dbd0a3bfe0d7ec33abc4bce5f37cd4ff0d6a"
volume_path = "/Volumes/financial_risk/bronze/raw_files"
parquet_path = f"{volume_path}/transactions-{source_revision[:12]}.parquet"
target_table = "financial_risk.bronze.transactions"

spark.sql("CREATE CATALOG IF NOT EXISTS financial_risk").collect()
spark.sql("CREATE SCHEMA IF NOT EXISTS financial_risk.bronze").collect()
spark.sql("CREATE VOLUME IF NOT EXISTS financial_risk.bronze.raw_files").collect()
print(f"Upload the Parquet snapshot to {parquet_path} before continuing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ingest the snapshot
# MAGIC Run after the pinned Parquet file is present in the volume.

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
expected_statistics = {
    "row_count": 1_754_155,
    "timestamp_min": "2018-04-01 00:00:31",
    "timestamp_max": "2018-09-30 23:59:57",
    "genuine": 1_739_474,
    "fraud": 14_681,
}


def verify_snapshot(transactions):
    if transactions.dtypes != expected_schema:
        raise ValueError(f"Unexpected transaction schema: {transactions.dtypes}")

    statistics = transactions.agg(
        F.count("*").alias("row_count"),
        F.min("TX_DATETIME").cast("string").alias("timestamp_min"),
        F.max("TX_DATETIME").cast("string").alias("timestamp_max"),
        F.count(F.when(F.col("TX_FRAUD") == 0, 1)).alias("genuine"),
        F.count(F.when(F.col("TX_FRAUD") == 1, 1)).alias("fraud"),
    ).first()
    if statistics.asDict() != expected_statistics:
        raise ValueError(f"Unexpected transaction statistics: {statistics.asDict()}")
    return statistics


staged_transactions = spark.read.parquet(parquet_path)
print(f"Staged snapshot verified: {verify_snapshot(staged_transactions)}")
staged_transactions.createOrReplaceTempView("fdh_transactions_snapshot")
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {target_table}
    USING DELTA
    TBLPROPERTIES ('source.git_revision' = '{source_revision}')
    AS SELECT * FROM fdh_transactions_snapshot
    """
).collect()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Bronze

# COMMAND ----------

bronze_transactions = spark.table(target_table)
bronze_statistics = verify_snapshot(bronze_transactions)
print(f"Bronze table verified: {target_table}")
print(bronze_statistics)
bronze_transactions.printSchema()
