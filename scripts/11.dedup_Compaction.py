#!/usr/bin/env python3

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


spark = (
    SparkSession.builder
    .appName("CCDA_Dedup_Compaction")
    .enableHiveSupport()
    .getOrCreate()
)

DB = "ccda_prod"

print("CCDA Step 14 - Remove duplicate data")


# ============================================================
# CARD DETAILS
# ============================================================

print("Processing card details...")

card_base = spark.table(f"{DB}.card_details")
card_stage = spark.table(f"{DB}.card_details_staging")

card_all = card_base.unionByName(
    card_stage,
    allowMissingColumns=True
)

w_card = (
    Window
    .partitionBy("card_number")
    .orderBy(F.col("update_date").desc_nulls_last())
)

card_clean = (
    card_all
    .withColumn("_rn", F.row_number().over(w_card))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .dropDuplicates()
)

# Write to temporary table first
spark.sql(f"DROP TABLE IF EXISTS {DB}.card_details_tmp")

card_clean.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable(f"{DB}.card_details_tmp")

# Replace original table
spark.sql(f"DROP TABLE {DB}.card_details")

spark.sql(
    f"ALTER TABLE {DB}.card_details_tmp "
    f"RENAME TO {DB}.card_details"
)

print(f"Card details processed: {card_clean.count()} rows")


# ============================================================
# DEBIT DETAILS
# ============================================================

print("Processing debit details...")

debit_base = spark.table(f"{DB}.debit_details")
debit_stage = spark.table(f"{DB}.debit_details_staging")

debit_all = debit_base.unionByName(
    debit_stage,
    allowMissingColumns=True
)

w_debit = (
    Window
    .partitionBy("tx_id")
    .orderBy(F.col("load_datetime").desc_nulls_last())
)

debit_clean = (
    debit_all
    .withColumn("_rn", F.row_number().over(w_debit))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .dropDuplicates()
)

# Write to temporary table first
spark.sql(f"DROP TABLE IF EXISTS {DB}.debit_details_tmp")

debit_clean.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable(f"{DB}.debit_details_tmp")

# Replace original table
spark.sql(f"DROP TABLE {DB}.debit_details")

spark.sql(
    f"ALTER TABLE {DB}.debit_details_tmp "
    f"RENAME TO {DB}.debit_details"
)

print(f"Debit details processed: {debit_clean.count()} rows")


# ============================================================
# CREDIT DETAILS
# ============================================================

print("Processing credit details...")

credit_base = spark.table(f"{DB}.credit_details")
credit_stage = spark.table(f"{DB}.credit_details_staging")

credit_all = credit_base.unionByName(
    credit_stage,
    allowMissingColumns=True
)

w_credit = (
    Window
    .partitionBy("payment_id")
    .orderBy(F.col("update_date").desc_nulls_last())
)

credit_clean = (
    credit_all
    .withColumn("_rn", F.row_number().over(w_credit))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .dropDuplicates()
)

# Write to temporary table first
spark.sql(f"DROP TABLE IF EXISTS {DB}.credit_details_tmp")

credit_clean.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable(f"{DB}.credit_details_tmp")

# Replace original table
spark.sql(f"DROP TABLE {DB}.credit_details")

spark.sql(
    f"ALTER TABLE {DB}.credit_details_tmp "
    f"RENAME TO {DB}.credit_details"
)

print(f"Credit details processed: {credit_clean.count()} rows")


# ============================================================
# CLEAR STAGING TABLES
# ============================================================

print("Clearing staging tables...")

spark.sql(f"TRUNCATE TABLE {DB}.card_details_staging")
spark.sql(f"TRUNCATE TABLE {DB}.debit_details_staging")
spark.sql(f"TRUNCATE TABLE {DB}.credit_details_staging")


print("Deduplication and compaction completed successfully.")

spark.stop()
