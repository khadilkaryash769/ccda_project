#!/usr/bin/env python3

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window


# ============================================================
# CCDA STEP 15 - DELTA PROCESSING
# ============================================================

spark = (
    SparkSession.builder
    .appName("CCDA_Delta_Processing")
    .enableHiveSupport()
    .getOrCreate()
)

DB = "ccda_prod"

print("=" * 70)
print("CCDA STEP 15 - DELTA PROCESSING")
print("=" * 70)


# ============================================================
# CARD
# ============================================================

print("\nReading CARD base table...")

card_base = spark.table(f"{DB}.card_details")

print("Reading CARD staging table...")

card_stage = spark.table(f"{DB}.card_details_staging")

print("Card base records   :", card_base.count())
print("Card staging records:", card_stage.count())

print("Merging CARD base + staging...")

card_all = card_base.unionByName(
    card_stage,
    allowMissingColumns=True
)

if "card_number" in card_all.columns:

    if "update_date" in card_all.columns:

        w_card = (
            Window
            .partitionBy("card_number")
            .orderBy(
                F.col("update_date").desc_nulls_last()
            )
        )

        card_clean = (
            card_all
            .withColumn("_rn", F.row_number().over(w_card))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

    else:

        card_clean = card_all.dropDuplicates(["card_number"])

else:

    print("WARNING: card_number column not found.")
    card_clean = card_all.dropDuplicates()


# Materialize result BEFORE overwriting source table
card_clean = card_clean.cache()

card_count = card_clean.count()

print("Clean CARD records:", card_count)

print("Writing cleaned CARD data to base table...")

card_clean.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable(f"{DB}.card_details")

card_clean.unpersist()

print("CARD processing completed successfully.")


# ============================================================
# DEBIT
# ============================================================

print("\nReading DEBIT base table...")

debit_base = spark.table(f"{DB}.debit_details")

print("Reading DEBIT staging table...")

debit_stage = spark.table(f"{DB}.debit_details_staging")

print("Debit base records   :", debit_base.count())
print("Debit staging records:", debit_stage.count())

print("Merging DEBIT base + staging...")

debit_all = debit_base.unionByName(
    debit_stage,
    allowMissingColumns=True
)

if "tx_id" in debit_all.columns:

    if "load_datetime" in debit_all.columns:

        w_debit = (
            Window
            .partitionBy("tx_id")
            .orderBy(
                F.col("load_datetime").desc_nulls_last()
            )
        )

        debit_clean = (
            debit_all
            .withColumn("_rn", F.row_number().over(w_debit))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

    elif "update_date" in debit_all.columns:

        w_debit = (
            Window
            .partitionBy("tx_id")
            .orderBy(
                F.col("update_date").desc_nulls_last()
            )
        )

        debit_clean = (
            debit_all
            .withColumn("_rn", F.row_number().over(w_debit))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

    else:

        debit_clean = debit_all.dropDuplicates(["tx_id"])

else:

    print("WARNING: tx_id column not found.")
    debit_clean = debit_all.dropDuplicates()


# Materialize before overwrite
debit_clean = debit_clean.cache()

debit_count = debit_clean.count()

print("Clean DEBIT records:", debit_count)

print("Writing cleaned DEBIT data to base table...")

debit_clean.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable(f"{DB}.debit_details")

debit_clean.unpersist()

print("DEBIT processing completed successfully.")


# ============================================================
# CREDIT
# ============================================================

print("\nReading CREDIT base table...")

credit_base = spark.table(f"{DB}.credit_details")

print("Reading CREDIT staging table...")

credit_stage = spark.table(f"{DB}.credit_details_staging")

print("Credit base records   :", credit_base.count())
print("Credit staging records:", credit_stage.count())

print("Merging CREDIT base + staging...")

credit_all = credit_base.unionByName(
    credit_stage,
    allowMissingColumns=True
)

if "payment_id" in credit_all.columns:

    if "update_date" in credit_all.columns:

        w_credit = (
            Window
            .partitionBy("payment_id")
            .orderBy(
                F.col("update_date").desc_nulls_last()
            )
        )

        credit_clean = (
            credit_all
            .withColumn("_rn", F.row_number().over(w_credit))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

    elif "load_datetime" in credit_all.columns:

        w_credit = (
            Window
            .partitionBy("payment_id")
            .orderBy(
                F.col("load_datetime").desc_nulls_last()
            )
        )

        credit_clean = (
            credit_all
            .withColumn("_rn", F.row_number().over(w_credit))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

    else:

        credit_clean = credit_all.dropDuplicates(["payment_id"])

else:

    print("WARNING: payment_id column not found.")
    credit_clean = credit_all.dropDuplicates()


# Materialize before overwrite
credit_clean = credit_clean.cache()

credit_count = credit_clean.count()

print("Clean CREDIT records:", credit_count)

print("Writing cleaned CREDIT data to base table...")

credit_clean.write \
    .mode("overwrite") \
    .format("parquet") \
    .saveAsTable(f"{DB}.credit_details")

credit_clean.unpersist()

print("CREDIT processing completed successfully.")


# ============================================================
# FINAL
# ============================================================

print("\n" + "=" * 70)
print("CCDA STEP 15 - DELTA PROCESSING COMPLETED SUCCESSFULLY")
print("=" * 70)

print("Updated tables:")
print(f"  {DB}.card_details")
print(f"  {DB}.debit_details")
print(f"  {DB}.credit_details")

print("=" * 70)

spark.stop()
