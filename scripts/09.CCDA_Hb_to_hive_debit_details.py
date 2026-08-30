#!/usr/bin/env python3
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("CCDA_Hb_to_Hive_Debit_Details")
    .enableHiveSupport()
    .getOrCreate()
)

DB_L1 = "ccda_l1"
DB_PROD = "ccda_prod"

print("CCDA Step 13 - Process debit details")

debit = spark.table(f"{DB_L1}.cc_debit").alias("d")
tx_type = spark.table(f"{DB_L1}.tx_type").alias("t")

result = (
    debit
    .join(tx_type, F.col("d.tx_type_id") == F.col("t.tx_type_id"), "left")
    .select(
        F.col("d.card_number").alias("card_number"),
        F.col("d.transaction_id").alias("tx_id"),
        F.col("t.tx_type_name").alias("tx_type"),
        F.col("t.tx_category").alias("tx_category"),
        F.col("d.transaction_date").alias("tx_datetime"),
        F.col("d.amount").cast("decimal(12,2)").alias("amount"),
        F.col("d.merchant_name").alias("merchant_name"),
        F.col("d.update_date").alias("load_datetime")
    )
)

result.write.mode("overwrite").format("parquet").saveAsTable(
    f"{DB_PROD}.debit_details_staging"
)

print(f"Debit details staging loaded: {result.count()} rows")
print("Debit details processing completed successfully.")
spark.stop()
