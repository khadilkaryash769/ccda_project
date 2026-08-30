#!/usr/bin/env python3
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("CCDA_Hb_to_Hive_Credit_Details")
    .enableHiveSupport()
    .getOrCreate()
)

DB_L1 = "ccda_l1"
DB_PROD = "ccda_prod"

print("CCDA Step 13 - Process credit details")

paid = spark.table(f"{DB_L1}.cc_paid").alias("p")
tx_type = spark.table(f"{DB_L1}.tx_type").alias("t")

result = (
    paid
    .join(tx_type, F.col("p.tx_type_id") == F.col("t.tx_type_id"), "left")
    .select(
        F.col("p.card_number").alias("card_number"),
        F.col("p.payment_id").alias("payment_id"),
        F.col("t.tx_type_name").alias("tx_type"),
        F.col("p.payment_mode").alias("payment_mode"),
        F.col("p.payment_date").alias("payment_date"),
        F.col("p.amount").cast("decimal(12,2)").alias("amount"),
        F.col("p.update_date").alias("update_date")
    )
)

result.write.mode("overwrite").format("parquet").saveAsTable(
    f"{DB_PROD}.credit_details_staging"
)

print(f"Credit details staging loaded: {result.count()} rows")
print("Credit details processing completed successfully.")
spark.stop()
