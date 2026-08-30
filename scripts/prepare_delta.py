#!/usr/bin/env python3

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CCDA_Prepare_Delta")
    .enableHiveSupport()
    .getOrCreate()
)

DB = "ccda_prod"

print("Preparing delta data from existing Hive tables...")

card = spark.table(f"{DB}.card_details")
debit = spark.table(f"{DB}.debit_details")
credit = spark.table(f"{DB}.credit_details")

card.coalesce(1).write.mode("overwrite").option("header", "true").parquet("hdfs:///data/card")
debit.coalesce(1).write.mode("overwrite").option("header", "true").parquet("hdfs:///data/debit")
credit.coalesce(1).write.mode("overwrite").option("header", "true").parquet("hdfs:///data/credit")

print("CARD DELTA CREATED")
print("DEBIT DELTA CREATED")
print("CREDIT DELTA CREATED")
print("Delta preparation completed successfully.")

spark.stop()
