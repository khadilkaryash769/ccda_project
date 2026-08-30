#!/usr/bin/env python3
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("CCDA_Delta_Processing")
    .enableHiveSupport()
    .getOrCreate()
)

# PDF says to copy new delta data into HDFS/S3 at /data before running this script.
DATA_ROOT = "/data"
DB_L1 = "ccda_l1"
DB_PROD = "ccda_prod"

print("CCDA Step 15 - Process new delta data")
print(f"Reading delta data from {DATA_ROOT}")

def read_csv(path):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )

# Expected delta folders: /data/card, /data/credit, /data/debit, /data/caddress
# The script only processes folders that exist.
def exists(path):
    try:
        return bool(spark._jvm.org.apache.hadoop.fs.FileSystem
                    .get(spark.sparkContext._jsc.hadoopConfiguration())
                    .exists(spark._jvm.org.apache.hadoop.fs.Path(path)))
    except Exception:
        return False

if exists(f"{DATA_ROOT}/card"):
    card_delta = read_csv(f"{DATA_ROOT}/card")
    print(f"Card delta rows: {card_delta.count()}")

if exists(f"{DATA_ROOT}/debit"):
    debit_delta = read_csv(f"{DATA_ROOT}/debit")
    print(f"Debit delta rows: {debit_delta.count()}")

if exists(f"{DATA_ROOT}/credit"):
    credit_delta = read_csv(f"{DATA_ROOT}/credit")
    print(f"Credit delta rows: {credit_delta.count()}")

if exists(f"{DATA_ROOT}/caddress"):
    address_delta = read_csv(f"{DATA_ROOT}/caddress")
    print(f"Address delta rows: {address_delta.count()}")

print("Delta input scan completed.")
print("Use the transformation/deduplication flow to load cleaned records into the staging tables.")
spark.stop()
