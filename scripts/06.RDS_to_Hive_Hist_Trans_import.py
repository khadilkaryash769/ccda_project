#!/usr/bin/env python3
"""
CCDA Step 10 - Import historical transaction/payment data from PostgreSQL RDS into Hive L1.

Before running, replace the four RDS_* placeholders below.
"""
from pyspark.sql import SparkSession

RDS_HOST = "ccda-postgres.cxksewace8ts.ap-south-1.rds.amazonaws.com"
RDS_PORT = "5432"
RDS_DB = "ccda_db"
RDS_USER = "ccda_admin"
RDS_PASSWORD = "ppassword"

JDBC_URL = f"jdbc:postgresql://{RDS_HOST}:{RDS_PORT}/{RDS_DB}"
JDBC_PROPS = {
    "user": RDS_USER,
    "password": RDS_PASSWORD,
    "driver": "org.postgresql.Driver"
}

spark = SparkSession.builder.appName("CCDA_RDS_to_Hive_Hist_Trans_import").enableHiveSupport().getOrCreate()
spark.sql("CREATE DATABASE IF NOT EXISTS ccda_l1")

transaction_tables = ["cc_debit", "cc_paid"]

for table in transaction_tables:
    print(f"Reading PostgreSQL table: {table}")
    df = spark.read.jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS)
    df.write.mode("overwrite").format("parquet").saveAsTable(f"ccda_l1.{table}")
    print(f"Loaded {table}: {df.count()} rows")

print("Historical transaction import completed successfully.")
spark.stop()
