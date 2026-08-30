#!/usr/bin/env python3
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("CCDA_Hb_to_Hive_Card_Details")
    .enableHiveSupport()
    .getOrCreate()
)

DB_L1 = "ccda_l1"
DB_PROD = "ccda_prod"

print("CCDA Step 12 - Process card details")

card = spark.table(f"{DB_L1}.card").alias("c")
card_type = spark.table(f"{DB_L1}.card_type").alias("ct")
address = spark.table(f"{DB_L1}.address").alias("a")
city = spark.table(f"{DB_L1}.city").alias("ci")
country = spark.table(f"{DB_L1}.country").alias("co")
debit = spark.table(f"{DB_L1}.cc_debit").alias("d")
paid = spark.table(f"{DB_L1}.cc_paid").alias("p")

debit_sum = debit.groupBy("card_number").agg(
    F.coalesce(F.sum("amount"), F.lit(0)).alias("debit_amount")
)
paid_sum = paid.groupBy("card_number").agg(
    F.coalesce(F.sum("amount"), F.lit(0)).alias("paid_amount")
)

result = (
    card
    .join(card_type, F.col("c.card_type_id") == F.col("ct.card_type_id"), "left")
    .join(address, F.col("c.address_id") == F.col("a.address_id"), "left")
    .join(city, F.col("a.city_id") == F.col("ci.city_id"), "left")
    .join(country, F.col("ci.country_id") == F.col("co.country_id"), "left")
    .join(debit_sum.alias("ds"), F.col("c.card_number") == F.col("ds.card_number"), "left")
    .join(paid_sum.alias("ps"), F.col("c.card_number") == F.col("ps.card_number"), "left")
    .select(
        F.col("c.card_number").alias("card_number"),
        F.col("ct.card_type_name").alias("card_type"),
        F.col("c.first_name").alias("first_name"),
        F.col("c.last_name").alias("last_name"),
        F.col("c.email").alias("email"),
        F.col("c.mobile").alias("mobile"),
        F.concat_ws(", ", F.col("a.address_line1"), F.col("a.address_line2")).alias("address"),
        F.col("ci.city_name").alias("city"),
        F.col("co.country_name").alias("country"),
        F.col("c.billing_date").alias("billing_date"),
        F.col("c.card_limit").cast("decimal(12,2)").alias("card_limit"),
        (
            F.coalesce(F.col("ds.debit_amount"), F.lit(0))
            - F.coalesce(F.col("ps.paid_amount"), F.lit(0))
        ).cast("decimal(12,2)").alias("outstanding_amount"),
        (
            F.col("c.card_limit")
            - (
                F.coalesce(F.col("ds.debit_amount"), F.lit(0))
                - F.coalesce(F.col("ps.paid_amount"), F.lit(0))
            )
        ).cast("decimal(12,2)").alias("remaining_credit_limit"),
        F.col("c.status").alias("status"),
        F.col("c.update_date").alias("update_date")
    )
)

result.write.mode("overwrite").format("parquet").saveAsTable(
    f"{DB_PROD}.card_details_staging"
)

print(f"Card details staging loaded: {result.count()} rows")
print("Card details processing completed successfully.")
spark.stop()
