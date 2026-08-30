-- CCDA transformed/reporting Hive tables
-- Step 11: create target tables after L1 import.

CREATE DATABASE IF NOT EXISTS ccda_prod;

CREATE TABLE IF NOT EXISTS ccda_prod.card_details (
  card_number STRING,
  card_type STRING,
  full_name STRING,
  email STRING,
  mobile STRING,
  city STRING,
  country STRING,
  billing_date DATE,
  card_limit DECIMAL(12,2),
  outstanding_amount DECIMAL(12,2),
  remaining_credit_limit DECIMAL(12,2),
  status STRING,
  update_date TIMESTAMP
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS ccda_prod.debit_details (
  card_number STRING,
  tx_id STRING,
  tx_type STRING,
  tx_category STRING,
  tx_datetime TIMESTAMP,
  amount DECIMAL(12,2),
  merchant_name STRING,
  load_datetime TIMESTAMP
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS ccda_prod.credit_details (
  card_number STRING,
  payment_id STRING,
  tx_type STRING,
  payment_mode STRING,
  payment_date TIMESTAMP,
  amount DECIMAL(12,2),
  update_date TIMESTAMP
) STORED AS PARQUET;

CREATE TABLE IF NOT EXISTS ccda_prod.card_details_staging
LIKE ccda_prod.card_details;

CREATE TABLE IF NOT EXISTS ccda_prod.debit_details_staging
LIKE ccda_prod.debit_details;

CREATE TABLE IF NOT EXISTS ccda_prod.credit_details_staging
LIKE ccda_prod.credit_details;
