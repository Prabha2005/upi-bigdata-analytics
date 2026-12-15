CREATE DATABASE IF NOT EXISTS upi_analytics
LOCATION 'hdfs://namenode:9000/upi/warehouse/upi_analytics';

CREATE EXTERNAL TABLE IF NOT EXISTS upi_analytics.raw_transactions (
  transaction_id STRING,
  txn_timestamp STRING,
  sender_id STRING,
  receiver_id STRING,
  amount DECIMAL(12,2),
  transaction_type STRING,
  merchant_category STRING,
  device_type STRING,
  state STRING,
  is_fraud TINYINT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/upi/raw'
TBLPROPERTIES ('skip.header.line.count'='1');

CREATE TABLE upi_analytics.transactions_curated
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/upi/warehouse/upi_analytics/transactions_curated_v1'
AS
SELECT
  transaction_id,
  CAST(
    from_unixtime(unix_timestamp(txn_timestamp, 'yyyy-MM-dd HH:mm:ss'))
    AS TIMESTAMP
  ) AS transaction_time,
  sender_id,
  receiver_id,
  amount,
  transaction_type,
  merchant_category,
  device_type,
  state,
  is_fraud,
  CASE WHEN is_fraud = 1 THEN 'fraud' ELSE 'non_fraud' END AS risk_status
FROM upi_analytics.raw_transactions;
