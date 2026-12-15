SELECT
  COUNT(*) AS transaction_count,
  COUNT(DISTINCT transaction_id) AS unique_transaction_count,
  SUM(amount) AS total_amount,
  AVG(amount) AS average_amount,
  MIN(amount) AS minimum_amount,
  MAX(amount) AS maximum_amount
FROM upi_analytics.transactions_curated;

SELECT
  risk_status,
  COUNT(*) AS transaction_count,
  SUM(amount) AS total_amount
FROM upi_analytics.transactions_curated
GROUP BY risk_status
ORDER BY risk_status;

SELECT
  transaction_type,
  COUNT(*) AS transaction_count,
  SUM(amount) AS total_amount,
  AVG(amount) AS average_amount
FROM upi_analytics.transactions_curated
GROUP BY transaction_type
ORDER BY transaction_type;

SELECT
  merchant_category,
  COUNT(*) AS transaction_count,
  SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS fraud_count,
  AVG(CAST(is_fraud AS DOUBLE)) AS fraud_rate,
  SUM(amount) AS total_amount
FROM upi_analytics.transactions_curated
GROUP BY merchant_category
ORDER BY fraud_rate DESC, transaction_count DESC;

SELECT
  CAST(transaction_time AS DATE) AS transaction_date,
  COUNT(*) AS transaction_count,
  SUM(amount) AS total_amount,
  SUM(CASE WHEN is_fraud = 1 THEN 1 ELSE 0 END) AS fraud_count
FROM upi_analytics.transactions_curated
GROUP BY CAST(transaction_time AS DATE)
ORDER BY transaction_date;
