-- Declarative Pipeline: bronze -> silver -> gold
-- Create it under Jobs & Pipelines > Create > ETL pipeline,

-- ===================== BRONZE: raw files, ingested incrementally =====================

CREATE OR REFRESH STREAMING TABLE bronze_customers
AS SELECT *, current_timestamp() AS ingested_at
FROM STREAM read_files('/Volumes/bank_lakehouse/bank/raw/customers', format => 'csv', header => true);

CREATE OR REFRESH STREAMING TABLE bronze_accounts
AS SELECT *, current_timestamp() AS ingested_at
FROM STREAM read_files('/Volumes/bank_lakehouse/bank/raw/accounts', format => 'csv', header => true);

CREATE OR REFRESH STREAMING TABLE bronze_transactions
AS SELECT *, current_timestamp() AS ingested_at
FROM STREAM read_files('/Volumes/bank_lakehouse/bank/raw/transactions', format => 'csv', header => true);

CREATE OR REFRESH STREAMING TABLE bronze_customer_changes AS
SELECT 
  *
  , CURRENT_TIMESTAMP() AS ingested_at
FROM STREAM read_files(
  '/Volumes/bank_lakehouse/bank/raw/customer_changes', 
  format => 'csv', 
  header => true
);

-- ===================== SILVER: typed, cleaned, deduplicated =====================
-- CREATE OR REFRESH STREAMING TABLE silver_customer_events (
--   CONSTRAINT has_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
--   CONSTRAINT has_updated_at EXPECT (updated_at IS NOT NULL) ON VIOLATION DROP ROW,
--   CONSTRAINT valid_segment EXPECT (segment IN ('retail', 'sme', 'private'))
-- ) AS
-- SELECT 
--   CAST(customer_id AS BIGINT) AS customer_id
--   , name
--   , email
--   , city
--   , segment
--   , CAST(created_at AS DATE) AS created_at
--   , CAST(created_at AS TIMESTAMP) AS updated_at
--   , ingested_at
-- FROM STREAM(bronze_customers)
-- UNION ALL
-- SELECT 
--   CAST(customer_id AS BIGINT) AS customer_id
--   , name
--   , email
--   , city
--   , segment
--   , CAST(created_at AS DATE) AS created_at
--   , CAST(updated_at AS TIMESTAMP) AS updated_at
--   , ingested_at
-- FROM STREAM(bronze_customer_changes);

CREATE OR REFRESH MATERIALIZED VIEW silver_accounts AS
SELECT 
  CAST(account_id AS BIGINT) AS account_id
  , CAST(customer_id AS BIGINT) AS customer_id
  , account_type
  , currency
  , CAST(opened_at AS DATE) AS opened_at
FROM bronze_accounts;

-- CREATE OR REFRESH MATERIALIZED VIEW silver_transactions_valid (
-- CREATE OR REFRESH STREAMING TABLE silver_transactions_valid (
-- CONSTRAINT not_null_account_id EXPECT (account_id IS NOT NULL) ON VIOLATION DROP ROW,
-- CONSTRAINT ts_lt_current_date EXPECT (CAST(ts AS TIMESTAMP) < CURRENT_TIMESTAMP()) ON VIOLATION DROP ROW,
-- CONSTRAINT valid_currency EXPECT (currency IN ('AED', 'USD', 'EUR')),
-- CONSTRAINT amount_lt_1000000 EXPECT (ABS(CAST(amount AS DECIMAL(18, 2))) < 1000000) ON VIOLATION DROP ROW
-- ) AS
-- SELECT 
--   CAST(transaction_id AS BIGINT) AS transaction_id
--   , CAST(account_id AS BIGINT) AS account_id
--   , CAST(amount AS DECIMAL(18, 2)) AS amount
--   , currency
--   , merchant
--   , CAST(ts AS TIMESTAMP) AS ts
--   , ingested_at
-- FROM STREAM(bronze_transactions);

-- CREATE OR REFRESH MATERIALIZED VIEW silver_transactions AS 
-- SELECT * FROM silver_transactions_valid
-- QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY ingested_at DESC) = 1;

CREATE OR REFRESH STREAMING TABLE silver_transactions_streaming;

APPLY CHANGES INTO silver_transactions_streaming
FROM STREAM(silver_transactions_valid)
KEYS (transaction_id)
SEQUENCE BY ingested_at
STORED AS SCD TYPE 1;

-- ===================== GOLD: business-ready data products =====================

-- Daily net flow and running balance per account (a ROWS frame, as in week 1)
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_balance AS
SELECT 
  account_id
  , CAST(ts AS DATE) AS day
  , SUM(amount) AS net_flow
  , SUM(SUM(amount)) OVER (
    PARTITION BY account_id ORDER BY CAST(ts AS DATE)
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS balance
FROM silver_transactions_streaming
GROUP BY account_id, CAST(ts AS DATE);

-- Customer 360: one row per customer.
-- COUNT(DISTINCT account_id) avoids the fan-out: each account repeats once per transaction after the join.
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_360 AS
SELECT 
  c.customer_id
  , c.name
  , c.segment
  , c.city
  , COUNT(DISTINCT a.account_id) AS accounts
  , COUNT(t.transaction_id)      AS transactions
  , COALESCE(SUM(t.amount), 0)   AS net_flow
  , MAX(t.ts)                    AS last_transaction_at
FROM dim_customer c
LEFT JOIN silver_accounts a     
  ON a.customer_id = c.customer_id
LEFT JOIN silver_transactions_streaming t 
  ON t.account_id = a.account_id
WHERE c.__END_AT IS NULL
GROUP BY c.customer_id, c.name, c.segment, c.city;

-- dim_customer
CREATE OR REFRESH STREAMING TABLE dim_customer;

-- SCD type 2
APPLY CHANGES INTO dim_customer
FROM STREAM(silver_customer_events)
KEYS (customer_id)
SEQUENCE BY STRUCT(updated_at, ingested_at)
STORED AS SCD TYPE 2;