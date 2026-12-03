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

-- ===================== SILVER: typed, cleaned, deduplicated =====================
-- Day 2 replaces these WHERE filters with expectations, so bad rows are counted instead of silently dropped.

CREATE OR REFRESH MATERIALIZED VIEW silver_customers AS
SELECT 
  CAST(customer_id AS BIGINT) AS customer_id
  , name
  , email
  , city
  , segment
  , CAST(created_at AS DATE) AS created_at
FROM bronze_customers;

CREATE OR REFRESH MATERIALIZED VIEW silver_accounts AS
SELECT 
  CAST(account_id AS BIGINT) AS account_id
  , CAST(customer_id AS BIGINT) AS customer_id
  , account_type
  , currency
  , CAST(opened_at AS DATE) AS opened_at
FROM bronze_accounts;

CREATE OR REFRESH MATERIALIZED VIEW silver_transactions AS
SELECT 
  CAST(transaction_id AS BIGINT) AS transaction_id
  , CAST(account_id AS BIGINT) AS account_id
  , CAST(amount AS DECIMAL(18, 2)) AS amount
  , currency
  , merchant
  , CAST(ts AS TIMESTAMP) AS ts
FROM bronze_transactions
WHERE account_id IS NOT NULL
  AND CAST(ts AS TIMESTAMP) <= current_timestamp()
  AND currency IN ('AED', 'USD', 'EUR')
  AND ABS(CAST(amount AS DECIMAL(18, 2))) < 1000000
QUALIFY ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY ingested_at) = 1;

-- ===================== GOLD: business-ready data products =====================

-- Daily net flow and running balance per account (a ROWS frame, as in week 1)
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_balance AS
SELECT 
  account_id, CAST(ts AS DATE) AS day,
       SUM(amount)      AS net_flow,
       SUM(SUM(amount)) OVER (
         PARTITION BY account_id ORDER BY CAST(ts AS DATE)
         ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS balance
FROM silver_transactions
GROUP BY account_id, CAST(ts AS DATE);

-- Customer 360: one row per customer.
-- COUNT(DISTINCT account_id) avoids the fan-out: each account repeats once per transaction after the join.
CREATE OR REFRESH MATERIALIZED VIEW gold_customer_360 AS
SELECT c.customer_id,
       c.name,
       c.segment,
       c.city,
       COUNT(DISTINCT a.account_id) AS accounts,
       COUNT(t.transaction_id)      AS transactions,
       COALESCE(SUM(t.amount), 0)   AS net_flow,
       MAX(t.ts)                    AS last_transaction_at
FROM silver_customers c
LEFT JOIN silver_accounts a     ON a.customer_id = c.customer_id
LEFT JOIN silver_transactions t ON t.account_id = a.account_id
GROUP BY c.customer_id, c.name, c.segment, c.city;