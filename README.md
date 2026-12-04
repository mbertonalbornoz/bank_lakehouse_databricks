# bank-lakehouse

A banking lakehouse on **Databricks**: synthetic banking data flows through a **medallion pipeline** (bronze → silver → gold) built with **Lakeflow Declarative Pipelines**, with **data quality expectations** whose rules are stored as data, **declarative CDC (AUTO CDC)** for deduplication, and an **SCD Type 2** customer dimension.

> Portfolio project, built on Databricks Free Edition. All data is synthetic, generated with Python and Faker.

## Architecture

```mermaid
flowchart LR
    G[generate_data<br/>Python + Faker] --> V[(Volume<br/>bank_lakehouse.bank.raw)]

    subgraph BRONZE[Bronze: raw, as received]
        BC[bronze_customers]
        BCC[bronze_customer_changes]
        BA[bronze_accounts]
        BT[bronze_transactions]
    end

    subgraph SILVER[Silver: typed, validated, deduplicated]
        SCE[silver_customer_events<br/>expectations]
        SA[silver_accounts]
        STV[silver_transactions_valid<br/>expectations]
        STS[silver_transactions_streaming<br/>AUTO CDC, SCD Type 1]
    end

    subgraph GOLD[Gold: business-ready]
        DC[dim_customer<br/>AUTO CDC, SCD Type 2]
        GDB[gold_daily_balance]
        G360[gold_customer_360]
    end

    R[(dq_rules)] -. rules .-> SCE & STV
    V --> BC & BCC & BA & BT
    BC & BCC --> SCE --> DC --> G360
    BA --> SA --> G360
    BT --> STV --> STS --> GDB & G360
```

## Source data

`utils/generate_data` writes CSV files into the Unity Catalog volume `/Volumes/bank_lakehouse/bank/raw/`, one folder per feed:

| Feed | Folder | Rows | Notes |
|---|---|---|---|
| Customers (snapshot) | `customers/` | 1,000 | id, name, email, city, segment (`retail`, `sme`, `private`), `created_at` |
| Accounts | `accounts/` | 2,000 | id, owning customer, type, currency, `opened_at` |
| Transactions | `transactions/` | 101,000 | id, account, amount, currency, merchant, timestamp |
| Customer changes | `customer_changes/` | 100 | Existing customers with a new city (and sometimes segment), plus `updated_at`; some customers change twice |

Problems planted on purpose in the transactions, about 1% each: null account ids, impossible amounts, future timestamps, unknown currencies, and 1,000 duplicated transaction ids.

## Tables

All tables live in `bank_lakehouse.bank`.

| Layer | Table | Type | What it holds |
|---|---|---|---|
| Bronze | `bronze_customers` | Streaming table | Customer snapshot files, as received, plus `ingested_at` |
| Bronze | `bronze_customer_changes` | Streaming table | Customer change feed, as received, plus `ingested_at` |
| Bronze | `bronze_accounts` | Streaming table | Account files, as received, plus `ingested_at` |
| Bronze | `bronze_transactions` | Streaming table | Transaction files, as received, plus `ingested_at` |
| Silver | `silver_customer_events` | Streaming table | Every customer version (snapshot + changes), typed and validated. Grain: one row per `(customer_id, updated_at)` |
| Silver | `silver_accounts` | Materialized view | Typed accounts |
| Silver | `silver_transactions_valid` | Streaming table | Typed transactions that passed the data quality rules |
| Silver | `silver_transactions_streaming` | Streaming table (AUTO CDC, SCD Type 1) | One row per `transaction_id`: duplicates removed |
| Gold | `dim_customer` | Streaming table (AUTO CDC, SCD Type 2) | Full customer history with `__START_AT` / `__END_AT` |
| Gold | `gold_daily_balance` | Materialized view | Daily net flow and running balance per account (`ROWS` window frame) |
| Gold | `gold_customer_360` | Materialized view | One row per customer (current version only): accounts, transactions, net flow, last activity |

## Data quality

Rules are stored as data in `bank_lakehouse.bank.dq_rules`, tagged by the table they protect, and loaded into the pipeline as expectations from Python. The loader fails loudly if a tag returns no rules, so a typo can never silently switch data quality off.

| Rule | Condition | Tag | Action |
|---|---|---|---|
| `not_null_account_id` | `account_id IS NOT NULL` | `silver_transactions` | Drop row |
| `ts_lt_current_date` | `ts < current_timestamp()` | `silver_transactions` | Drop row |
| `amount_lt_1000000` | `ABS(amount) < 1000000` | `silver_transactions` | Drop row |
| `valid_currency` | `currency IN ('AED', 'USD', 'EUR')` | `silver_transactions` | Keep and flag |
| `has_customer_id` | `customer_id IS NOT NULL` | `silver_customer_events` | Drop row |
| `has_updated_at` | `updated_at IS NOT NULL` | `silver_customer_events` | Drop row |
| `valid_segment` | `segment IN ('retail', 'sme', 'private')` | `silver_customer_events` | Keep and flag |

### Results

| Step | Rows |
|---|---|
| Bronze transactions received | 101,000 |
| Dropped: null account id | −1,050 |
| Dropped: impossible amount | −1,041 |
| Dropped: future timestamp | −1,030 |
| **Valid** (`silver_transactions_valid`) | **97,879** (96.9%) |
| Flagged, kept: unknown currency | 992 |
| Duplicates removed by AUTO CDC | −969 |
| **Silver** (`silver_transactions_streaming`) | **96,910**, 0 duplicate ids |

Each dropped count is slightly above 1% because some of the 1,000 duplicated rows were copies of bad rows. 969 = 1,000 duplicates minus the 31 copies already dropped by the rules.

Customers: 1,000 customers plus 100 changes produce **1,100 versions** in `dim_customer` and **1,000 rows** in `gold_customer_360`.

<!-- Add the screenshot of the pipeline's Data quality panel here -->

## Design decisions

- **Streaming tables up to deduplication, materialized views for aggregates.** Bronze and silver read their sources with `STREAM(...)`, so each row is processed once and reruns pick up only new files. Gold aggregates need the full current state, so they are materialized views.
- **Validate before deduplicating.** If deduplication ran first, a bad early version of a record could win and then be dropped, silently losing a version that later arrived correctly.
- **Expectations instead of `WHERE` filters.** Both drop the same rows, but expectations count them per rule and per run, support warn / drop / fail, and show up in the pipeline's data quality metrics.
- **AUTO CDC instead of hand-written `MERGE`.** It handles ordering, duplicates and out-of-order events declaratively. `SEQUENCE BY STRUCT(updated_at, ingested_at)` breaks ties when the same version arrives twice.
- **Keep unknown currencies, flag them.** A transaction with an unknown currency is still a money movement: it is kept for review instead of dropped.
- **Customer events at version grain.** The snapshot has no `updated_at`, so its rows use `created_at` as their version time; the change feed uses its real `updated_at`. Both are unioned into one event stream for AUTO CDC.
- **SCD Type 2 for customers.** `dim_customer` keeps every version for audit ("what did this customer look like on a given date?"). `gold_customer_360` filters to `__END_AT IS NULL`, so each customer appears once and no money is double-counted.
- **Avoiding fan-out.** Joining customers to accounts and transactions repeats each account once per transaction, so accounts are counted with `COUNT(DISTINCT account_id)`.
- **Rules as data.** Data quality rules live in a Delta table: one place to review them, reusable across tables, versioned history of every change.

## Progress log

### Day 1: environment and medallion pipeline

- Set up Databricks Free Edition: catalog `bank_lakehouse`, schema `bank`, volume `raw`, and this repository as a Databricks Git folder (`develop` branch).
- Wrote the data generator and counted the planted problems before cleaning them, to check the pipeline against later.
- Built the first bronze → silver → gold pipeline in SQL and confirmed incremental ingestion: a rerun with no new files reads 0 new rows in bronze.
- Demonstrated the fan-out problem in the customer 360: without `DISTINCT`, the account count grows with the number of transactions.

**Issues found and fixed**

- *Pipeline code as notebooks.* The pipeline editor works best with plain source files, so the transformations were recreated as `.sql` files instead of notebooks.
- *Pipeline SQL run outside the pipeline.* Running pipeline files with the editor's run button executed them as plain SQL, which does not understand `CONSTRAINT ... EXPECT` and also created stray standalone tables (with their own background MV/ST pipelines) in the wrong catalog. These were dropped; pipeline code now runs only through the pipeline.
- *Default catalog.* Notebook sessions resolved unqualified names in `workspace`, not in the pipeline's catalog. Exploration queries use full names (`bank_lakehouse.bank.table`), and the workspace default catalog is set to `bank_lakehouse`.
- *Second data batch reused the same ids.* Rerunning the full generator produced a second, different version of every customer, account and transaction under the same ids: the customer 360 doubled to 2,000 rows, and most of the second transaction batch was discarded as duplicates. The volume was cleared and the data regenerated; later batches only add a customer change feed.

### Day 2: data quality, CDC and SCD Type 2

- Replaced silent `WHERE` filters with expectations (`silver_transactions_valid`), then moved the rules into the `dq_rules` table and loaded them from Python.
- Split validation and deduplication into two steps, and replaced the `QUALIFY ROW_NUMBER()` deduplication with AUTO CDC (SCD Type 1).
- Added a customer change feed, unified it with the snapshot in `silver_customer_events`, and built `dim_customer` with AUTO CDC (SCD Type 2).
- Pointed `gold_customer_360` at the current customer versions and confirmed one row per customer.

**Issues found and fixed**

- *Expectations syntax.* Constraints go in parentheses after the table name, before `AS`, with conditions in parentheses rather than quoted strings.
- *AUTO CDC needs streaming sources.* `silver_transactions_valid` changed from a materialized view to a streaming table, because `APPLY CHANGES` reads its source as a stream.
- *AUTO CDC target defined with a query.* An `APPLY CHANGES` target must be declared empty and filled only by AUTO CDC, from a separate source table.
- *Uniqueness cannot be an expectation.* Expectations check one row at a time; duplicate versions are handled by the sequencing tie-breaker instead.
- *Missing `ingested_at`.* The tie-breaker failed until `ingested_at` was passed through both halves of the customer events union.
- *Customer 360 counted every version.* Reading `dim_customer` without a filter gave 1,100 rows for 1,000 customers and double-counted their money; filtering on `__END_AT IS NULL` fixed it.

## Repository structure

```
bank_lakehouse_databricks/
├── README.md
├── utils/
│   └── generate_data              # notebook: synthetic customers, accounts, transactions, customer changes
└── bank_medallion_pipeline/
    └── transformations/           # pipeline source: SQL and Python files
```

## How to run

1. Create a Databricks Free Edition workspace, a catalog `bank_lakehouse`, a schema `bank` and a volume `raw`.
2. Run `utils/generate_data` to write the CSV files into `/Volumes/bank_lakehouse/bank/raw/`.
3. Create the `dq_rules` table and insert the rules listed above.
4. Create an ETL pipeline with default catalog `bank_lakehouse`, schema `bank`, root folder `bank_medallion_pipeline` and source code path `bank_medallion_pipeline/transformations`.
5. Run the pipeline with **Full refresh all** the first time.