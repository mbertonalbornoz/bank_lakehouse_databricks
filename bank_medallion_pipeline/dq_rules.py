from pyspark import pipelines as dp
from pyspark.sql import functions as F


def get_rules(tag: str, action: str) -> dict:
    """Load rules for one table and one actions as {name: condition}."""
    rows = spark.read.table('bank_lakehouse.bank.dq_rules').filter((F.col('tag') == tag) & (F.col('action') == action)).collect()
    rules = {r['name']: r['rule'] for r in rows}
    if not rules:
        raise ValueError(f"No '{action}' rules found for tag '{tag}' in dq_rules")
    return rules


@dp.table(name='silver_transactions_valid')
@dp.expect_all_or_drop(get_rules('silver_transactions', 'drop'))
@dp.expect_all(get_rules('silver_transactions', 'warn'))
def silver_transactions_valid():
    return spark.readStream.table('bank_lakehouse.bank.bronze_transactions').select(
        F.col('transaction_id').cast('bigint').alias('transaction_id'),
        F.col('account_id').cast('bigint').alias('account_id'),
        F.col('amount').cast('decimal(18, 2)').alias('amount'),
        'currency',
        'merchant',
        F.col('ts').cast('timestamp').alias('ts'),
        'ingested_at'
    )


@dp.table(name='silver_customer_events')
@dp.expect_all_or_drop(get_rules('silver_customer_events', 'drop'))
@dp.expect_all(get_rules('silver_customer_events', 'warn'))
def silver_customer_events():
    bronze_customers = spark.readStream.table('bank_lakehouse.bank.bronze_customers').select(
        F.col('customer_id').cast('bigint').alias('customer_id'),
        'name',
        'email', 
        'city',
        'segment',
        F.col('created_at').cast('date').alias('created_at'),
        F.col('updated_at').cast('timestamp').alias('updated_at')
        'ingested_at'
    )
    bronze_customers_changes = spark.readStream.table('bank_lakehouse.bank.bronze_customer_changes').select(
        F.col('customer_id').cast('bigint').alias('customer_id'),
        'name',
        'email', 
        'city',
        'segment',
        F.col('created_at').cast('date').alias('created_at'),
        F.col('updated_at').cast('timestamp').alias('updated_at')
        'ingested_at'
    )
    return bronze_customers.unionByName(bronze_customers_changes)