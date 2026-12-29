select
    nullif(trim(transaction_id), '') as transaction_id,
    cast(trim(transaction_date) as date) as transaction_date,
    nullif(trim(customer_id), '') as customer_id,
    nullif(trim(merchant), '') as merchant,
    nullif(trim(category), '') as category,
    cast(amount as decimal(18, 2)) as amount,
    nullif(upper(trim(status)), '') as status,
    ingestion_date
from {{ ref('bronze_transactions') }}
