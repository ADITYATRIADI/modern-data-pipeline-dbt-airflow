{{ config(materialized='incremental', incremental_strategy='snapshot_diff', on_schema_change='fail') }}
select
    transaction_id, transaction_date, customer_id, merchant, category,
    status, amount,
    case when status = 'SUCCESS' then amount else 0 end as successful_amount,
    ingestion_date
from {{ ref('stg_transactions') }}
