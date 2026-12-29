{{ config(materialized='incremental', incremental_strategy='snapshot_diff', on_schema_change='fail') }}
select
    transaction_date, status,
    count(*) as transaction_count,
    sum(amount) as reported_amount,
    sum(successful_amount) as successful_amount,
    ingestion_date
from {{ ref('fct_transactions') }}
group by transaction_date, status, ingestion_date
