{{ config(enabled=target.type == 'duckdb' and var('snapshot_date', '') != '') }}

-- Match every daily group, including missing and unexpected Gold rows.
with expected as (
    select 'sales' as source, ingestion_date, cast(trim(Sale_Date) as date) as business_day,
        'ALL' as bucket, count(*) as row_count,
        sum(cast(Sales_Amount as decimal(18, 2))) as amount,
        sum(Quantity_Sold) as units, 0 as successful
    from {{ ref('bronze_sales_data') }}
    group by all
    union all
    select 'transactions', ingestion_date, cast(trim(transaction_date) as date),
        upper(trim(status)), count(*), sum(amount), 0,
        sum(case when upper(trim(status)) = 'SUCCESS' then amount else 0 end)
    from {{ ref('bronze_transactions') }}
    group by all
), actual as (
    select 'sales' as source, ingestion_date, sale_date as business_day,
        'ALL' as bucket, sales_line_count as row_count,
        total_sales_amount as amount, units_sold as units, 0 as successful
    from {{ ref('mart_daily_sales') }}
    union all
    select 'transactions', ingestion_date, transaction_date, status,
        transaction_count, reported_amount, 0, successful_amount
    from {{ ref('mart_daily_transactions') }}
), missing as (
    select * from expected except all select * from actual
), unexpected as (
    select * from actual except all select * from expected
)
select 'expected' as side, * from missing
union all
select 'actual', * from unexpected
