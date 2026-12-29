{{ config(enabled=target.type == 'duckdb' and var('snapshot_date', '') != '', tags=['lakehouse'], store_failures=true, schema='quality') }}

-- Compare complete business rows, including the number of copies of each sale.
with expected_sales as (
    select sale_date, product_id, product_category, sales_rep, region,
           sales_channel, customer_type, payment_method, quantity_sold,
           unit_cost, unit_price, discount, sales_amount, ingestion_date
    from {{ ref('stg_sales_data') }}
), sales as (
    select sale_date, product_id, product_category, sales_rep, region,
           sales_channel, customer_type, payment_method, quantity_sold,
           unit_cost, unit_price, discount, sales_amount, ingestion_date
    from {{ ref('fct_sales') }}
), expected_transactions as (
    select transaction_id, transaction_date, customer_id, merchant, category,
           status, amount, ingestion_date
    from {{ ref('stg_transactions') }}
), transactions as (
    select transaction_id, transaction_date, customer_id, merchant, category,
           status, amount, ingestion_date
    from {{ ref('fct_transactions') }}
), differences as (
    (select * from expected_sales except all select * from sales)
    union all
    (select * from sales except all select * from expected_sales)
), transaction_differences as (
    (select * from expected_transactions except all select * from transactions)
    union all
    (select * from transactions except all select * from expected_transactions)
), checks as (
    select 'sales_row_differences' as rule_name, count(*) as violations from differences
    union all
    select 'transaction_row_differences', count(*) from transaction_differences
    union all
    select 'missing_sales_fields', count(*) from sales
    where sale_date is null or quantity_sold is null or sales_amount is null or ingestion_date is null
    union all
    select 'invalid_transaction_fields', count(*) from transactions
    where nullif(trim(transaction_id), '') is null or transaction_date is null
       or amount is null or ingestion_date is null or status is null
       or status not in ('SUCCESS', 'FAILED', 'REFUNDED')
    union all
    select 'duplicate_transaction_ids', count(*) from (
        select trim(transaction_id) from transactions group by 1 having count(*) > 1
    ) duplicates
    union all
    select 'incorrect_successful_amount', count(*) from {{ ref('fct_transactions') }}
    where successful_amount is distinct from case when status = 'SUCCESS' then amount else 0 end
    union all
    select 'empty_sales_snapshot', 1 where not exists (select 1 from sales)
    union all
    select 'empty_transactions_snapshot', 1 where not exists (select 1 from transactions)
)
select rule_name, violations from checks where violations > 0
