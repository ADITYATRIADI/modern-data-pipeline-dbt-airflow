{{ config(materialized='incremental', incremental_strategy='snapshot_diff', on_schema_change='fail') }}
select
    sale_date,
    count(*) as sales_line_count,
    sum(quantity_sold) as units_sold,
    sum(sales_amount) as total_sales_amount,
    ingestion_date
from {{ ref('fct_sales') }}
group by sale_date, ingestion_date
