{{ config(materialized='incremental', incremental_strategy='snapshot_diff', on_schema_change='fail') }}
-- The source has no order ID. Keep every source line, including repeated products.
select
    sale_date, product_id, product_category, sales_rep, region,
    sales_channel, customer_type, payment_method, quantity_sold,
    unit_cost, unit_price, discount, sales_amount, ingestion_date
from {{ ref('stg_sales_data') }}
