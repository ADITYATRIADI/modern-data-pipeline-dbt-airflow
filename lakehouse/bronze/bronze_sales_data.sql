-- depends_on: {{ source('parquet_snapshot', 'sales_data') }}
{{ config(alias='sales_data') }}
{{ bronze_snapshot('sales_data') }}
