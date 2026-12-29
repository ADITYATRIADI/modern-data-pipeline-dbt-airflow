-- depends_on: {{ source('parquet_snapshot', 'transactions') }}
{{ config(alias='transactions') }}
{{ bronze_snapshot('transactions') }}
