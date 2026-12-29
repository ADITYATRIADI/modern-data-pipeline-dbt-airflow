# dbt data lineage

Generated from the DuckDB manifest. Arrows point from an input to its consumer. [Trace Power BI measures and external steps](../lineage.md).

```mermaid
flowchart TD
    n0["Exposure - powerbi_sales"]
    n1["Exposure - powerbi_transactions"]
    n2["bronze_sales_data"]
    n3["bronze_transactions"]
    n4["fct_sales"]
    n5["fct_transactions"]
    n6["mart_daily_sales"]
    n7["mart_daily_transactions"]
    n8["stg_sales_data"]
    n9["stg_transactions"]
    n10["parquet_snapshot.sales_data"]
    n11["parquet_snapshot.transactions"]
    n4 --> n0
    n7 --> n1
    n10 --> n2
    n11 --> n3
    n8 --> n4
    n9 --> n5
    n4 --> n6
    n5 --> n7
    n2 --> n8
    n3 --> n9
```
