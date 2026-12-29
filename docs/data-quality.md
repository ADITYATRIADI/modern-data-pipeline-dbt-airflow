# Check data quality before publication

The [reporting DAG](airflow.md) runs two tests in the existing **reconcile** task. Both must pass before **publish_gold**. The publisher repeats both under the DuckDB read lock, including manual runs with `--full-refresh`.

- [Fact checks](../tests/quality_facts.sql) compare Silver with Gold. A changed region can move sales between Power BI filters while daily totals stay the same.
- [Reconciliation](../tests/reconcile_bronze_gold.sql) independently compares Bronze with the daily marts by date and transaction status.

## Check an existing warehouse

Disconnect any DBeaver session holding the file open. From the project root in PowerShell, run this read-only command. No export, rebuild or PostgreSQL connection is needed.

```powershell
.\venv\Scripts\python.exe -m ingestion.quality
```

A successful check prints PASS. A failure returns a nonzero exit code with the failed rule names and counts or a reconciliation error. This checks only the two publication tests. It does not run the full suite of dbt column tests or validate whether a snapshot is recent.

## Inspect the latest dbt fact test in DBeaver

After a full build or a reconcile task with these changes, connect to `data/warehouse.duckdb` and run the following query.

```sql
SELECT rule_name, violations
FROM analytics_quality.quality_facts
ORDER BY rule_name;
```

An empty result means the last completed fact test passed. This table holds only the last dbt fact test's failing rules. It can be stale if an upstream step failed or the warehouse changed afterward. The read-only command and manual publisher never overwrite it. Check Airflow for the separate reconciliation result.

| Rule | Interpretation |
| --- | --- |
| sales_row_differences | Missing plus extra sale lines across all projected fields. Identical sales are valid when both layers contain the same number of copies. |
| transaction_row_differences | Missing plus extra transaction rows across the shared fields. A changed field produces two differences. |
| missing_sales_fields | Missing sale date, quantity, amount or snapshot date. |
| invalid_transaction_fields | Blank ID, missing date or amount, missing snapshot date or a status outside SUCCESS, FAILED and REFUNDED. |
| duplicate_transaction_ids | Number of repeated ID groups after trimming spaces. |
| incorrect_successful_amount | Only SUCCESS contributes its amount. All other statuses must contribute zero. |
| empty_sales_snapshot | No sales facts. |
| empty_transactions_snapshot | No transaction facts. |

These sources are complete snapshots. The default policy blocks either empty fact table to protect the last report from an accidental empty export. If an empty source is legitimate, review that policy before publishing. The existing [volume alerts](alerts.md) are separate warnings after publication.

## Recover

1. Inspect the failed rule and the corresponding [model](lineage.md). Correct the upstream data or transformation.
2. Rerun the export if source data changed, then rebuild the affected snapshot and run both tests.
3. Publish only the validated snapshot. Failed checks leave the previous PostgreSQL publication available to Power BI. DuckDB may already contain the failed build.
