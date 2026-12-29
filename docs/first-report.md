# Build your first daily report

You will create two sales lines and three transactions, run the real dbt transformations, and check the resulting totals. This exercise uses a separate project folder so your existing reports stay safe.

[Back to the architecture](../README.md#how-the-reporting-pipeline-works) · [Already have real source tables?](bronze.md)

## 1. Open a fresh project folder

Install [Git for Windows](https://git-scm.com/download/win) and [Python for Windows](https://www.python.org/downloads/windows/) with the Python launcher. Use Python 3.12 or 3.13. Open **PowerShell** and run each block in order in the same window.

```powershell
Set-Location $HOME
git clone https://github.com/ADITYATRIADI/modern-data-pipeline-dbt-airflow.git dbt-first-report
Set-Location .\dbt-first-report
Test-Path .\dbt_project.yml
```

The last line should print `True`. If the folder already exists, use a new name in both commands. This exercise writes tables to the current project's database file.

## 2. Install the tools

A virtual environment keeps this project's Python packages together. If you installed Python 3.13, replace `-3.12` with `-3.13`. Skip the first command if this folder already has a working `venv`.

```powershell
py -3.12 -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements-duckdb.txt
.\venv\Scripts\dbt.exe --version
```

Look for `duckdb` under **Plugins**. [requirements-duckdb.txt](../requirements-duckdb.txt) includes [requirements.txt](../requirements.txt), so one install gives you both adapters. The [Dockerfile](../Dockerfile) uses the same combined list. You can leave Docker closed for this exercise.

## 3. Create sample files and build the reports

Copy this **entire PowerShell block**, including the first and last lines. It passes a short Python program to your virtual environment. The program creates two files in `data/bronze` and stops if it detects an existing dataset. If you already created the sample files, skip ahead to the build command.

```powershell
@'
from pathlib import Path
import duckdb

root = Path("data/bronze")
if root.exists() or Path("data/warehouse.duckdb").exists():
    raise SystemExit("Use a fresh tutorial checkout to protect existing data.")

def save(name, sql):
    folder = root / name / "ingestion_date=2026-01-02"
    folder.mkdir(parents=True)
    duckdb.sql(sql).write_parquet(str(folder / f"{name}.parquet"))

save("sales_data", """
    select 1 Product_ID, '2026-01-01' Sale_Date, ' A ' Sales_Rep,
           'West' Region, 12.25 Sales_Amount, 2 Quantity_Sold,
           'Tools' Product_Category, 3 Unit_Cost, 7 Unit_Price,
           'New' Customer_Type, 0.125 Discount, 'Cash' Payment_Method,
           'Web' Sales_Channel, 'West A' Region_and_Sales_Rep
    from range(2)
""")
save("transactions", """
    select i::varchar transaction_id, '2026-01-01' transaction_date,
           'C' customer_id, 'M' merchant, 'Tools' category, 10 amount,
           case i when 0 then ' success ' when 1 then 'FAILED'
                  else 'REFUNDED' end as status
    from range(3) as t(i)
""")
print("Created two Parquet files in", root)
'@ | .\venv\Scripts\python.exe -
```

You should see `Created two Parquet files`. Both files belong to the January 2 snapshot. Now run the build from the project root.

```powershell
.\venv\Scripts\python.exe -m ingestion.build_marts
```

Look for **Building snapshot 2026-01-02** and **PASS=21**. Eight tables and thirteen checks succeeded. The database file is `data/warehouse.duckdb`. Repeating the build refreshes Bronze and Silver and compares Gold rows with the new results.

Use the PowerShell queries below to verify the sample in DuckDB. Keep sample data separate from the [PostgreSQL dashboard](dashboard.md) so it cannot replace real reports.

## 4. Read the results

```powershell
@'
import duckdb
with duckdb.connect("data/warehouse.duckdb", read_only=True) as db:
    db.sql("select * from gold.mart_daily_sales").show()
    db.sql("select status, reported_amount, successful_amount from gold.mart_daily_transactions order by status").show()
'@ | .\venv\Scripts\python.exe -X utf8 -
```

![Two lines at 12.25 each give a sales total of 24.50](sales-example.svg)

The second result should show three statuses. Each transaction reports 10.00, but only one succeeded.

| Status | Reported amount | Successful amount |
| --- | ---: | ---: |
| FAILED | 10.00 | 0.00 |
| REFUNDED | 10.00 | 0.00 |
| SUCCESS | 10.00 | 10.00 |

Try opening [the Silver transaction model](../lakehouse/silver/stg_transactions.sql). The input text `' success '` becomes `SUCCESS` because the model trims spaces and converts letters to uppercase. [The Gold model](../lakehouse/gold/fct_transactions.sql) uses that standardized value to decide which amounts count.

## If something goes wrong

| What you see | What to do |
| --- | --- |
| PowerShell cannot find Python or dbt | Check `Get-Location` and `Test-Path .\venv\Scripts\python.exe`. Return to step 2 if the file is missing. |
| No complete snapshot | Run `Get-ChildItem .\data\bronze -Recurse -Filter *.parquet`. Each source needs a file for the same date. |
| Database locked | Disconnect DBeaver or close any process holding the database, then retry. |
| Only seven passes | You ran the three example models. Use `python -m ingestion.build_marts` with the project environment instead. |

For real data, use your regular checkout and follow [PostgreSQL ingestion](bronze.md). Keep sample files in the tutorial folder.
