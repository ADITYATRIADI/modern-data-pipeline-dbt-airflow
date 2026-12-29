-- Run once as the tutorial login in a fresh local postgres database.
-- Existing schemas stop the transaction before any data is added.
BEGIN;
CREATE SCHEMA pipeline_demo;
CREATE SCHEMA reporting;

CREATE TABLE pipeline_demo.sales_data AS
SELECT 1::integer AS "Product_ID", '2026-01-01'::text AS "Sale_Date",
       ' A '::text AS "Sales_Rep", 'West'::text AS "Region",
       12.25::real AS "Sales_Amount", 2::integer AS "Quantity_Sold",
       'Tools'::text AS "Product_Category", 3::integer AS "Unit_Cost",
       7::integer AS "Unit_Price", 'New'::text AS "Customer_Type",
       0.125::real AS "Discount", 'Cash'::text AS "Payment_Method",
       'Web'::text AS "Sales_Channel", 'West A'::text AS "Region_and_Sales_Rep"
FROM generate_series(1, 2);

CREATE TABLE pipeline_demo.transactions AS
SELECT i::text AS transaction_id, '2026-01-01'::text AS transaction_date,
       'C'::text AS customer_id, 'M'::text AS merchant, 'Tools'::text AS category,
       10::integer AS amount,
       CASE i WHEN 0 THEN ' success ' WHEN 1 THEN 'FAILED' ELSE 'REFUNDED' END AS status
FROM generate_series(0, 2) AS t(i);
COMMIT;

SELECT count(*) AS sales_lines, sum("Sales_Amount") AS total_sales
FROM pipeline_demo.sales_data;
SELECT count(*) AS transactions FROM pipeline_demo.transactions;
