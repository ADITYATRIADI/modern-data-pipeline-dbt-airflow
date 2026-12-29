select
    Product_ID as product_id,
    cast(trim(Sale_Date) as date) as sale_date,
    nullif(trim(Sales_Rep), '') as sales_rep,
    nullif(trim(Region), '') as region,
    cast(Sales_Amount as decimal(18, 2)) as sales_amount,
    Quantity_Sold as quantity_sold,
    nullif(trim(Product_Category), '') as product_category,
    cast(Unit_Cost as decimal(18, 2)) as unit_cost,
    cast(Unit_Price as decimal(18, 2)) as unit_price,
    nullif(trim(Customer_Type), '') as customer_type,
    cast(Discount as decimal(10, 6)) as discount,
    nullif(trim(Payment_Method), '') as payment_method,
    nullif(trim(Sales_Channel), '') as sales_channel,
    nullif(trim(Region_and_Sales_Rep), '') as region_and_sales_rep,
    ingestion_date
from {{ ref('bronze_sales_data') }}
