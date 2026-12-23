-- In-product dbt model for the first-run fixture.
-- After the load, read the source name and table name from Models.
-- Predicted names when the upload is "First Run Orders" and the file is orders.csv:
--   schema / source: first_run_orders
--   table: orders
-- If Models shows different names, use those names and keep this SELECT.

select
    count(*) as paid_order_rows,
    sum(amount) as paid_sales_total
from {{ source('first_run_orders', 'orders') }}
where status = 'paid'
