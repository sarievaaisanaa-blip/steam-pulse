-- Проверка: витрина из dbt совпадает с витриной из DAG за все дни, которые посчитал DAG.
-- Тест пройден, если запрос не вернул ни одной строки.
select
    d.sales_date,
    d.revenue_usd as dag_revenue,
    b.revenue_usd as dbt_revenue,
    d.orders_total as dag_orders,
    b.orders_total as dbt_orders
from {{ source('datamart', 'dm_daily_sales') }} d
left join {{ ref('dm_daily_sales_dbt') }} b using (sales_date)
where b.sales_date is null
   or d.revenue_usd  <> b.revenue_usd
   or d.orders_total <> b.orders_total
   or d.orders_paid  <> b.orders_paid
