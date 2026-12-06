-- Заказы из ods: только нужные для витрины колонки
select
    order_id,
    order_date,
    customer_id,
    appid,
    price_usd,
    status
from {{ source('ods', 'ods_orders') }}
