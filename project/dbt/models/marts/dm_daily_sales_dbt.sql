-- Витрина «продажи по дням» — та же логика, что в DAG final_sarieva_datamart,
-- но описана как dbt-модель. Зерно: один день.
with orders as (
    select * from {{ ref('src_orders') }}
),

daily as (
    select
        order_date                                                    as sales_date,
        count(*)                                                      as orders_total,
        count(*) filter (where status = 'paid')                       as orders_paid,
        count(*) filter (where status = 'refunded')                   as orders_refunded,
        count(*) filter (where status = 'pending')                    as orders_pending,
        coalesce(sum(price_usd) filter (where status = 'paid'), 0)     as revenue_usd,
        coalesce(sum(price_usd) filter (where status = 'refunded'), 0) as refunds_usd,
        round(avg(price_usd) filter (where status = 'paid'), 2)       as avg_check_usd,
        count(distinct customer_id) filter (where status = 'paid')    as customers
    from orders
    group by order_date
)

select
    d.*,
    s.players_online
from daily d
left join {{ ref('src_steam') }} s
    on s.snapshot_date = d.sales_date
