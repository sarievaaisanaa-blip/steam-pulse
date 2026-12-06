-- =====================================================================
-- 02_create_datamart.sql
-- Витрины слоя datamart. Можно запускать сколько угодно раз.
-- Определения метрик: docs/data_model.md
-- =====================================================================

create schema if not exists sarieva_datamart;

-- Витрина 1. Продажи по дням. Зерно: один день.
create table if not exists sarieva_datamart.dm_daily_sales (
    sales_date        date primary key,
    orders_total      integer       not null,  -- все заказы за день
    orders_paid       integer       not null,  -- оплаченные
    orders_refunded   integer       not null,  -- возвраты
    orders_pending    integer       not null,  -- ждут оплаты
    revenue_usd       numeric(12,2) not null,  -- выручка: сумма оплаченных заказов
    refunds_usd       numeric(12,2) not null,  -- сумма возвратов
    avg_check_usd     numeric(10,2),           -- средний чек оплаченного заказа
    customers         integer       not null,  -- разных покупателей с оплатой
    players_online    bigint,                  -- Steam API: онлайн во всех играх каталога
    _updated_at       timestamptz   not null default now()
);

-- Витрина 2. Продажи по жанрам за месяц. Зерно: месяц × жанр.
create table if not exists sarieva_datamart.dm_genre_month (
    month             date          not null,  -- первое число месяца
    genre             text          not null,
    orders_paid       integer       not null,
    revenue_usd       numeric(12,2) not null,  -- то же определение, что в dm_daily_sales
    refunds_usd       numeric(12,2) not null,
    games_sold        integer       not null,  -- сколько разных игр жанра продано
    avg_players_online bigint,                 -- Steam API: средний онлайн игр жанра за месяц
    _updated_at       timestamptz   not null default now(),
    primary key (month, genre)
);
