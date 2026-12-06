-- =====================================================================
-- 01_create_schemas.sql
-- Схемы и таблицы слоёв stg и ods + журнал загрузок.
-- Можно запускать сколько угодно раз: "if not exists" ничего не сломает.
-- =====================================================================

create schema if not exists sarieva_stg;
create schema if not exists sarieva_ods;
create schema if not exists sarieva_datamart;


-- ---------------------------------------------------------------------
-- СЛОЙ STG: данные "как есть". Все колонки text, плюс служебные:
--   _ds          - за какую дату загружено
--   _source_file - откуда пришло (имя файла или адрес API)
--   _loaded_at   - когда загружено
-- ---------------------------------------------------------------------

-- заказы из orders.csv (событие: загружаем за дату ds)
create table if not exists sarieva_stg.stg_orders (
    order_id      text,
    order_ts      text,
    customer_id   text,
    appid         text,
    price_usd     text,
    status        text,
    _ds           date        not null,
    _source_file  text        not null,
    _loaded_at    timestamptz not null default now()
);

-- каталог игр из games.csv (справочник: загружаем целиком)
create table if not exists sarieva_stg.stg_games (
    appid         text,
    name          text,
    genre         text,
    is_free       text,
    price_usd     text,
    release_date  text,
    _ds           date        not null,
    _source_file  text        not null,
    _loaded_at    timestamptz not null default now()
);

-- ответ Steam API: онлайн и отзывы по каждой игре (за дату ds)
create table if not exists sarieva_stg.stg_steam (
    appid              text,
    player_count       text,
    review_score_desc  text,
    total_positive     text,
    total_negative     text,
    total_reviews      text,
    _ds                date        not null,
    _source_file       text        not null,
    _loaded_at         timestamptz not null default now()
);

-- журнал: одна строка на каждый запуск каждой задачи
create table if not exists sarieva_stg.etl_load_log (
    id           bigserial primary key,
    dag_id       text,
    task_id      text,
    source       text,
    ds           date,
    started_at   timestamptz,
    finished_at  timestamptz,
    status       text,          -- running / success / failed
    rows_count   integer,
    error_text   text
);


-- ---------------------------------------------------------------------
-- СЛОЙ ODS: очищенные данные. Правильные типы, первичный ключ, без дублей.
-- ---------------------------------------------------------------------

create table if not exists sarieva_ods.ods_orders (
    order_id     bigint primary key,
    order_ts     timestamp     not null,
    order_date   date          not null,
    customer_id  integer,                     -- может быть пустым в источнике
    appid        integer       not null,
    price_usd    numeric(10,2) not null,
    status       text          not null,      -- paid / refunded / pending
    _ds          date          not null,
    _updated_at  timestamptz   not null default now()
);

create table if not exists sarieva_ods.ods_games (
    appid         integer primary key,
    name          text          not null,
    genre         text          not null,
    is_free       boolean       not null,
    price_usd     numeric(10,2) not null,
    release_date  text,
    _ds           date          not null,
    _updated_at   timestamptz   not null default now()
);

create table if not exists sarieva_ods.ods_steam (
    appid             integer not null,
    snapshot_date     date    not null,
    player_count      integer,
    review_score_desc text,
    total_positive    integer,
    total_negative    integer,
    total_reviews     integer,
    positive_pct      numeric(5,1),
    _updated_at       timestamptz not null default now(),
    primary key (appid, snapshot_date)
);