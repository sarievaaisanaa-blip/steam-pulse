-- =====================================================================
-- 03_create_cdc.sql
-- CDC: таблица «базы сайта» sarieva.prices и её копия sarieva_ods.ods_prices.
-- Запускать ПОСЛЕ первого успешного запуска основного DAG (нужен ods_games).
-- Можно запускать повторно.
-- =====================================================================

-- «База сайта»: текущие цены и скидки на сайте магазина, одна строка на игру
create schema if not exists sarieva;

create table if not exists sarieva.prices (
    appid             integer primary key,
    name              text          not null,
    price_usd         numeric(10,2) not null,
    discount_percent  integer       not null default 0
                      check (discount_percent between 0 and 100),
    updated_at        timestamptz   not null default now()
);

-- при любом изменении строки сайт сам ставит время изменения
create or replace function sarieva.set_updated_at() returns trigger
language plpgsql as $$
begin
    new.updated_at := now();
    return new;
end
$$;

create or replace trigger prices_set_updated_at
before update on sarieva.prices
for each row execute function sarieva.set_updated_at();

-- начальные цены берём из каталога (только платные игры)
insert into sarieva.prices (appid, name, price_usd)
select appid, name, price_usd
from sarieva_ods.ods_games
where price_usd > 0
on conflict (appid) do nothing;

-- публикация: список таблиц, изменения которых Postgres отдаёт Debezium
do $$
begin
    if not exists (select 1 from pg_publication where pubname = 'sarieva_prices_pub') then
        create publication sarieva_prices_pub for table sarieva.prices;
    end if;
end
$$;

-- Копия в ods: текущее состояние цен. Заполняет её sink-коннектор, а не DAG.
create table if not exists sarieva_ods.ods_prices (
    appid             integer primary key,
    name              text,
    price_usd         numeric(10,2),
    discount_percent  integer,
    updated_at        timestamptz
);
