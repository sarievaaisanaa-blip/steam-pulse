# Steam Pulse

**Хранилище данных игрового магазина: продажи, популярность и отзывы игр Steam**

Студентка: sarieva

Учебный магазин продаёт 30 реальных игр Steam. Хранилище собирает заказы магазина,
каталог игр и данные Steam API, проводит их через слои stg → ods → datamart и
отвечает на вопросы: сколько магазин заработал за день, какие жанры приносят больше
выручки, как продажи связаны с популярностью игр и отзывами.

## Архитектура

```
data/orders.csv ─┐                     final_sarieva_pipeline                 final_sarieva_datamart
data/games.csv  ─┼─> sarieva_stg ──────────> sarieva_ods ─────────────> sarieva_datamart ──> ClickHouse
Steam API       ─┘   (как есть, text)      (типы, ключи, без дублей)    (2 витрины)          (sarieva.dm_daily_sales)
                                                  ▲
sarieva.prices ── Debezium ── Kafka ── sink ──────┘  ods_prices (CDC)

dbt: модель dm_daily_sales_dbt + тесты поверх ods
```

## Структура папки

| Путь | Что внутри |
|---|---|
| `dag/final_sarieva_pipeline.py` | основной DAG: загрузка за дату ds в stg, чистка в ods, проверки, запуск DAG витрин |
| `dag/final_sarieva_datamart.py` | DAG витрин: dm_daily_sales, dm_genre_month, сверки, копия в ClickHouse |
| `data/` | исходные файлы `orders.csv` (заказы) и `games.csv` (каталог) |
| `sql/` | создание схем и таблиц |
| `dbt/` | dbt-модель витрины и тесты |
| `cdc/` | настройки коннекторов Debezium и sink |
| `docs/dataset_passport.md` | паспорт датасета |
| `docs/data_model.md` | слои, таблицы, зерно, ключи, определения метрик |
| `tools/make_csv.py` | скрипт, которым однажды созданы CSV (повторно не запускать) |

## Подключения (секреты только здесь)

В Airflow → Admin → Connections:

| Connection Id | Тип | Host | Порт | База / Schema | Login |
|---|---|---|---|---|---|
| `aiacademy_pg_sarieva` | Postgres | postgres | 5432 | aiacademy | sarieva |
| `aiacademy_ch_sarieva` | HTTP | clickhouse | 8123 | sarieva | admin |

Секретные значения вводятся только в самих подключениях. В коде, `profiles.yml`
и настройках коннекторов их нет.

## Как поднять проект с нуля

Все команды выполняются в терминале Jupyter. Команды `psql` спрашивают пароль Postgres.

**1. Создать схемы и таблицы**

```bash
cd ~/work/dags/project
psql -h postgres -U sarieva -d aiacademy -f sql/01_create_schemas.sql
psql -h postgres -U sarieva -d aiacademy -f sql/02_create_datamart.sql
```

**2. Создать подключения** `aiacademy_pg_sarieva` и `aiacademy_ch_sarieva` (таблица выше).

**3. Включить DAG в Airflow** — сначала `final_sarieva_datamart`, потом `final_sarieva_pipeline`.
Основной DAG сам загрузит все дни с 2026-09-01 (`catchup`). Чтобы загрузить одну дату:
▶ → Trigger DAG w/ config → Logical date → Trigger. DAG витрин запустится сам за ту же дату.

**4. Проверить результат**

```sql
-- stg: число строк = числу заказов в файле за эту дату
select count(*) from sarieva_stg.stg_orders where _ds = '2026-10-15';

-- ods: правильные типы и первичный ключ
\d sarieva_ods.ods_orders

-- журнал загрузок
select * from sarieva_stg.etl_load_log order by id desc limit 15;

-- витрины: выручка за месяц совпадает в двух витринах
select sum(revenue_usd) from sarieva_datamart.dm_daily_sales
where sales_date >= '2026-10-01' and sales_date < '2026-11-01';
select sum(revenue_usd) from sarieva_datamart.dm_genre_month where month = '2026-10-01';
```

ClickHouse (сумма должна совпасть с Postgres):

```sql
select sum(revenue_usd) from sarieva.dm_daily_sales;
```

## dbt

```bash
cd ~/work/dags/project/dbt
read -s SARIEVA_PG_PASS && export SARIEVA_PG_PASS   # ввести пароль Postgres (не отображается)
dbt build -s dm_daily_sales_dbt --profiles-dir .
```

Модель `dm_daily_sales_dbt` считает ту же витрину из ods через `ref()`.
Тесты: `unique`/`not_null` ключа, `accepted_values` статуса в источнике и
`assert_dbt_equals_dag_mart` — результат dbt совпадает с витриной из DAG.
Все тесты, включая тесты источников ods: `dbt build -s +dm_daily_sales_dbt --profiles-dir .`

## CDC

Таблица «базы сайта» `sarieva.prices` — текущие цены и скидки магазина.
Изменение строки за несколько секунд попадает через Debezium и Kafka в
`sarieva_ods.ods_prices`. Коннекторы: `prices-source-sarieva` и `sink-sarieva` (папка `cdc/`).

## Свойства проекта

| Требование | Как выполнено |
|---|---|
| Идемпотентность | stg: строки за ds удаляются и вставляются заново; ods: upsert по ключу; витрины и ClickHouse: пересчёт месяца, в который входит ds |
| Секреты | только Airflow Connections и переменная окружения для dbt; проверка `grep` по проекту ничего не находит |
| Внешний API | таймаут 20 с, 3 попытки на запрос, retries задачи; при ошибке в stg ничего не пишется |
| Журнал | каждая задача пишет строку в `sarieva_stg.etl_load_log` (running → success/failed) |
| Качество данных | `check_ods`, `check_datamart` в DAG и тесты dbt |

Проверка API при недоступном адресе: Admin → Variables → `sarieva_steam_api_url` =
`https://bad.invalid` → запустить основной DAG → `load_steam` красная, в `stg_steam` ничего лишнего.
После проверки переменную удалить.