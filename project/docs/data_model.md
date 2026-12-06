# Модель данных

Проект: аналитика для игрового магазина на данных Steam.

## Слои

```
orders.csv ─┐
games.csv  ─┼─> sarieva_stg ──> sarieva_ods ──> sarieva_datamart ──> ClickHouse (sarieva)
Steam API  ─┘    как есть,       чистые           витрины               копия dm_daily_sales
                 всё text        типы, ключи
```

| Слой | Схема | Что лежит | Кто заполняет |
|---|---|---|---|
| stg | `sarieva_stg` | данные «как есть»: все колонки `text` + `_ds`, `_source_file`, `_loaded_at`; журнал `etl_load_log` | DAG `final_sarieva_pipeline` |
| ods | `sarieva_ods` | очищенные данные: правильные типы, первичный ключ, без дублей | DAG `final_sarieva_pipeline` |
| datamart | `sarieva_datamart` | витрины для ответов на вопросы магазина | DAG `final_sarieva_datamart` |
| ClickHouse | база `sarieva` | копия витрины `dm_daily_sales` (месяц ds заменяется целиком) | DAG `final_sarieva_datamart` |

## Таблицы, зерно и ключи

Зерно — что означает одна строка таблицы.

| Таблица | Зерно (одна строка =) | Ключ | Как загружается за дату ds |
|---|---|---|---|
| `stg_orders` | строка из orders.csv | нет (могут быть дубли) | удалить строки `_ds = ds`, вставить заказы этого дня |
| `stg_games` | строка из games.csv | нет | удалить `_ds = ds`, вставить весь файл |
| `stg_steam` | ответ API (онлайн) по одной игре | нет | удалить `_ds = ds`, вставить ответы по всем играм |
| `etl_load_log` | один запуск одной задачи | `id` | добавляется строка на каждый запуск |
| `ods_orders` | один заказ | `order_id` | upsert (вставить или обновить) |
| `ods_games` | одна игра | `appid` | upsert |
| `ods_steam` | одна игра за один день | `(appid, snapshot_date)` | upsert |
| `dm_daily_sales` | один день | `sales_date` | пересчитать все дни месяца, в который входит ds |
| `dm_genre_month` | месяц × жанр | `(month, genre)` | пересчитать весь месяц, в который входит ds |

## Что делает слой ods с «грязными» данными

- убирает пробелы по краям (`trim`) и приводит статус к нижнему регистру: ` PAID ` → `paid`;
- оставляет только допустимые статусы: `paid`, `refunded`, `pending`;
- пустой `customer_id` превращает в `NULL`;
- приводит типы: `order_ts` → `timestamp`, `price_usd` → `numeric(10,2)`, id → `integer`/`bigint`;
- убирает дубли: если строка заказа пришла дважды, остаётся одна (`distinct on (order_id)`), а первичный ключ не даёт появиться дублю при повторном запуске.

## Витрины и определения метрик

### dm_daily_sales — продажи по дням

Вопрос: **сколько магазин заработал в конкретный день и сколько было возвратов?**

| Метрика | Определение |
|---|---|
| `orders_total` | все заказы за день (любой статус) |
| `orders_paid` / `orders_refunded` / `orders_pending` | число заказов с этим статусом |
| `revenue_usd` | **выручка** = сумма `price_usd` заказов со статусом `paid` |
| `refunds_usd` | сумма `price_usd` заказов со статусом `refunded` |
| `avg_check_usd` | средний чек = `revenue_usd / orders_paid` |
| `customers` | число разных покупателей с оплаченным заказом |
| `players_online` | **из Steam API**: сумма онлайна всех игр каталога на момент загрузки за этот день |

Пример запроса без JOIN: `select revenue_usd from sarieva_datamart.dm_daily_sales where sales_date = '2026-10-15';`

### dm_genre_month — продажи по жанрам за месяц

Вопрос: **какой жанр приносит больше всего выручки в этом месяце и насколько популярны игры этого жанра?**

| Метрика | Определение |
|---|---|
| `orders_paid` | число оплаченных заказов игр жанра за месяц |
| `revenue_usd` | выручка — **то же определение**, что в `dm_daily_sales` |
| `refunds_usd` | сумма возвратов |
| `games_sold` | сколько разных игр жанра было продано |
| `avg_players_online` | **из Steam API**: онлайн игр жанра — средний онлайн каждой игры за месяц, сложенный по играм жанра |

Пример запроса без JOIN: `select genre, revenue_usd from sarieva_datamart.dm_genre_month where month = '2026-10-01' order by revenue_usd desc;`

### Сверка двух витрин

Выручка за месяц одинакова в обеих витринах: определение одно, и обе витрины
пересчитывают один и тот же месяц из ods (даже если дни загружались не по порядку):

```sql
select sum(revenue_usd) from sarieva_datamart.dm_daily_sales
where sales_date >= '2026-10-01' and sales_date < '2026-11-01';

select sum(revenue_usd) from sarieva_datamart.dm_genre_month
where month = '2026-10-01';
```

DAG витрин проверяет это автоматически (задача `check_datamart`).

## Ограничения данных

- Заказы сгенерированы (см. `docs/dataset_passport.md`), поэтому выводы о продажах иллюстрируют работу хранилища, а не реальный рынок.
- Steam API отдаёт только **текущий** онлайн. При загрузке за прошлую дату в `stg_steam` сохраняется снимок на момент загрузки.
- Отзывы (`store.steampowered.com/appreviews`) в проекте не загружаются: магазин Steam перенаправляет
  запросы со стенда на главную страницу (HTTP 302). Колонки отзывов в `stg_steam` и `ods_steam` остаются пустыми.