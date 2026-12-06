"""
DAG: final_sarieva_datamart  (DAG витрин финального проекта)

Запускается НЕ по расписанию, а основным DAG final_sarieva_pipeline,
за ту же дату (Logical date), после того как готов слой ods.

  dm_daily_sales  -> витрина по дням: пересчитываются все дни месяца, в который входит ds
  dm_genre_month  -> витрина месяц × жанр: пересчитывается месяц, в который входит ds
  check_datamart  -> проверки: суммы выручки в двух витринах и в ods совпадают
  to_clickhouse   -> копия dm_daily_sales за месяц ds в ClickHouse (без дублей)

Обе витрины пересчитывают ОДИН И ТОТ ЖЕ месяц из ods, поэтому их суммы всегда
совпадают, даже если дни загружались не по порядку.
Идемпотентность: строки за месяц сначала удаляются, потом считаются заново,
поэтому повторный запуск не меняет число строк.
"""

from contextlib import contextmanager
from datetime import timedelta

import pendulum

from airflow.decorators import task
from airflow.hooks.base import BaseHook
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from _lib.tenant import student_dag

PG_CONN_ID = "aiacademy_pg_sarieva"
CH_CONN_ID = "aiacademy_ch_sarieva"
DAG_ID = "final_sarieva_datamart"


# ---------------------------------------------------------------------------
# Вспомогательное: подключения и журнал загрузок (как в основном DAG)
# ---------------------------------------------------------------------------
def get_conn():
    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


def get_clickhouse():
    """Подключение к ClickHouse по адресу из Airflow Connection (секреты хранятся там)."""
    import clickhouse_connect

    uri = BaseHook.get_connection(CH_CONN_ID).get_uri().split("?")[0]
    return clickhouse_connect.get_client(dsn=uri)


@contextmanager
def etl_log(source):
    ctx = get_current_context()
    conn = get_conn()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(
        """insert into sarieva_stg.etl_load_log
               (dag_id, task_id, source, ds, started_at, status)
           values (%s, %s, %s, %s, now(), 'running')
           returning id""",
        (DAG_ID, ctx["task"].task_id, source, ctx["ds"]),
    )
    log_id = cur.fetchone()[0]
    state = {"rows": 0}
    try:
        yield state
    except Exception as e:
        cur.execute(
            """update sarieva_stg.etl_load_log
               set finished_at = now(), status = 'failed', error_text = %s
               where id = %s""",
            (str(e)[:2000], log_id),
        )
        raise
    else:
        cur.execute(
            """update sarieva_stg.etl_load_log
               set finished_at = now(), status = 'success', rows_count = %s
               where id = %s""",
            (state["rows"], log_id),
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# SQL витрин
# ---------------------------------------------------------------------------
SQL_DAILY_SALES = """
delete from sarieva_datamart.dm_daily_sales
where date_trunc('month', sales_date) = date_trunc('month', %(ds)s::date);

insert into sarieva_datamart.dm_daily_sales
       (sales_date, orders_total, orders_paid, orders_refunded, orders_pending,
        revenue_usd, refunds_usd, avg_check_usd, customers, players_online)
select o.order_date,
       count(*),
       count(*) filter (where o.status = 'paid'),
       count(*) filter (where o.status = 'refunded'),
       count(*) filter (where o.status = 'pending'),
       coalesce(sum(o.price_usd) filter (where o.status = 'paid'), 0),
       coalesce(sum(o.price_usd) filter (where o.status = 'refunded'), 0),
       round(avg(o.price_usd) filter (where o.status = 'paid'), 2),
       count(distinct o.customer_id) filter (where o.status = 'paid'),
       s.players_online
from sarieva_ods.ods_orders o
left join (
    select snapshot_date, sum(player_count) as players_online
    from sarieva_ods.ods_steam
    group by snapshot_date
) s on s.snapshot_date = o.order_date
where date_trunc('month', o.order_date) = date_trunc('month', %(ds)s::date)
group by o.order_date, s.players_online;
"""

SQL_GENRE_MONTH = """
delete from sarieva_datamart.dm_genre_month
where month = date_trunc('month', %(ds)s::date)::date;

insert into sarieva_datamart.dm_genre_month
       (month, genre, orders_paid, revenue_usd, refunds_usd, games_sold, avg_players_online)
with m as (
    select date_trunc('month', %(ds)s::date)::date as month
),
sales as (
    select g.genre,
           count(*) filter (where o.status = 'paid')                    as orders_paid,
           coalesce(sum(o.price_usd) filter (where o.status = 'paid'), 0)     as revenue_usd,
           coalesce(sum(o.price_usd) filter (where o.status = 'refunded'), 0) as refunds_usd,
           count(distinct o.appid) filter (where o.status = 'paid')     as games_sold
    from sarieva_ods.ods_orders o
    join sarieva_ods.ods_games g using (appid)
    cross join m
    where o.order_date >= m.month
      and o.order_date <  m.month + interval '1 month'
    group by g.genre
),
players as (
    -- онлайн жанра: сначала средний онлайн каждой игры за месяц,
    -- потом сумма по играм жанра
    select g.genre, round(sum(p.avg_players))::bigint as avg_players_online
    from (
        select appid, avg(player_count) as avg_players
        from sarieva_ods.ods_steam cross join m
        where snapshot_date >= m.month
          and snapshot_date <  m.month + interval '1 month'
        group by appid
    ) p
    join sarieva_ods.ods_games g using (appid)
    group by g.genre
)
select m.month, s.genre, s.orders_paid, s.revenue_usd, s.refunds_usd,
       s.games_sold, p.avg_players_online
from sales s
cross join m
left join players p using (genre);
"""


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with student_dag(
    __file__,
    dag_id=DAG_ID,
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    schedule=None,         # запускается только основным DAG
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["final", "sarieva"],
) as dag:

    start = BashOperator(
        task_id="start",
        bash_command="echo 'Витрины за дату {{ ds }}'",
    )

    @task
    def dm_daily_sales():
        ds = get_current_context()["ds"]
        with etl_log("sarieva_ods.ods_orders") as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(SQL_DAILY_SALES, {"ds": ds})
                log["rows"] = cur.rowcount
            print(f"dm_daily_sales за месяц {ds[:7]}: {log['rows']} строк (дней)")

    @task
    def dm_genre_month():
        ds = get_current_context()["ds"]
        with etl_log("sarieva_ods.ods_orders + ods_games + ods_steam") as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(SQL_GENRE_MONTH, {"ds": ds})
                log["rows"] = cur.rowcount
            print(f"dm_genre_month за месяц {ds[:7]}: {log['rows']} строк (жанров)")

    @task
    def check_datamart():
        """
        Проверки качества витрин:
          - ключи не пустые (уникальность гарантирует primary key)
          - выручка за день ds в витрине = выручке из ods
          - выручка за месяц одинакова в двух витринах
        """
        ds = get_current_context()["ds"]
        with etl_log("sarieva_datamart") as log:
            problems = []
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    "select count(*) from sarieva_datamart.dm_genre_month "
                    "where month is null or genre is null or revenue_usd is null"
                )
                if cur.fetchone()[0]:
                    problems.append("пустые ключи или выручка в dm_genre_month")

                cur.execute(
                    """select
                         (select revenue_usd from sarieva_datamart.dm_daily_sales
                           where sales_date = %(ds)s),
                         (select coalesce(sum(price_usd), 0) from sarieva_ods.ods_orders
                           where order_date = %(ds)s and status = 'paid')""",
                    {"ds": ds},
                )
                dm_day, ods_day = cur.fetchone()
                print(f"выручка за {ds}: витрина {dm_day}, ods {ods_day}")
                if dm_day != ods_day:
                    problems.append(f"выручка за {ds}: витрина {dm_day} != ods {ods_day}")

                cur.execute(
                    """select
                         (select coalesce(sum(revenue_usd), 0)
                            from sarieva_datamart.dm_daily_sales
                           where date_trunc('month', sales_date) = date_trunc('month', %(ds)s::date)),
                         (select coalesce(sum(revenue_usd), 0)
                            from sarieva_datamart.dm_genre_month
                           where month = date_trunc('month', %(ds)s::date)::date)""",
                    {"ds": ds},
                )
                by_day, by_genre = cur.fetchone()
                print(f"выручка за месяц {ds[:7]}: по дням {by_day}, по жанрам {by_genre}")
                if by_day != by_genre:
                    problems.append(
                        f"выручка за месяц {ds[:7]}: по дням {by_day} != по жанрам {by_genre}"
                    )

            log["rows"] = len(problems)
            if problems:
                raise ValueError("Проверки витрин не пройдены: " + "; ".join(problems))
            print("Проверки витрин пройдены")

    @task
    def to_clickhouse():
        """
        Копия витрины dm_daily_sales в ClickHouse (база sarieva, та же таблица)
        за месяц, в который входит ds. Без дублей: строки этого месяца
        сначала удаляются, потом вставляются заново.
        """
        ds = get_current_context()["ds"]
        with etl_log("sarieva_datamart.dm_daily_sales") as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    """select sales_date, orders_total, orders_paid, orders_refunded,
                              orders_pending, revenue_usd, refunds_usd, avg_check_usd,
                              customers, players_online
                       from sarieva_datamart.dm_daily_sales
                       where date_trunc('month', sales_date) = date_trunc('month', %s::date)
                       order by sales_date""",
                    (ds,),
                )
                rows = cur.fetchall()

            ch = get_clickhouse()
            ch.command(
                """
                CREATE TABLE IF NOT EXISTS dm_daily_sales (
                    sales_date       Date,
                    orders_total     UInt32,
                    orders_paid      UInt32,
                    orders_refunded  UInt32,
                    orders_pending   UInt32,
                    revenue_usd      Decimal(12, 2),
                    refunds_usd      Decimal(12, 2),
                    avg_check_usd    Nullable(Decimal(10, 2)),
                    customers        UInt32,
                    players_online   Nullable(UInt64)
                )
                ENGINE = MergeTree
                ORDER BY sales_date
                """
            )
            month_filter = f"toStartOfMonth(sales_date) = toStartOfMonth(toDate('{ds}'))"
            # убираем старую копию этого месяца (mutations_sync=1 - ждём, пока удалится)
            ch.command(
                f"ALTER TABLE dm_daily_sales DELETE WHERE {month_filter}",
                settings={"mutations_sync": 1},
            )
            if rows:
                ch.insert(
                    "dm_daily_sales",
                    rows,
                    column_names=[
                        "sales_date", "orders_total", "orders_paid", "orders_refunded",
                        "orders_pending", "revenue_usd", "refunds_usd", "avg_check_usd",
                        "customers", "players_online",
                    ],
                )

            # сверка: в ClickHouse за месяц столько же дней и та же выручка
            n, revenue = ch.query(
                f"SELECT count(), sum(revenue_usd) FROM dm_daily_sales WHERE {month_filter}"
            ).result_rows[0]
            ch.close()
            pg_revenue = sum(r[5] for r in rows)
            print(f"ClickHouse за месяц {ds[:7]}: дней {n}, выручка {revenue} (Postgres {pg_revenue})")
            if n != len(rows) or revenue != pg_revenue:
                raise ValueError(f"Копия в ClickHouse не совпадает: {n} строк, {revenue}")
            log["rows"] = n

    daily = dm_daily_sales()
    genre = dm_genre_month()
    check = check_datamart()
    ch_copy = to_clickhouse()

    start >> [daily, genre] >> check >> ch_copy

final_sarieva_datamart_dag = dag