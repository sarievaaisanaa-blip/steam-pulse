"""
DAG: final_sarieva_pipeline  (основной DAG финального проекта)

Проект: аналитика для игрового магазина на данных Steam.

За дату ds (Logical date) делает:

  load_games  -> stg_games   справочник games.csv, целиком
  load_orders -> stg_orders  события orders.csv, только заказы за ds
  load_steam  -> stg_steam   ответ Steam Web API (онлайн) по каждой игре из справочника

  ods_games / ods_orders / ods_steam  -> чистка, типы, ключи, без дублей
  check_ods   -> проверки качества слоя ods
  trigger_datamart -> запускает DAG витрин final_sarieva_datamart за ту же дату

Свойства:
  * Идемпотентность: повторный запуск за ту же дату не создаёт дублей
    (в stg строки за ds сначала удаляются, в ods - upsert по первичному ключу).
  * Журнал: каждая задача пишет строку в sarieva_stg.etl_load_log.
  * Секреты: подключение к базе только через Airflow Connection aiacademy_pg_sarieva.
  * API: таймаут и повторы; если хоть одна игра не получена - задача падает,
    в stg_steam ничего не пишется (частичных данных нет).
"""

import csv
import time
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path

import pendulum
import requests
from psycopg2.extras import execute_values

from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from _lib.tenant import student_dag

PG_CONN_ID = "aiacademy_pg_sarieva"
DAG_ID = "final_sarieva_pipeline"

# файлы лежат в project/data, а этот DAG - в project/dag
DATA_DIR = Path(__file__).resolve().parent.parent / "data"

HEADERS = {"User-Agent": "Mozilla/5.0 (student data engineering project)"}
ALLOWED_STATUSES = ("paid", "refunded", "pending")


# ---------------------------------------------------------------------------
# Вспомогательное: подключение и журнал загрузок
# ---------------------------------------------------------------------------
def get_conn():
    """Подключение к Postgres через Airflow Connection (пароль хранится только там)."""
    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


@contextmanager
def etl_log(source):
    """
    Пишет в журнал строку о запуске задачи:
      в начале - status='running', в конце - 'success' и число строк,
      при ошибке - 'failed' и текст ошибки (и ошибка идёт дальше, задача падает).
    Использование:
        with etl_log("orders.csv") as log:
            ...
            log["rows"] = 123
    """
    ctx = get_current_context()
    conn = get_conn()
    conn.autocommit = True  # журнал пишется сразу, даже если сама задача упадёт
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


def get_json(url, params):
    """
    GET-запрос с таймаутом и четырьмя попытками. Паузы между попытками растут
    (5, 10, 20 секунд): если Steam временно ограничил частые запросы,
    ему нужно время. Если все попытки неудачны - ошибка с началом ответа.
    """
    last_error = None
    for attempt in range(1, 5):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=20)
            resp.raise_for_status()
            try:
                return resp.json()
            except ValueError:
                raise ValueError(
                    f"ответ не JSON (статус {resp.status_code}): {resp.text[:150]!r}"
                )
        except (requests.RequestException, ValueError) as e:
            last_error = e
            if attempt < 4:
                time.sleep(5 * 2 ** (attempt - 1))
    raise RuntimeError(f"API не ответил после 4 попыток: {url} {params}: {last_error}")


# ---------------------------------------------------------------------------
# SQL слоя ods: чистка, приведение типов, удаление дублей, upsert
# ---------------------------------------------------------------------------
SQL_ODS_GAMES = """
insert into sarieva_ods.ods_games
       (appid, name, genre, is_free, price_usd, release_date, _ds)
select distinct on (appid)
       trim(appid)::integer,
       trim(name),
       trim(genre),
       lower(trim(is_free)) in ('true', 't', '1'),
       trim(price_usd)::numeric(10,2),
       nullif(trim(release_date), ''),
       _ds
from sarieva_stg.stg_games
where _ds = %(ds)s
  and trim(appid) ~ '^[0-9]+$'
order by appid, _loaded_at desc
on conflict (appid) do update
set name = excluded.name,
    genre = excluded.genre,
    is_free = excluded.is_free,
    price_usd = excluded.price_usd,
    release_date = excluded.release_date,
    _ds = excluded._ds,
    _updated_at = now()
"""

SQL_ODS_ORDERS = """
insert into sarieva_ods.ods_orders
       (order_id, order_ts, order_date, customer_id, appid, price_usd, status, _ds)
select distinct on (order_id)
       order_id, order_ts, order_ts::date, customer_id, appid, price_usd, status, _ds
from (
    select trim(order_id)::bigint                 as order_id,
           trim(order_ts)::timestamp              as order_ts,
           nullif(trim(customer_id), '')::integer as customer_id,
           trim(appid)::integer                   as appid,
           trim(price_usd)::numeric(10,2)         as price_usd,
           lower(trim(status))                    as status,
           _ds,
           _loaded_at
    from sarieva_stg.stg_orders
    where _ds = %(ds)s
      and trim(order_id) ~ '^[0-9]+$'
) s
where status in ('paid', 'refunded', 'pending')
order by order_id, _loaded_at desc
on conflict (order_id) do update
set order_ts = excluded.order_ts,
    order_date = excluded.order_date,
    customer_id = excluded.customer_id,
    appid = excluded.appid,
    price_usd = excluded.price_usd,
    status = excluded.status,
    _ds = excluded._ds,
    _updated_at = now()
"""

SQL_ODS_STEAM = """
insert into sarieva_ods.ods_steam
       (appid, snapshot_date, player_count, review_score_desc,
        total_positive, total_negative, total_reviews, positive_pct)
select distinct on (appid)
       trim(appid)::integer,
       _ds,
       nullif(trim(player_count), '')::integer,
       nullif(trim(review_score_desc), ''),
       nullif(trim(total_positive), '')::integer,
       nullif(trim(total_negative), '')::integer,
       nullif(trim(total_reviews), '')::integer,
       round(100.0 * nullif(trim(total_positive), '')::integer
                   / nullif(nullif(trim(total_reviews), '')::integer, 0), 1)
from sarieva_stg.stg_steam
where _ds = %(ds)s
  and trim(appid) ~ '^[0-9]+$'
order by appid, _loaded_at desc
on conflict (appid, snapshot_date) do update
set player_count = excluded.player_count,
    review_score_desc = excluded.review_score_desc,
    total_positive = excluded.total_positive,
    total_negative = excluded.total_negative,
    total_reviews = excluded.total_reviews,
    positive_pct = excluded.positive_pct,
    _updated_at = now()
"""


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with student_dag(
    __file__,
    dag_id=DAG_ID,
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    schedule="@daily",
    catchup=True,          # при включении загрузит все дни с 1 сентября по порядку
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["final", "sarieva"],
) as dag:

    start = BashOperator(
        task_id="start",
        bash_command="echo 'Загрузка за дату {{ ds }}'",
    )

    # ---------------- слой stg: данные "как есть" ----------------

    @task
    def load_games():
        """Справочник: весь games.csv, все колонки как текст."""
        ds = get_current_context()["ds"]
        path = DATA_DIR / "games.csv"
        with etl_log(path.name) as log:
            with open(path, encoding="utf-8") as f:
                rows = [
                    (r["appid"], r["name"], r["genre"], r["is_free"],
                     r["price_usd"], r["release_date"], ds, path.name)
                    for r in csv.DictReader(f)
                ]
            with get_conn() as conn, conn.cursor() as cur:
                # идемпотентность: сначала убираем то, что уже загружали за эту дату
                cur.execute("delete from sarieva_stg.stg_games where _ds = %s", (ds,))
                execute_values(
                    cur,
                    """insert into sarieva_stg.stg_games
                           (appid, name, genre, is_free, price_usd, release_date,
                            _ds, _source_file)
                       values %s""",
                    rows,
                )
            log["rows"] = len(rows)
            print(f"stg_games за {ds}: {len(rows)} строк")

    @task
    def load_orders():
        """События: из orders.csv только заказы с датой ds, все колонки как текст."""
        ds = get_current_context()["ds"]
        path = DATA_DIR / "orders.csv"
        with etl_log(path.name) as log:
            with open(path, encoding="utf-8") as f:
                rows = [
                    (r["order_id"], r["order_ts"], r["customer_id"], r["appid"],
                     r["price_usd"], r["status"], ds, path.name)
                    for r in csv.DictReader(f)
                    if r["order_ts"].strip()[:10] == ds
                ]
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute("delete from sarieva_stg.stg_orders where _ds = %s", (ds,))
                if rows:
                    execute_values(
                        cur,
                        """insert into sarieva_stg.stg_orders
                               (order_id, order_ts, customer_id, appid, price_usd,
                                status, _ds, _source_file)
                           values %s""",
                        rows,
                    )
            log["rows"] = len(rows)
            print(f"stg_orders за {ds}: {len(rows)} строк")

    @task(retries=2, retry_delay=timedelta(minutes=1))
    def load_steam():
        """
        Steam Web API по каждой игре из справочника: онлайн игроков.
        Сначала собираем ВСЁ в память; если хоть одна игра не получена - падаем
        до записи в базу, поэтому частичных данных в stg_steam не бывает.
        Адрес API можно поменять через Airflow Variable (для проверки НФТ-4).

        Колонки отзывов в stg_steam не заполняются: магазин Steam
        (store.steampowered.com/appreviews) перенаправляет запросы со стенда
        на главную страницу (HTTP 302), поэтому отзывы в проекте не используются.
        """
        ds = get_current_context()["ds"]
        api_url = Variable.get(
            "sarieva_steam_api_url", default_var="https://api.steampowered.com"
        )
        players_url = f"{api_url}/ISteamUserStats/GetNumberOfCurrentPlayers/v1/"

        with etl_log(players_url) as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(
                    """select distinct trim(appid) from sarieva_stg.stg_games
                       where _ds = %s order by 1""",
                    (ds,),
                )
                appids = [r[0] for r in cur.fetchall()]
            if not appids:
                raise ValueError(f"В stg_games нет игр за {ds}: сначала load_games")

            rows = []
            for appid in appids:
                players = get_json(players_url, {"appid": appid}).get("response", {})
                if "player_count" not in players:
                    raise ValueError(f"appid={appid}: в ответе API нет player_count: {players}")
                rows.append((
                    appid,
                    str(players["player_count"]),
                    None, None, None, None,   # отзывы не загружаются (см. выше)
                    ds,
                    players_url,
                ))
                time.sleep(0.5)  # бережём API

            with get_conn() as conn, conn.cursor() as cur:
                cur.execute("delete from sarieva_stg.stg_steam where _ds = %s", (ds,))
                execute_values(
                    cur,
                    """insert into sarieva_stg.stg_steam
                           (appid, player_count, review_score_desc, total_positive,
                            total_negative, total_reviews, _ds, _source_file)
                       values %s""",
                    rows,
                )
            log["rows"] = len(rows)
            print(f"stg_steam за {ds}: {len(rows)} строк")

    # ---------------- слой ods: чистые данные ----------------

    def run_ods(table, sql):
        ds = get_current_context()["ds"]
        with etl_log(f"sarieva_stg.stg_{table}") as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(sql, {"ds": ds})
                log["rows"] = cur.rowcount
            print(f"ods_{table} за {ds}: записано/обновлено {log['rows']} строк")

    @task
    def ods_games():
        run_ods("games", SQL_ODS_GAMES)

    @task
    def ods_orders():
        run_ods("orders", SQL_ODS_ORDERS)

    @task
    def ods_steam():
        run_ods("steam", SQL_ODS_STEAM)

    @task
    def check_ods():
        """Проверки качества ods: ключи не пустые, статусы допустимые, данные за ds есть."""
        ds = get_current_context()["ds"]
        checks = {
            "заказы с пустым order_id/appid/датой":
                "select count(*) from sarieva_ods.ods_orders "
                "where order_id is null or appid is null or order_date is null",
            "заказы с недопустимым статусом":
                "select count(*) from sarieva_ods.ods_orders "
                "where status not in ('paid', 'refunded', 'pending')",
            "заказы на игру, которой нет в каталоге":
                "select count(*) from sarieva_ods.ods_orders o "
                "left join sarieva_ods.ods_games g using (appid) where g.appid is null",
            "отрицательные цены":
                "select count(*) from sarieva_ods.ods_orders where price_usd < 0",
        }
        with etl_log("sarieva_ods") as log:
            problems = []
            with get_conn() as conn, conn.cursor() as cur:
                for name, sql in checks.items():
                    cur.execute(sql)
                    bad = cur.fetchone()[0]
                    print(f"{'OK ' if bad == 0 else 'ОШИБКА'} {name}: {bad}")
                    if bad:
                        problems.append(f"{name}: {bad}")

                cur.execute(
                    "select count(*) from sarieva_ods.ods_steam where snapshot_date = %s",
                    (ds,),
                )
                if cur.fetchone()[0] == 0:
                    problems.append(f"нет данных Steam API за {ds}")

                cur.execute("select count(*) from sarieva_ods.ods_orders")
                log["rows"] = cur.fetchone()[0]

            if problems:
                raise ValueError("Проверки качества не пройдены: " + "; ".join(problems))
            print(f"Все проверки пройдены, в ods_orders {log['rows']} строк")

    # ---------------- порядок задач ----------------
    games = load_games()
    orders = load_orders()
    steam = load_steam()

    o_games = ods_games()
    o_orders = ods_orders()
    o_steam = ods_steam()
    check = check_ods()

    start >> [games, orders]
    games >> steam              # API берёт список игр из stg_games
    games >> o_games
    orders >> o_orders
    steam >> o_steam
    # Запуск DAG витрин за ту же Logical date. Airflow добавляет к имени DAG
    # префикс студента (sarieva.), поэтому берём его из имени этого DAG.
    trigger_datamart = TriggerDagRunOperator(
        task_id="trigger_datamart",
        trigger_dag_id=dag.dag_id.replace(DAG_ID, "final_sarieva_datamart"),
        logical_date="{{ logical_date }}",
        reset_dag_run=True,         # повторный запуск за ту же дату перезапускает витрины
        wait_for_completion=True,   # ждём, пока витрины посчитаются
        poke_interval=15,
    )

    [o_games, o_orders, o_steam] >> check >> trigger_datamart

final_sarieva_pipeline_dag = dag
