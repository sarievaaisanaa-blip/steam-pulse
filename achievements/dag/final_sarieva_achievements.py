"""
DAG: final_sarieva_achievements  (дополнение к проекту, отдельный DAG)

Реальные данные Steam: какой % владельцев игры получил каждую ачивку.
Отвечает на вопрос «сколько игроков реально играют в игру всерьёз и доходят до конца».

Основные DAG проекта (final_sarieva_pipeline, final_sarieva_datamart) НЕ меняются:
у этого DAG свои таблицы, и его падение на них не влияет.

За дату ds делает:
  load_achievements   -> stg_achievements   ответ Steam API по каждой игре каталога
  ods_achievements    -> ods_achievements   чистка, типы, ключ, upsert
  dm_game_completion  -> витрина по играм: число ачивок, самая лёгкая / медианная / самая редкая
  check_completion    -> проверки качества

Свойства как у основного DAG:
  * идемпотентность (stg: удалить ds и вставить; ods и витрина: upsert / пересчёт даты);
  * журнал sarieva_stg.etl_load_log;
  * пароль только в Airflow Connection, ключ API не нужен;
  * API: таймаут и повторы. У некоторых игр публичных ачивок нет - это нормально.
    Но если ответа нет у большинства игр, задача падает и ничего не пишет.
"""

import time
from contextlib import contextmanager
from datetime import timedelta

import pendulum
import requests
from psycopg2.extras import execute_values

from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

from _lib.tenant import student_dag

PG_CONN_ID = "aiacademy_pg_sarieva"
DAG_ID = "final_sarieva_achievements"
API_URL = ("https://api.steampowered.com/ISteamUserStats/"
           "GetGlobalAchievementPercentagesForApp/v2/")
HEADERS = {"User-Agent": "Mozilla/5.0 (student data engineering project)"}


def get_conn():
    return PostgresHook(postgres_conn_id=PG_CONN_ID).get_conn()


@contextmanager
def etl_log(source):
    """Строка в журнале загрузок: running -> success (число строк) / failed (текст ошибки)."""
    ctx = get_current_context()
    conn = get_conn()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(
        """insert into sarieva_stg.etl_load_log
               (dag_id, task_id, source, ds, started_at, status)
           values (%s, %s, %s, %s, now(), 'running') returning id""",
        (DAG_ID, ctx["task"].task_id, source, ctx["ds"]),
    )
    log_id = cur.fetchone()[0]
    state = {"rows": 0}
    try:
        yield state
    except Exception as e:
        cur.execute(
            """update sarieva_stg.etl_load_log
               set finished_at = now(), status = 'failed', error_text = %s where id = %s""",
            (str(e)[:2000], log_id),
        )
        raise
    else:
        cur.execute(
            """update sarieva_stg.etl_load_log
               set finished_at = now(), status = 'success', rows_count = %s where id = %s""",
            (state["rows"], log_id),
        )
    finally:
        conn.close()


def fetch_achievements(appid):
    """
    Список ачивок игры: [(name, percent), ...].
    Пустой список = у игры нет публичных ачивок (Steam отвечает 403/404 или пустым списком).
    Ошибки сети и 5xx повторяем 4 раза с паузами 5/10/20 с, потом - исключение.
    """
    last_error = None
    for attempt in range(1, 5):
        try:
            resp = requests.get(API_URL, params={"gameid": appid},
                                headers=HEADERS, timeout=20)
            if resp.status_code in (403, 404):
                return []
            resp.raise_for_status()
            data = resp.json()
            items = (data.get("achievementpercentages") or {}).get("achievements") or []
            return [(str(a.get("name", "")), str(a.get("percent", ""))) for a in items]
        except (requests.RequestException, ValueError) as e:
            last_error = e
            if attempt < 4:
                time.sleep(5 * 2 ** (attempt - 1))
    raise RuntimeError(f"нет ответа по игре {appid}: {last_error}")


SQL_ODS = """
insert into sarieva_ods.ods_achievements (appid, ach_name, percent, snapshot_date)
select distinct on (trim(appid), trim(ach_name))
       trim(appid)::integer,
       trim(ach_name),
       round(trim(percent)::numeric, 3),
       _ds
from sarieva_stg.stg_achievements
where _ds = %(ds)s
  and trim(appid) ~ '^[0-9]+$'
  and trim(ach_name) <> ''
  and trim(percent) ~ '^[0-9]+(\\.[0-9]+)?$'
  and trim(percent)::numeric between 0 and 100
order by trim(appid), trim(ach_name), _loaded_at desc
on conflict (appid, ach_name, snapshot_date) do update
set percent = excluded.percent,
    _updated_at = now()
"""

SQL_MART_DELETE = "delete from sarieva_datamart.dm_game_completion where snapshot_date = %(ds)s"

SQL_MART_INSERT = """
insert into sarieva_datamart.dm_game_completion
       (snapshot_date, appid, name, genre, is_free, achievements_count,
        easiest_pct, median_pct, rarest_pct, players_online)
select %(ds)s::date,
       g.appid, g.name, g.genre, g.is_free,
       coalesce(a.cnt, 0),
       a.easiest, a.median, a.rarest,
       s.player_count
from sarieva_ods.ods_games g
left join (
    select appid,
           count(*)                                              as cnt,
           round(max(percent), 2)                                as easiest,
           round(percentile_cont(0.5) within group (order by percent)::numeric, 2) as median,
           round(min(percent), 2)                                as rarest
    from sarieva_ods.ods_achievements
    where snapshot_date = %(ds)s
    group by appid
) a using (appid)
left join lateral (
    -- последний реальный онлайн игры на дату ds или раньше
    select player_count from sarieva_ods.ods_steam
    where appid = g.appid and snapshot_date <= %(ds)s::date
    order by snapshot_date desc limit 1
) s on true
"""


with student_dag(
    __file__,
    dag_id=DAG_ID,
    start_date=pendulum.datetime(2026, 11, 12, tz="UTC"),
    schedule="@daily",
    catchup=False,          # проценты ачивок меняются медленно, история задним числом не нужна
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["final", "sarieva", "achievements"],
) as dag:

    start = BashOperator(task_id="start",
                         bash_command="echo 'Ачивки Steam за дату {{ ds }}'")

    @task(retries=2, retry_delay=timedelta(minutes=1))
    def load_achievements():
        ds = get_current_context()["ds"]
        with etl_log(API_URL) as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute("select appid from sarieva_ods.ods_games order by appid")
                appids = [r[0] for r in cur.fetchall()]
            if not appids:
                raise ValueError("ods_games пуст: сначала должен отработать final_sarieva_pipeline")

            rows, failed, empty = [], [], []
            for appid in appids:
                try:
                    items = fetch_achievements(appid)
                except RuntimeError as e:
                    failed.append(appid)
                    print(e)
                    continue
                if not items:
                    empty.append(appid)
                for name, pct in items:
                    rows.append((str(appid), name, pct, ds, API_URL))
                time.sleep(1)

            # всё или ничего: если Steam не ответил по большинству игр - это сбой, а не данные
            if len(failed) > len(appids) // 2:
                raise RuntimeError(f"Steam не ответил по {len(failed)} из {len(appids)} игр")
            print(f"игр без публичных ачивок: {len(empty)}; без ответа: {failed}")

            with get_conn() as conn, conn.cursor() as cur:
                cur.execute("delete from sarieva_stg.stg_achievements where _ds = %s", (ds,))
                if rows:
                    execute_values(
                        cur,
                        """insert into sarieva_stg.stg_achievements
                               (appid, ach_name, percent, _ds, _source_file) values %s""",
                        rows,
                    )
            log["rows"] = len(rows)
            print(f"stg_achievements за {ds}: {len(rows)} строк")

    @task
    def ods_achievements():
        ds = get_current_context()["ds"]
        with etl_log("sarieva_stg.stg_achievements") as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(SQL_ODS, {"ds": ds})
                log["rows"] = cur.rowcount
            print(f"ods_achievements за {ds}: {log['rows']} строк")

    @task
    def dm_game_completion():
        ds = get_current_context()["ds"]
        with etl_log("sarieva_ods.ods_achievements") as log:
            with get_conn() as conn, conn.cursor() as cur:
                cur.execute(SQL_MART_DELETE, {"ds": ds})
                cur.execute(SQL_MART_INSERT, {"ds": ds})
                log["rows"] = cur.rowcount
            print(f"dm_game_completion за {ds}: {log['rows']} игр")

    @task
    def check_completion():
        ds = get_current_context()["ds"]
        checks = {
            "в витрине нет игр за дату":
                ("select case when count(*) = 0 then 1 else 0 end "
                 "from sarieva_datamart.dm_game_completion where snapshot_date = %(ds)s"),
            "ни у одной игры нет ачивок":
                ("select case when count(*) filter (where achievements_count > 0) = 0 "
                 "then 1 else 0 end "
                 "from sarieva_datamart.dm_game_completion where snapshot_date = %(ds)s"),
            "проценты вне 0..100":
                ("select count(*) from sarieva_datamart.dm_game_completion "
                 "where snapshot_date = %(ds)s and (easiest_pct > 100 or rarest_pct < 0 "
                 "or rarest_pct > easiest_pct)"),
            "число ачивок в витрине != ods":
                ("select abs((select coalesce(sum(achievements_count), 0) "
                 "from sarieva_datamart.dm_game_completion where snapshot_date = %(ds)s) - "
                 "(select count(*) from sarieva_ods.ods_achievements "
                 "where snapshot_date = %(ds)s))"),
        }
        with etl_log("sarieva_datamart.dm_game_completion") as log:
            problems = []
            with get_conn() as conn, conn.cursor() as cur:
                for name, sql in checks.items():
                    cur.execute(sql, {"ds": ds})
                    bad = cur.fetchone()[0]
                    print(f"{name}: {bad}")
                    if bad:
                        problems.append(f"{name}: {bad}")
            if problems:
                raise ValueError("Проверки не пройдены: " + "; ".join(problems))
            log["rows"] = len(checks)

    start >> load_achievements() >> ods_achievements() >> dm_game_completion() >> check_completion()
