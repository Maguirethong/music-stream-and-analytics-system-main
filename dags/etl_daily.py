"""
dags/etl_daily.py
Chạy mỗi ngày lúc 02:00 AM — full refresh dim + tính agg của ngày hôm qua.

Thứ tự task:
    start_run
      ├── [dim] load_dim_user  →  load_dim_song  (song cần user done trước)
      ├── [dim] load_dim_artist, load_dim_album, load_dim_genre, load_dim_plan  (song song)
      └── (sau tất cả dim xong)
          ├── load_agg_daily_song_plays
          └── load_agg_daily_user_activity
              └── load_fact_payment  (ít row, chạy daily cho đơn giản)
    end_run
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, date

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from includes.scripts.etl_helpers import (
    start_etl_run, finish_etl_run, log_etl_stage,
    get_last_success_watermark, get_dw_hook, get_oltp_hook,
)
from config.db import DW_CONN_ID, OLTP_CONN_ID

SQL_DIM = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "dim")
SQL_AGG = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "agg")
SQL_FACT = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "fact")

PIPELINE    = "etl_daily"
DEFAULT_WATERMARK = datetime(2024, 1, 1)

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────

def _run_sql(sql_path: str, params: dict | None = None, conn_id: str = DW_CONN_ID) -> int:
    hook = __import__(
        "airflow.providers.postgres.hooks.postgres",
        fromlist=["PostgresHook"]
    ).PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cur  = conn.cursor()
    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()
    cur.execute(sql, params or {})
    rowcount = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    return rowcount


# ─────────────────────────────────────────────
# Task functions
# ─────────────────────────────────────────────

def _start_run(**context):
    run_id = start_etl_run(PIPELINE, triggered_by="airflow")
    context["ti"].xcom_push(key="run_id", value=run_id)


def _end_run(status="success", **context):
    run_id = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    finish_etl_run(run_id, status=status)


def _load_dim(sql_filename: str, table_name: str, **context):
    run_id = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql_path = os.path.join(SQL_DIM, sql_filename)

    # dim_others.sql chứa nhiều statements — chạy từng phần bằng split ";"
    with open(sql_path, "r", encoding="utf-8") as f:
        raw = f.read()

    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id=DW_CONN_ID)
    conn = hook.get_conn()
    cur  = conn.cursor()

    total = 0
    for stmt in raw.split(";"):
        stmt = stmt.strip()
        if stmt:
            cur.execute(stmt)
            total += max(cur.rowcount, 0)

    conn.commit()
    cur.close()
    conn.close()

    log_etl_stage(run_id, "load_dim", table_name, rows_out=total, status="success")
    print(f"[dim] {table_name} rows_affected={total}")


def _load_agg_daily_song_plays(**context):
    run_id     = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    target_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")
    sql_path   = os.path.join(SQL_AGG, "load_agg_daily_song_plays.sql")
    rows = _run_sql(sql_path, {"target_date": target_date})
    log_etl_stage(run_id, "agg", "dw.agg_daily_song_plays",
                  rows_out=rows, status="success", message=f"date={target_date}")
    print(f"[agg_daily_song_plays] date={target_date} rows={rows}")


def _load_agg_daily_user_activity(**context):
    run_id      = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    target_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")
    sql_path    = os.path.join(SQL_AGG, "load_agg_daily_user_activity.sql")

    # Chạy trực tiếp trên OLTP vì dùng play_history gốc
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id=OLTP_CONN_ID)
    conn = hook.get_conn()
    cur  = conn.cursor()
    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()
    cur.execute(sql, {"target_date": target_date})
    rows = cur.rowcount
    conn.commit(); cur.close(); conn.close()

    log_etl_stage(run_id, "agg", "dw.agg_daily_user_activity",
                  rows_out=rows, status="success", message=f"date={target_date}")
    print(f"[agg_daily_user_activity] date={target_date} rows={rows}")


def _load_fact_payment(**context):
    run_id    = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    watermark = get_last_success_watermark(PIPELINE) or DEFAULT_WATERMARK
    wm_str    = watermark.strftime("%Y-%m-%d %H:%M:%S")
    sql_path  = os.path.join(SQL_FACT, "load_fact_others.sql")

    # Chỉ lấy đoạn INSERT fact_payment từ file (tách theo comment marker)
    with open(sql_path, "r", encoding="utf-8") as f:
        full = f.read()

    # File chứa nhiều SQL, lấy đoạn fact_payment
    start_marker = "-- includes/sql/fact/load_fact_payment.sql"
    end_marker   = "-- includes/sql/fact/load_fact_ad_impression.sql"
    snippet = full[full.find(start_marker):full.find(end_marker)].strip()

    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id=DW_CONN_ID)
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(snippet, {"watermark": wm_str})
    rows = cur.rowcount
    conn.commit(); cur.close(); conn.close()

    log_etl_stage(run_id, "load", "dw.fact_payment",
                  rows_out=rows, status="success", message=f"watermark={wm_str}")
    print(f"[fact_payment] rows={rows}")


# ─────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────

with DAG(
    dag_id="etl_daily",
    description="Full refresh dim + agg daily (chạy 02:00 AM mỗi ngày)",
    schedule="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "daily", "dim", "agg"],
    max_active_runs=1,
) as dag:

    start = PythonOperator(task_id="start_run", python_callable=_start_run)

    # ── Dim tasks ──
    # t_dim_date = PythonOperator(
    #     task_id="load_dim_date",
    #     python_callable=_load_dim,
    #     op_kwargs={"sql_filename": "load_dim_date.sql", "table_name": "dw.dim_date"},
    # )
    # t_dim_time = PythonOperator(
    #     task_id="load_dim_time",
    #     python_callable=_load_dim,
    #     op_kwargs={"sql_filename": "load_dim_time.sql", "table_name": "dw.dim_time"},
    # )
    t_dim_user = PythonOperator(
        task_id="load_dim_user",
        python_callable=_load_dim,
        op_kwargs={"sql_filename": "load_dim_user.sql", "table_name": "dw.dim_user"},
    )
    t_dim_song = PythonOperator(
        task_id="load_dim_song",
        python_callable=_load_dim,
        op_kwargs={"sql_filename": "load_dim_song.sql", "table_name": "dw.dim_song"},
    )
    t_dim_others = PythonOperator(
        task_id="load_dim_others",
        python_callable=_load_dim,
        op_kwargs={"sql_filename": "load_dim_others.sql",
                   "table_name": "dw.dim_artist/album/genre/plan"},
    )

    # ── Agg + fact_payment ──
    t_agg_song = PythonOperator(
        task_id="load_agg_daily_song_plays",
        python_callable=_load_agg_daily_song_plays,
    )
    t_agg_user = PythonOperator(
        task_id="load_agg_daily_user_activity",
        python_callable=_load_agg_daily_user_activity,
    )
    t_fact_pay = PythonOperator(
        task_id="load_fact_payment",
        python_callable=_load_fact_payment,
    )

    end = PythonOperator(
        task_id="end_run",
        python_callable=_end_run,
        op_kwargs={"status": "success"},
        trigger_rule="all_success",
    )
    end_fail = PythonOperator(
        task_id="end_run_on_failure",
        python_callable=_end_run,
        op_kwargs={"status": "failed"},
        trigger_rule="one_failed",
    )

    wait_dim_done_daily = EmptyOperator(task_id="wait_dim_done")

    # ── Dependencies ──
    #  start → dim (song phụ thuộc artist/genre dim xong trước)
    start >> [t_dim_user, t_dim_others]
    t_dim_others >> t_dim_song

    # dim xong hết → agg + fact_payment chạy song song
    [t_dim_user, t_dim_song] >> wait_dim_done_daily
    wait_dim_done_daily >> [t_agg_song, t_agg_user, t_fact_pay]

    wait_agg_done = EmptyOperator(task_id="wait_agg_done")
    # tất cả xong → end
    [t_agg_song, t_agg_user, t_fact_pay] >> wait_agg_done
    wait_agg_done >> [end, end_fail]
