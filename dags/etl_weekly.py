"""
dags/etl_weekly.py
Chạy Chủ nhật 03:00 AM — rebuild các agg nặng + user segment snapshot.

Tasks:
    start_run
      ├── load_agg_hourly_dow          (full rebuild heatmap)
      ├── load_agg_monthly_genre       (tháng hiện tại + tháng trước)
      ├── load_agg_monthly_revenue     (tháng hiện tại + tháng trước)
      └── load_agg_user_segment        (snapshot ngày chạy)
    end_run
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from includes.scripts.etl_helpers import (
    start_etl_run, finish_etl_run, log_etl_stage,
    get_oltp_hook,
)
from config.db import OLTP_CONN_ID, DW_CONN_ID

SQL_AGG = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "agg")

PIPELINE = "etl_weekly"

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=15),
}


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────

def _exec_sql_block(sql_path: str, marker_start: str, marker_end: str | None,
                    params: dict, conn_id: str) -> int:
    """Trích 1 đoạn SQL từ file nhiều blocks, chạy với params."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    with open(sql_path, "r", encoding="utf-8") as f:
        full = f.read()
    start = full.find(marker_start)
    end   = full.find(marker_end) if marker_end else len(full)
    snippet = full[start:end].strip()

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(snippet, params)
    rows = cur.rowcount
    conn.commit(); cur.close(); conn.close()
    return rows


# ─────────────────────────────────────────────
# Task functions
# ─────────────────────────────────────────────

def _start_run(**context):
    run_id = start_etl_run(PIPELINE, triggered_by="airflow")
    context["ti"].xcom_push(key="run_id", value=run_id)


def _end_run(status="success", **context):
    run_id = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    finish_etl_run(run_id, status=status)


# def _load_hourly_dow(**context):
#     """Full rebuild heatmap — TRUNCATE + INSERT."""
#     run_id   = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
#     sql_path = os.path.join(SQL_AGG, "load_agg_weekly.sql")
#
#     from airflow.providers.postgres.hooks.postgres import PostgresHook
#     with open(sql_path, "r", encoding="utf-8") as f:
#         full = f.read()
#
#     # Lấy block đầu tiên (hourly_dow)
#     marker_end = "-- includes/sql/agg/load_agg_monthly_genre.sql"
#     snippet = full[:full.find(marker_end)].strip()
#
#     hook = PostgresHook(postgres_conn_id=DW_CONN_ID)
#     conn = hook.get_conn()
#     cur  = conn.cursor()
#     # Chạy 2 statements: TRUNCATE + INSERT
#     for stmt in snippet.split(";"):
#         stmt = stmt.strip()
#         if stmt:
#             cur.execute(stmt)
#     rows = cur.rowcount
#     conn.commit(); cur.close(); conn.close()
#
#     log_etl_stage(run_id, "agg", "dw.agg_hourly_dow_plays",
#                   rows_out=max(rows, 0), status="success")
#     print(f"[agg_hourly_dow] done rows={rows}")

def _load_hourly_dow(**context):
    """Full rebuild heatmap — TRUNCATE + INSERT."""
    run_id = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql_path = os.path.join(SQL_AGG, "load_agg_weekly.sql")

    from airflow.providers.postgres.hooks.postgres import PostgresHook

    with open(sql_path, "r", encoding="utf-8") as f:
        full = f.read()

    marker_end = "-- includes/sql/agg/load_agg_monthly_genre.sql"
    end_pos = full.find(marker_end)

    if end_pos == -1:
        raise ValueError(f"Không tìm thấy marker_end trong file SQL: {marker_end}")

    snippet = full[:end_pos].strip()

    if not snippet:
        raise ValueError("SQL block hourly_dow đang rỗng. Kiểm tra file load_agg_weekly.sql")

    hook = PostgresHook(postgres_conn_id=DW_CONN_ID)
    conn = hook.get_conn()
    cur = conn.cursor()

    rows = 0

    for stmt in snippet.split(";"):
        stmt = stmt.strip()

        # bỏ qua block rỗng
        if not stmt:
            continue

        # bỏ qua block chỉ có comment
        non_comment_lines = [
            line for line in stmt.splitlines()
            if line.strip() and not line.strip().startswith("--")
        ]

        if not non_comment_lines:
            continue

        real_stmt = "\n".join(non_comment_lines).strip()

        if real_stmt:
            cur.execute(real_stmt)
            rows = cur.rowcount

    conn.commit()
    cur.close()
    conn.close()

    log_etl_stage(
        run_id,
        "agg",
        "dw.agg_hourly_dow_plays",
        rows_out=max(rows, 0),
        status="success",
    )

    print(f"[agg_hourly_dow] done rows={rows}")


def _load_monthly_genre(**context):
    """Tính lại tháng này và tháng trước (để bắt kịp data muộn)."""
    run_id   = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql_path = os.path.join(SQL_AGG, "load_agg_weekly.sql")

    now = datetime.utcnow()
    months = [
        now.strftime("%Y-%m"),
        (now.replace(day=1) - timedelta(days=1)).strftime("%Y-%m"),
    ]
    total = 0
    for ym in months:
        rows = _exec_sql_block(
            sql_path,
            marker_start="-- includes/sql/agg/load_agg_monthly_genre.sql",
            marker_end="-- includes/sql/agg/load_agg_monthly_revenue.sql",
            params={"year_month": ym},
            conn_id=OLTP_CONN_ID,
        )
        total += max(rows, 0)
        print(f"[agg_monthly_genre] year_month={ym} rows={rows}")

    log_etl_stage(run_id, "agg", "dw.agg_monthly_genre_plays",
                  rows_out=total, status="success")


def _load_monthly_revenue(**context):
    run_id   = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql_path = os.path.join(SQL_AGG, "load_agg_weekly.sql")

    now = datetime.utcnow()
    months = [
        now.strftime("%Y-%m"),
        (now.replace(day=1) - timedelta(days=1)).strftime("%Y-%m"),
    ]
    total = 0
    for ym in months:
        rows = _exec_sql_block(
            sql_path,
            marker_start="-- includes/sql/agg/load_agg_monthly_revenue.sql",
            marker_end="-- includes/sql/agg/load_agg_user_segment.sql",
            params={"year_month": ym},
            conn_id=OLTP_CONN_ID,
        )
        total += max(rows, 0)
        print(f"[agg_monthly_revenue] year_month={ym} rows={rows}")

    log_etl_stage(run_id, "agg", "dw.agg_monthly_revenue",
                  rows_out=total, status="success")


def _load_user_segment(**context):
    run_id   = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql_path = os.path.join(SQL_AGG, "load_agg_weekly.sql")

    rows = _exec_sql_block(
        sql_path,
        marker_start="-- includes/sql/agg/load_agg_user_segment.sql",
        marker_end=None,
        params={},
        conn_id=OLTP_CONN_ID,
    )
    log_etl_stage(run_id, "agg", "dw.agg_daily_user_segment",
                  rows_out=max(rows, 0), status="success")
    print(f"[agg_user_segment] rows={rows}")


# ─────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────

with DAG(
    dag_id="etl_weekly",
    description="Weekly rebuild: heatmap, monthly genre/revenue, user segment",
    schedule="0 3 * * 0",   # Chủ nhật 03:00
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "weekly", "agg"],
    max_active_runs=1,
) as dag:

    start = PythonOperator(task_id="start_run", python_callable=_start_run)

    t_heatmap  = PythonOperator(task_id="load_agg_hourly_dow",       python_callable=_load_hourly_dow)
    t_genre    = PythonOperator(task_id="load_agg_monthly_genre",    python_callable=_load_monthly_genre)
    t_revenue  = PythonOperator(task_id="load_agg_monthly_revenue",  python_callable=_load_monthly_revenue)
    t_segment  = PythonOperator(task_id="load_agg_user_segment",     python_callable=_load_user_segment)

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

    wait_dim_done = EmptyOperator(task_id="wait_dim_done")

    # Tất cả task chạy song song sau start
    start >> [t_heatmap, t_genre, t_revenue, t_segment] >> wait_dim_done
    wait_dim_done >> [end, end_fail]
