"""
dags/etl_mart.py
Populate toàn bộ dw_mart — chạy sau etl_daily (04:00 AM)

Thứ tự:
    start
      ├── [user]   mart_user_monthly      (tháng hiện tại + tháng trước)
      ├── [music]  mart_music_week        (tuần này)
      ├── [music]  mart_music_month       (tháng này)
      ├── [music]  mart_music_all         (all-time: top songs/artists/albums)
      ├── [music]  mart_music_growth      (song growth tuần này vs tuần trước)
      ├── [music]  mart_completion_rate   (all-time completion rate)
      ├── [music]  mart_yoy_genre         (YoY genre so sánh năm nay vs năm ngoái)
      ├── [admin]  mart_admin_kpi         (daily KPI snapshot)
      ├── [ua]     mart_ua                (DAU/WAU/MAU, segment, session, top listeners)
      └── [rev]    mart_revenue           (monthly revenue + ARPU)
    end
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
)
from config.db import OLTP_CONN_ID, DW_CONN_ID

SQL_USER  = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "mart", "user")
SQL_MUSIC = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "mart", "music")
SQL_ADMIN = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "mart", "admin")

PIPELINE = "etl_mart"

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


# ─────────────────────────────────────────────
# Helper: chạy SQL file với params
# ─────────────────────────────────────────────

def _exec(sql_path: str, params: dict, conn_id: str = DW_CONN_ID) -> int:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cur  = conn.cursor()
    with open(sql_path, "r") as f:
        sql = f.read()
    cur.execute(sql, params)
    rows = max(cur.rowcount, 0)
    conn.commit(); cur.close(); conn.close()
    return rows


def _exec_blocks(sql_path: str, params: dict, conn_id: str = DW_CONN_ID) -> int:
    """Chạy file SQL có nhiều statements phân cách bằng dấu ';'."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cur  = conn.cursor()
    with open(sql_path, "r") as f:
        raw = f.read()
    total = 0
    for stmt in raw.split(";"):
        stmt = stmt.strip()
        if not stmt or stmt.startswith("--"):
            continue
        # Bỏ qua các dòng comment đầu block
        clean = "\n".join(
            l for l in stmt.splitlines() if not l.strip().startswith("--")
        ).strip()
        if clean:
            cur.execute(clean, params)
            total += max(cur.rowcount, 0)
    conn.commit(); cur.close(); conn.close()
    return total


# ─────────────────────────────────────────────
# Utility: tính period values
# ─────────────────────────────────────────────

def _current_week() -> str:
    """ISO week: YYYY-Www"""
    d = datetime.utcnow()
    return d.strftime("%G-W%V")

def _prev_week() -> str:
    d = datetime.utcnow() - timedelta(weeks=1)
    return d.strftime("%G-W%V")

def _current_month() -> str:
    return datetime.utcnow().strftime("%Y-%m")

def _prev_month() -> str:
    d = datetime.utcnow().replace(day=1) - timedelta(days=1)
    return d.strftime("%Y-%m")


# ─────────────────────────────────────────────
# Task functions
# ─────────────────────────────────────────────

def _start_run(**ctx):
    run_id = start_etl_run(PIPELINE, "airflow")
    ctx["ti"].xcom_push(key="run_id", value=run_id)

def _end_run(status="success", **ctx):
    run_id = ctx["ti"].xcom_pull(key="run_id", task_ids="start_run")
    finish_etl_run(run_id, status=status)


def _mart_user_monthly(**ctx):
    """Tính user mart cho tháng này và tháng trước."""
    run_id = ctx["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql    = os.path.join(SQL_USER, "populate_user_mart.sql")
    total  = 0
    for ym in [_prev_month(), _current_month()]:
        rows = _exec_blocks(sql, {"year_month": ym}, conn_id=DW_CONN_ID)
        total += rows
        print(f"[user_mart] year_month={ym} rows={rows}")
    log_etl_stage(run_id, "mart", "dm_user.user_*", rows_out=total, status="success")


def _mart_music(period_type: str, period_value: str, **ctx):
    run_id = ctx["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql    = os.path.join(SQL_MUSIC, "populate_music_mart.sql")

    now = datetime.utcnow()
    params = {
        "period_type":   period_type,
        "period_value":  period_value,
        "current_week":  _current_week(),
        "prev_week":     _prev_week(),
        "year_current":  str(now.year),
        "year_prev":     str(now.year - 1),
    }
    rows = _exec_blocks(sql, params, conn_id=DW_CONN_ID)
    log_etl_stage(run_id, "mart", f"dm_music.music_* ({period_type}/{period_value})",
                  rows_out=rows, status="success")
    print(f"[music_mart] {period_type}/{period_value} rows={rows}")


def _mart_admin(**ctx):
    run_id = ctx["ti"].xcom_pull(key="run_id", task_ids="start_run")
    sql    = os.path.join(SQL_ADMIN, "populate_admin_ua_rev_mart.sql")
    # File này join OLTP trực tiếp nên dùng OLTP conn
    rows = _exec_blocks(sql, {}, conn_id=OLTP_CONN_ID)
    log_etl_stage(run_id, "mart", "dm_admin.admin_*/ua_*/rev_*",
                  rows_out=rows, status="success")
    print(f"[admin_ua_rev_mart] rows={rows}")


# ─────────────────────────────────────────────
# DAG
# ─────────────────────────────────────────────

with (DAG(
    dag_id="etl_mart",
    description="Populate dw_mart sau khi etl_daily xong (04:00 AM)",
    schedule="0 4 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "mart", "daily"],
    max_active_runs=1,
) as dag):

    start = PythonOperator(task_id="start_run", python_callable=_start_run)

    t_user = PythonOperator(
        task_id="mart_user_monthly",
        python_callable=_mart_user_monthly,
    )

    t_music_week = PythonOperator(
        task_id="mart_music_week",
        python_callable=_mart_music,
        op_kwargs={"period_type": "week", "period_value": _current_week()},
    )
    t_music_month = PythonOperator(
        task_id="mart_music_month",
        python_callable=_mart_music,
        op_kwargs={"period_type": "month", "period_value": _current_month()},
    )
    t_music_all = PythonOperator(
        task_id="mart_music_all",
        python_callable=_mart_music,
        op_kwargs={"period_type": "all", "period_value": "all"},
    )

    t_admin = PythonOperator(
        task_id="mart_admin_ua_revenue",
        python_callable=_mart_admin,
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

    wait_mart_done = EmptyOperator(task_id="wait_mart_done")
    # Music tasks chạy song song, không phụ thuộc nhau
    start >> [t_user, t_music_week, t_music_month, t_music_all, t_admin]
    [t_user, t_music_week, t_music_month, t_music_all, t_admin] >> wait_mart_done
    wait_mart_done >> [end, end_fail]
