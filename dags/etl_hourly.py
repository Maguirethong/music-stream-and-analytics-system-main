"""
dags/etl_hourly.py
Chạy mỗi giờ — incremental load 4 fact tables từ OLTP → DW.
Schedule: @hourly (0 * * * *)

Thứ tự task:
    start
      ├── load_fact_play
      ├── load_fact_like
      ├── load_fact_follow

    end
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Thêm includes vào sys.path
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from includes.scripts.etl_helpers import (
    start_etl_run, finish_etl_run, log_etl_stage,
    get_last_success_watermark, run_sql_file,
    get_dw_hook,
)
from config.db import DW_CONN_ID

SQL_DIR = os.path.join(os.path.dirname(__file__), "..", "includes", "sql", "fact")

PIPELINE = "etl_hourly"
DEFAULT_WATERMARK = datetime(2024, 1, 1)   # fallback khi chưa có run thành công nào

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "depends_on_past": False,
}


# ─────────────────────────────────────────────
# Task functions
# ─────────────────────────────────────────────

def _load_fact(sql_filename: str, table_name: str, **context) -> None:
    """
    Generic incremental fact loader.
    Lấy watermark → chạy SQL với %(watermark)s → ghi log etl_run_details.
    """
    run_id: int = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    watermark = get_last_success_watermark(PIPELINE) or DEFAULT_WATERMARK
    watermark_str = watermark.strftime("%Y-%m-%d %H:%M:%S")

    sql_path = os.path.join(SQL_DIR, sql_filename)
    hook = get_dw_hook()
    conn = hook.get_conn()
    cur  = conn.cursor()

    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()

    cur.execute(sql, {"watermark": watermark_str})
    rows_loaded = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()

    log_etl_stage(
        run_id=run_id,
        stage="load",
        table_name=table_name,
        rows_in=rows_loaded,
        rows_out=rows_loaded,
        status="success",
        message=f"watermark={watermark_str}",
    )
    print(f"[{table_name}] loaded={rows_loaded} watermark={watermark_str}")


def _start_run(**context) -> None:
    run_id = start_etl_run(PIPELINE, triggered_by="airflow")
    context["ti"].xcom_push(key="run_id", value=run_id)


def _end_run(status: str = "success", **context) -> None:
    run_id = context["ti"].xcom_pull(key="run_id", task_ids="start_run")
    finish_etl_run(run_id, status=status)


# ─────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────

with DAG(
    dag_id="etl_hourly",
    description="Incremental load fact tables mỗi giờ",
    schedule="0 * * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["etl", "hourly", "fact"],
    max_active_runs=1,
) as dag:

    start = PythonOperator(
        task_id="start_run",
        python_callable=_start_run,
    )

    load_play = PythonOperator(
        task_id="load_fact_play",
        python_callable=_load_fact,
        op_kwargs={
            "sql_filename": "load_fact_play.sql",
            "table_name":   "dw.fact_play",
        },
    )

    load_like = PythonOperator(
        task_id="load_fact_like",
        python_callable=_load_fact,
        op_kwargs={
            "sql_filename": "load_fact_others.sql",
            "table_name":   "dw.fact_like",
        },
    )

    load_follow = PythonOperator(
        task_id="load_fact_follow",
        python_callable=_load_fact,
        op_kwargs={
            "sql_filename": "load_fact_others.sql",
            "table_name":   "dw.fact_follow",
        },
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

    wait_dim_done = EmptyOperator(task_id="wait_dim_done")

    # Dependencies: start → các fact chạy song song → end
    start >> [load_play, load_like, load_follow] >> wait_dim_done
    wait_dim_done >> [end, end_fail]
