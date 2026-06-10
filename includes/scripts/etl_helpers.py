"""
includes/scripts/etl_helpers.py
Các hàm dùng chung cho toàn bộ pipeline ETL.
"""

from __future__ import annotations
import logging
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
from config.db import OLTP_CONN_ID, DW_CONN_ID

log = logging.getLogger(__name__)


# ─────────────────────────────────────────────
# Connection helpers
# ─────────────────────────────────────────────

def get_oltp_hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=OLTP_CONN_ID)

def get_dw_hook() -> PostgresHook:
    return PostgresHook(postgres_conn_id=DW_CONN_ID)


# ─────────────────────────────────────────────
# ETL run tracking (ghi vào bảng etl_runs OLTP)
# ─────────────────────────────────────────────

def start_etl_run(pipeline_name: str, triggered_by: str = "airflow") -> int:
    """Tạo 1 bản ghi etl_runs, trả về run_id."""
    hook = get_oltp_hook()
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(
        """
        INSERT INTO etl_runs (pipeline_name, started_at, status, triggered_by)
        VALUES (%s, NOW(), 'running', %s)
        RETURNING run_id
        """,
        (pipeline_name, triggered_by),
    )
    run_id = cur.fetchone()[0]
    conn.commit()
    cur.close()
    conn.close()
    log.info("ETL run started: run_id=%s pipeline=%s", run_id, pipeline_name)
    return run_id


def finish_etl_run(
    run_id: int,
    status: str = "success",
    rows_extracted: int = 0,
    rows_transformed: int = 0,
    rows_loaded: int = 0,
    rows_failed: int = 0,
    error_message: str | None = None,
) -> None:
    hook = get_oltp_hook()
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(
        """
        UPDATE etl_runs
        SET finished_at       = NOW(),
            duration_seconds  = EXTRACT(EPOCH FROM NOW() - started_at)::INTEGER,
            status            = %s,
            rows_extracted    = %s,
            rows_transformed  = %s,
            rows_loaded       = %s,
            rows_failed       = %s,
            error_message     = %s
        WHERE run_id = %s
        """,
        (status, rows_extracted, rows_transformed, rows_loaded,
         rows_failed, error_message, run_id),
    )
    conn.commit()
    cur.close()
    conn.close()
    log.info("ETL run finished: run_id=%s status=%s", run_id, status)


def log_etl_stage(
    run_id: int,
    stage: str,
    table_name: str,
    rows_in: int = 0,
    rows_out: int = 0,
    rows_error: int = 0,
    status: str = "success",
    message: str | None = None,
) -> None:
    hook = get_oltp_hook()
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(
        """
        INSERT INTO etl_run_details
            (run_id, stage, table_name, started_at, finished_at,
             rows_in, rows_out, rows_error, status, message)
        VALUES (%s, %s, %s, NOW(), NOW(), %s, %s, %s, %s, %s)
        """,
        (run_id, stage, table_name, rows_in, rows_out, rows_error, status, message),
    )
    conn.commit()
    cur.close()
    conn.close()


# ─────────────────────────────────────────────
# Watermark — lấy thời điểm ETL chạy thành công lần cuối
# ─────────────────────────────────────────────

def get_last_success_watermark(pipeline_name: str) -> datetime | None:
    """
    Trả về finished_at của lần chạy thành công gần nhất.
    Dùng để incremental load: WHERE played_at > watermark.
    """
    hook = get_oltp_hook()
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(
        """
        SELECT finished_at FROM etl_runs
        WHERE pipeline_name = %s AND status = 'success'
        ORDER BY finished_at DESC
        LIMIT 1
        """,
        (pipeline_name,),
    )
    row = cur.fetchone()
    cur.close()
    conn.close()
    if row and row[0]:
        ts = row[0]
        if hasattr(ts, "tzinfo") and ts.tzinfo:
            ts = ts.replace(tzinfo=None)
        return ts
    return None


# ─────────────────────────────────────────────
# Generic SQL executor
# ─────────────────────────────────────────────

def run_sql_file(conn_id: str, sql_path: str, params: dict | None = None) -> int:
    """
    Đọc file SQL và chạy. Trả về rowcount.
    params là dict dùng cho %(key)s substitution.
    """
    with open(sql_path, "r", encoding="utf-8") as f:
        sql = f.read()
    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cur  = conn.cursor()
    cur.execute(sql, params or {})
    rowcount = cur.rowcount
    conn.commit()
    cur.close()
    conn.close()
    return rowcount
