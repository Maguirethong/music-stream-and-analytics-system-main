"""
config/db.py — Connection IDs dùng trong toàn bộ pipeline.
Khai báo 1 lần ở đây, các DAG/task import vào.
"""

# Airflow Connection ID — tạo trong Airflow UI > Admin > Connections
OLTP_CONN_ID = "postgres_oltp"   # DB chứa OLTP (schema: public)
DW_CONN_ID   = "postgres_dw"     # DB chứa DW   (schema: dw)
                                  # Có thể cùng host, khác schema
