from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

with DAG(
    dag_id="test_postgres_sql_operator",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="musicDB_localhost",
        sql="""
            CREATE TABLE IF NOT EXISTS test_table (
                id SERIAL PRIMARY KEY,
                name VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    task2 = SQLExecuteQueryOperator(
        task_id="select_columns",
        conn_id="musicDB_localhost",
        sql="""
            SELECT id, name
            FROM test_table;
            """,
        show_return_value_in_logs=True,
    )

    task3 = SQLExecuteQueryOperator(
        task_id="drop_table",
        conn_id="musicDB_localhost",
        sql="""
        DROP TABLE IF EXISTS test_table;
            """
    )

    create_table >> task2


