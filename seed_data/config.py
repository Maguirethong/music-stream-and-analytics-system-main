import psycopg2

DB_CONFIG = {
    "host":     "localhost",
    "port":     5433,
    "dbname":   "musicdb",
    "user":     "airflow",
    "password": "airflow",
}

def get_conn():
    return psycopg2.connect(**DB_CONFIG)