from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import clickhouse_connect
import os

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CH_HOST"),
        port=int(os.getenv("CH_PORT")),
        username=os.getenv("CH_USER"),
        password=os.getenv("CH_PASSWORD"),
        database="default"
    )

def load_raw():
    client = get_client()
    client.command("TRUNCATE TABLE raw.events")
    client.command("TRUNCATE TABLE raw.users")

    client.command("""
        INSERT INTO raw.events FROM INFILE '/data/events.csv'
        FORMAT CSVWithNames
    """)

    client.command("""
        INSERT INTO raw.users FROM INFILE '/data/users.csv'
        FORMAT CSVWithNames
    """)

def build_stg():
    client = get_client()
    client.command("""
        INSERT INTO stg.events
        SELECT
            event_id,
            toDate(coalesce(event_ts, updated_at)) AS event_date,
            user_id,
            merchant_id,
            event_type,
            toFloat64OrZero(trim(amount)),
            updated_at
        FROM raw.events
    """)

def build_dm(ds):
    client = get_client()
    client.command(f"ALTER TABLE dm.daily_merchant DELETE WHERE date = '{ds}'")

    client.command(f"""
        INSERT INTO dm.daily_merchant
        SELECT
            e.event_date,
            e.merchant_id,
            u.city,
            countIf(event_type='open'),
            countIf(event_type='add_to_cart'),
            countIf(event_type='purchase'),
            sumIf(amount, event_type='purchase'),
            round(
                countIf(event_type='purchase') /
                nullIf(countIf(event_type='open'), 0),
                4
            )
        FROM stg.events e
        LEFT JOIN raw.users u ON e.user_id = u.user_id
        WHERE e.event_date = '{ds}'
        GROUP BY e.event_date, e.merchant_id, u.city
    """)

with DAG(
    dag_id="etl_clickhouse_dm",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    default_args=default_args,
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="load_raw", python_callable=load_raw)
    t2 = PythonOperator(task_id="build_stg", python_callable=build_stg)
    t3 = PythonOperator(task_id="build_dm", python_callable=build_dm)

    t1 >> t2 >> t3
