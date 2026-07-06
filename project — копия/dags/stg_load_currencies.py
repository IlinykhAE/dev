import time
import requests
import json
import pandas as pd
# from pydantic import BaseModel
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.vertica.hooks.vertica import VerticaHook
from datetime import datetime
from decimal import Decimal


postgres_conn_id = 'pg_conn'
vertica_conn_id='vertica_conn'


def get_currencies(**context):
    pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)

    df = pg_hook.get_pandas_df(sql="SELECT * FROM public.currencies")

    for col in df.select_dtypes(include=['datetime64']).columns:
        df[col] = df[col].dt.strftime('%Y-%m-%d %H:%M:%S')

    context['ti'].xcom_push(key='currencies', value=df.to_dict('records'))

    print(f"Извлечено {len(df)} записей")
    return len(df)


def load_to_vertica(**context):
    ti = context['ti']
    data = ti.xcom_pull(task_ids='get_report', key='currencies')

    vertica_hook = VerticaHook(vertica_conn_id=vertica_conn_id)

    conn = vertica_hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("TRUNCATE TABLE VT251121CF119F__STAGING.currencies;")

    insert_sql = """
    INSERT INTO VT251121CF119F__STAGING.currencies
    (date_update, currency_code, currency_code_with, currency_with_div, load_dt)
    VALUES (%s, %s, %s, %s, %s);
    """

    values = []
    for row in data:
        values.append((
            row['date_update'] if isinstance(row, dict) else row[0],
            row['currency_code'] if isinstance(row, dict) else row[1],
            row['currency_code_with'] if isinstance(row, dict) else row[2],
            float(row['currency_with_div']) if isinstance(row, dict) else float(row[3]),
            datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        ))

    cursor.executemany(insert_sql, values)
    conn.commit()
    cursor.close()
    conn.close()
    return "SUCCESS"


with DAG(
    dag_id="stg_load_currencies",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    get_report = PythonOperator(
        task_id='get_report',
        python_callable=get_currencies
    )

    load_report = PythonOperator(
        task_id='load_to_vertica',
        python_callable=load_to_vertica
    )

    (get_report, load_report)
