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
date_start = '2022-10-01'

def get_max_date_transactions(**context):
    vertica_hook = VerticaHook(vertica_conn_id=vertica_conn_id)
    df = vertica_hook.get_pandas_df(sql="SELECT max(transaction_dt) as max_date FROM VT251121CF119F__STAGING.transactions")
    if df['max_date'].isna().iloc[0]:
        print(f"Таблица пустая")
        max_date = datetime(1900, 1, 1).strftime('%Y-%m-%d %H:%M:%S.%f')
    else:
        max_date = df['max_date'].iloc[0].strftime('%Y-%m-%d %H:%M:%S.%f')
        print(f"Последняя дата {max_date}")
    context['ti'].xcom_push(key='transactions_max_date', value=max_date)


def load_transactions(**context):
    ti = context['ti']
    date = ti.xcom_pull(task_ids='get_max_date', key='transactions_max_date')

    pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)

    if date == datetime(1900, 1, 1).strftime('%Y-%m-%d %H:%M:%S.%f'):
        df = pg_hook.get_pandas_df(sql=f"SELECT * FROM public.transactions WHERE date_trunc('month', transaction_dt) = '{date_start}'")
    else:
        max_date_plus_one = (datetime.strptime(date, '%Y-%m-%d %H:%M:%S.%f') + timedelta(days=1)).strftime('%Y-%m-%d %H:%M:%S.%f')
        df = pg_hook.get_pandas_df(sql=f"SELECT * FROM public.transactions WHERE date_trunc('day', transaction_dt) = '{max_date_plus_one}'")

    for col in df.select_dtypes(include=['datetime64']).columns:
        df[col] = df[col].dt.strftime('%Y-%m-%d %H:%M:%S.%f')

    print(f"Извлечено {len(df)} записей")

    if len(df) == 0:
        print("Нет данных для загрузки")
        return "NO_DATA"

    vertica_hook = VerticaHook(vertica_conn_id=vertica_conn_id)

    conn = vertica_hook.get_conn()
    cursor = conn.cursor()

    insert_sql = """
    INSERT INTO VT251121CF119F__STAGING.transactions
    (operation_id, account_number_from, account_number_to, currency_code, country, status, transaction_type, amount, transaction_dt, load_dt)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
    """

    values = []
    for index, row in df.iterrows():
        values.append((
            str(row['operation_id']),
            int(row['account_number_from']),
            int(row['account_number_to']),
            int(row['currency_code']),
            str(row['country']),
            str(row['status']),
            str(row['transaction_type']),
            row['amount'],
            row['transaction_dt'],
            datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        ))

    cursor.executemany(insert_sql, values)
    conn.commit()
    cursor.close()
    conn.close()
    return "SUCCESS"


with DAG(
    dag_id="stg_load_transactions",
    start_date=datetime(2026, 1, 1),
    schedule_interval='0 2 * * *',
    catchup=False
) as dag:

    get_max_date = PythonOperator(
        task_id='get_max_date',
        python_callable=get_max_date_transactions
    )

    get_and_load_transactions = PythonOperator(
        task_id='get_and_load_transactions',
        python_callable=load_transactions
    )

    (get_max_date >> get_and_load_transactions)
