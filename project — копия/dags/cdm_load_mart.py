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


vertica_conn_id='vertica_conn'
date_start = '2022-10-01'

def get_max_date_mart(**context):
    vertica_hook = VerticaHook(vertica_conn_id=vertica_conn_id)
    df = vertica_hook.get_pandas_df(sql="SELECT max(date_update) as max_date FROM VT251121CF119F__DWH.global_metrics")
    if df['max_date'].isna().iloc[0]:
        print(f"Таблица пустая")
        max_date = datetime(1900, 1, 1).strftime('%Y-%m-%d %H:%M:%S.%f')
    else:
        max_date = df['max_date'].iloc[0].strftime('%Y-%m-%d %H:%M:%S.%f')
        print(f"Последняя дата {max_date}")
    context['ti'].xcom_push(key='mart_max_date', value=max_date)


def load_mart(**context):
    ti = context['ti']
    date = ti.xcom_pull(task_ids='get_max_date_for_mart', key='mart_max_date')

    vertica_hook = VerticaHook(vertica_conn_id=vertica_conn_id)

    if date == datetime(1900, 1, 1).strftime('%Y-%m-%d %H:%M:%S.%f'):
        df = vertica_hook.get_pandas_df(sql=f"""
                with t1 as (
                    select
                        date_trunc('day', t.transaction_dt) as date_update,
                        count(distinct account_number_from) as cnt_accounts_make_transactions
                    from VT251121CF119F__STAGING.transactions t
                    where t.status = 'done'
                    and account_number_from <> 0
                    group by 
                        date_trunc('day', t.transaction_dt)
                ),
                t2 as (
                    select 
                        date_trunc('day', t.transaction_dt) as date_update,
                        t.currency_code as currency_from,
                        sum(t.amount*c.currency_with_div) as amount_total,
                        count(*) as cnt_transactions
                    from VT251121CF119F__STAGING.transactions t
                    left join VT251121CF119F__STAGING.currencies c on c.currency_code = t.currency_code
                    where t.status = 'done'
                    and account_number_from <> 0
                    group by
                        date_trunc('day', t.transaction_dt),
                        t.currency_code
                ),
                t3 as (
                    select 
                        date_trunc('day', t.transaction_dt) as date_update,
                        count(*)::float / count(distinct account_number_from) as avg_transactions_per_account
                    from VT251121CF119F__STAGING.transactions t
                    where account_number_from <> 0
                    and t.status = 'done'
                    group by
                        date_trunc('day', t.transaction_dt)
                )

                select
                    t2.date_update,
                    t2.currency_from,
                    t2.amount_total,
                    t2.cnt_transactions,
                    t3.avg_transactions_per_account,
                    t1.cnt_accounts_make_transactions
                from t2
                left join t1 on t1.date_update = t2.date_update
                left join t3 on t3.date_update = t2.date_update
                where date_trunc('month', t2.date_update)  = '{date_start}'
        """)
    else:
        max_date_plus_one = (datetime.strptime(date, '%Y-%m-%d %H:%M:%S.%f') + timedelta(days=1)).strftime('%Y-%m-%d %H:%M:%S.%f')
        df = vertica_hook.get_pandas_df(sql=f"""
                with t1 as (
                    select
                        date_trunc('day', t.transaction_dt) as date_update,
                        count(distinct account_number_from) as cnt_accounts_make_transactions
                    from VT251121CF119F__STAGING.transactions t
                    where t.status = 'done'
                    and account_number_from <> 0
                    group by 
                        date_trunc('day', t.transaction_dt)
                ),
                t2 as (
                    select
                        date_trunc('day', t.transaction_dt) as date_update,
                        t.currency_code as currency_from,
                        sum(t.amount*c.currency_with_div) as amount_total,
                        count(*) as cnt_transactions
                    from VT251121CF119F__STAGING.transactions t
                    left join VT251121CF119F__STAGING.currencies c on c.currency_code = t.currency_code
                    where t.status = 'done'
                    and account_number_from <> 0
                    group by
                        date_trunc('day', t.transaction_dt),
                        t.currency_code
                ),
                t3 as (
                    select
                        date_trunc('day', t.transaction_dt) as date_update,
                        count(*)::float / count(distinct account_number_from) as avg_transactions_per_account
                    from VT251121CF119F__STAGING.transactions t
                    where account_number_from <> 0
                    and t.status = 'done'
                    group by 
                        date_trunc('day', t.transaction_dt)
                )

                select
                    t2.date_update,
                    t2.currency_from,
                    t2.amount_total,
                    t2.cnt_transactions,
                    t3.avg_transactions_per_account,
                    t1.cnt_accounts_make_transactions
                from t2
                left join t1 on t1.date_update = t2.date_update
                left join t3 on t3.date_update = t2.date_update
                where date_trunc('day', t2.date_update)  = '{max_date_plus_one}'
        """)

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
    INSERT INTO VT251121CF119F__DWH.global_metrics
    (date_update,
    currency_from,
    amount_total,
    cnt_transactions,
    avg_transactions_per_account,
    cnt_accounts_make_transactions)
    VALUES (%s, %s, %s, %s, %s, %s);
    """

    values = []
    for index, row in df.iterrows():
        values.append((
            row['date_update'],
            int(row['currency_from']),
            float(row['amount_total']),
            int(row['cnt_transactions']),
            float(row['avg_transactions_per_account']),
            int(row['cnt_accounts_make_transactions'])
        ))

    cursor.executemany(insert_sql, values)
    conn.commit()
    cursor.close()
    conn.close()
    return "SUCCESS"


with DAG(
    dag_id="cdm_load_mart",
    start_date=datetime(2026, 1, 1),
    schedule_interval='0 2 * * *',
    catchup=False
) as dag:

    get_max_date_for_mart = PythonOperator(
        task_id='get_max_date_for_mart',
        python_callable=get_max_date_mart
    )

    get_and_load_mart = PythonOperator(
        task_id='get_and_load_mart',
        python_callable=load_mart
    )

    (get_max_date_for_mart >> get_and_load_mart)
