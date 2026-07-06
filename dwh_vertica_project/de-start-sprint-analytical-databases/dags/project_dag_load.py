import vertica_python
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.decorators import dag
import boto3
import pendulum

conn = vertica_python.connect(
    host='vertica.data-engineer.education-services.ru',
    port='5433',
    user='vt251121cf119f',
    password='e8e225812e6e4d70b1edde17ea495ab4',
    database='dwh'
)

cur = conn.cursor()


def load_vertica(key: str):
    file_path = f'/data/{key}.csv'
    copy_sql = f"""
                COPY VT251121CF119F__STAGING.{key} FROM LOCAL '{file_path}'
                DELIMITER ','
                NULL ''
                """
    cur.execute(copy_sql)
    conn.commit()


@dag(schedule_interval=None, start_date=pendulum.parse('2022-07-13'))
def sprint6_project_dag_load_data():
    bucket_files = 'group_log'
    fetch_tasks = [
        PythonOperator(
            task_id=f'load_{bucket_files}',
            python_callable=load_vertica,
            op_kwargs={'key': bucket_files},
        )
    ]

    start = DummyOperator(task_id="start")

    end = DummyOperator(task_id="end")

    start >> fetch_tasks >> end


_ = sprint6_project_dag_load_data()
