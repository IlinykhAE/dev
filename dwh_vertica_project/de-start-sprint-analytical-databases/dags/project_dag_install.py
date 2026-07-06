
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.decorators import dag
import boto3
import pendulum

AWS_ACCESS_KEY_ID = "YCAJEiyNFq4wiOe_eMCMCXmQP"
AWS_SECRET_ACCESS_KEY = "YCP1e96y4QI8OmcB4Eaf4q0nMHwhmtvGbDTgBeqS"


def fetch_s3_file(bucket: str, key: str):
    session = boto3.session.    ()
    s3_client = session.client(
        service_name='s3',
        endpoint_url='https://storage.yandexcloud.net',
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
    )
    s3_client.download_file(
        Bucket=bucket,
        Key=key,
        Filename=f'/data/{key}'
    )


bash_command_tmpl = """
for file in {{ params.files }}; do
  echo "Content of $file:"
  head -n 10 $file
done
"""


@dag(schedule_interval=None, start_date=pendulum.parse('2022-07-13'))
def sprint6_project_dag_get_data():
    fetch_tasks = [
        PythonOperator(
            task_id='fetch_group_log.csv',
            python_callable=fetch_s3_file,
            op_kwargs={'bucket': 'sprint6', 'key': 'group_log.csv'},
        )
    ]

    print_10_lines_of_each = BashOperator(
        task_id='print_10_lines_of_each',
        bash_command=bash_command_tmpl,
        params={'files': '/data/group_log.csv'}
    )

    begin = DummyOperator(task_id="begin")

    begin >> fetch_tasks >> print_10_lines_of_each


_ = sprint6_project_dag_get_data()
