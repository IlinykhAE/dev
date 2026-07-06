import airflow
from datetime import timedelta
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import os
from datetime import date, datetime

os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['YARN_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['JAVA_HOME']='/usr'
os.environ['SPARK_HOME'] ='/usr/lib/spark'
os.environ['PYTHONPATH'] ='/usr/local/lib/python3.8'

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2020, 1, 1),
}

dag_spark = DAG(
    dag_id="datalake_etl",
    default_args=default_args,
    schedule_interval=None,
)

users_mart = SparkSubmitOperator(
    task_id='users_mart',
    dag=dag_spark,
    application='/lessons/users_mart.py' ,
    conn_id='yarn_spark',
    application_args=["2022-05-25", "27", "'/user/master/data/geo/events'", "/user/ilinykhae/data/analytics/project/users_mart"],
    conf={
        "spark.driver.maxResultSize": "20g"
    },
    executor_cores=1,
    executor_memory='1g'
)

city_mart = SparkSubmitOperator(
    task_id='city_mart',
    dag=dag_spark,
    application='/lessons/city_mart.py' ,
    conn_id='yarn_spark',
    application_args=["2022-05-25", "27", "'/user/master/data/geo/events'", "/user/ilinykhae/data/analytics/project/city_mart"],
    conf={
        "spark.driver.maxResultSize": "20g"
    },
    executor_cores=1,
    executor_memory='1g'
)

friend_mart = SparkSubmitOperator(
    task_id='friend_mart',
    dag=dag_spark,
    application ='/lessons/friend_mart.py' ,
    conn_id='yarn_spark',
    application_args = ["2022-05-25", "27", "'/user/master/data/geo/events'", "/user/ilinykhae/data/analytics/project/friend_mart"],
    conf={
        "spark.driver.maxResultSize": "20g"
    },
    executor_cores=1,
    executor_memory='1g'
)

users_mart, city_mart, friend_mart
