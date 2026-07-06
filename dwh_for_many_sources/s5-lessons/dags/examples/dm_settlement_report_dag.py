import logging
from datetime import datetime
from typing import List
import pendulum
from airflow.decorators import dag, task
from lib.pg_connect import ConnectionBuilder
from lib.dict_util import json2str
from psycopg import Connection
from psycopg.rows import class_row
from pydantic import BaseModel
from lib.pg_connect import PgConnect
from logging import Logger
from examples.load_dm_settlement_report import DmCdmLoader


log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',  # Задаем расписание выполнения дага - каждый 15 минут.
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),  # Дата начала выполнения дага. Можно поставить сегодня.
    catchup=False,  # Нужно ли запускать даг за предыдущие периоды (с start_date до сегодня) - False (не нужно).
    tags=['sprint5', 'stg', 'origin', 'example'],  # Теги, используются для фильтрации в интерфейсе Airflow.
    is_paused_upon_creation=True  # Остановлен/запущен при появлении. Сразу запущен.
)
def sprint5_example_cdm_dm_settlement_report_dag():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    # Создаем подключение к базе подсистемы бонусов.
    # origin_pg_connect = ConnectionBuilder.pg_conn("PG_ORIGIN_BONUS_SYSTEM_CONNECTION")

    # Объявляем таск, который загружает данные
    @task(task_id="dm_load")
    def load_dm():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = DmCdmLoader(dwh_pg_connect, log)
        rest_loader.load_dm()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    dm_dict = load_dm()
    # Далее задаем последовательность выполнения тасков.
    # Т.к. таск один, просто обозначим его здесь.

    dm_dict


stg_bonus_system_users_dag = sprint5_example_cdm_dm_settlement_report_dag()
