import requests
import pandas as pg
from typing import Dict, List, Optional
from lib.pg_connect import PgConnect
from lib.stg_settings_repository import EtlSetting, StgEtlSettingsRepository
from logging import Logger
from project.pg_saver import PgSaver
from lib.dict_util import json2str
from datetime import datetime
from lib.pg_connect import ConnectionBuilder
import logging
from airflow.decorators import dag, task
import pendulum
from couriers_load import CouriersLoader
from deliveries_load import DeliverisLoader
from load_dm_couriers import CouriersDdsLoader
from load_dm_deliveries import DeliveriesDdsLoader
from load_dm_courier_ledger import DmCourLoader


base_url = 'https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net'
nickname = 'eclipse337'
cohort = '9'
api_key = '25c27781-8fde-4b30-a22e-524044a7580f'
log = logging.getLogger(__name__)


@dag(
    schedule_interval='@daily',  # Задаем расписание выполнения дага - каждый 15 минут.
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),  # Дата начала выполнения дага. Можно поставить сегодня.
    catchup=False,  # Нужно ли запускать даг за предыдущие периоды (с start_date до сегодня) - False (не нужно).
    tags=['sprint5', 'stg', 'origin', 'example'],  # Теги, используются для фильтрации в интерфейсе Airflow.
    is_paused_upon_creation=True  # Остановлен/запущен при появлении. Сразу запущен.
)
def dm_dag():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    @task(task_id="cdm_cour_load")
    def cdm_load_datamart():
        # создаем экземпляр класса, в котором реализована логика.
        couriers = DmCourLoader(dwh_pg_connect, log)
        couriers.load_dm()  # Вызываем функцию, которая перельет данные.

    cour_cdm = cdm_load_datamart()

    cour_cdm


stg_deliverie_system_couriers_dag = dm_dag()
