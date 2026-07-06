import requests
import pandas as pg
from typing import Dict, List, Optional
from lib import PgConnect
from examples.stg import EtlSetting, StgEtlSettingsRepository
from examples.stg.order_system_restaurants_dag.pg_saver import PgSaver
from logging import Logger
from project.pg_saver import PgSaver
from lib.dict_util import json2str
from datetime import datetime
from lib.pg_connect import ConnectionBuilder
import logging
from airflow.decorators import dag, task
import pendulum
from project.couriers_load import CouriersLoader
from project.deliveries_load import DeliverisLoader
from project.load_dm_couriers import CouriersDdsLoader
from project.load_dm_deliveries import DeliveriesDdsLoader
from project.load_dm_courier_ledger import DmCourLoader


base_url = 'https://d5d04q7d963eapoepsqr.apigw.yandexcloud.net'
nickname = 'eclipse337'
cohort = '9'
api_key = '25c27781-8fde-4b30-a22e-524044a7580f'
log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',  # Задаем расписание выполнения дага - каждый 15 минут.
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),  # Дата начала выполнения дага. Можно поставить сегодня.
    catchup=False,  # Нужно ли запускать даг за предыдущие периоды (с start_date до сегодня) - False (не нужно).
    tags=['sprint5', 'stg', 'origin', 'example'],  # Теги, используются для фильтрации в интерфейсе Airflow.
    is_paused_upon_creation=True  # Остановлен/запущен при появлении. Сразу запущен.
)
def project_couriers_dag():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    # Создаем подключение к базе подсистемы бонусов.
    # origin_pg_connect = ConnectionBuilder.pg_conn("PG_ORIGIN_BONUS_SYSTEM_CONNECTION")

    # Объявляем таск, который загружает данные
    @task(task_id="couriers_load")
    def load_couriers():
        # создаем экземпляр класса, в котором реализована логика.
        couriers = CouriersLoader(dwh_pg_connect, log, base_url, nickname, cohort, api_key)
        couriers.load_couriers()  # Вызываем функцию, которая перельет данные.

    couriers_dict = load_couriers()

    @task(task_id="deliveries_load")
    def load_deliveries():
        # создаем экземпляр класса, в котором реализована логика.
        deliveries = DeliverisLoader(dwh_pg_connect, log, base_url, nickname, cohort, api_key)
        deliveries.load_deliveries()  # Вызываем функцию, которая перельет данные.

    deliveries_dict = load_deliveries()

    @task(task_id="dds_couriers_load")
    def dds_load_couriers():
        # создаем экземпляр класса, в котором реализована логика.
        couriers = CouriersDdsLoader(dwh_pg_connect, log)
        couriers.load_couriers()  # Вызываем функцию, которая перельет данные.

    couriers_dds = dds_load_couriers()

    @task(task_id="dds_deliveries_load")
    def dds_load_deliveries():
        # создаем экземпляр класса, в котором реализована логика.
        couriers = DeliveriesDdsLoader(dwh_pg_connect, log)
        couriers.load_deliveries()  # Вызываем функцию, которая перельет данные.

    deliveries_dds = dds_load_deliveries()

    [couriers_dict, deliveries_dict] >> couriers_dds >> deliveries_dds


stg_deliverie_system_couriers_dag = project_couriers_dag()
