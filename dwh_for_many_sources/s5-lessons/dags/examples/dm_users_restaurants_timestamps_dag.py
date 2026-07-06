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
from examples.stg.stg_settings_repository import EtlSetting, StgEtlSettingsRepository
from examples.load_dm_users import UserDdsLoader
from examples.load_dm_restaurants import RestaurantDdsLoader
from examples.load_dm_timestamps import TimestampDdsLoader
from examples.load_dm_products import ProductDdsLoader
from examples.load_dm_orders import OrdersDdsLoader
from examples.load_fct_product_sales import FactDdsLoader
from airflow.models.baseoperator import cross_downstream


log = logging.getLogger(__name__)


@dag(
    schedule_interval='0/15 * * * *',  # Задаем расписание выполнения дага - каждый 15 минут.
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),  # Дата начала выполнения дага. Можно поставить сегодня.
    catchup=False,  # Нужно ли запускать даг за предыдущие периоды (с start_date до сегодня) - False (не нужно).
    tags=['sprint5', 'stg', 'origin', 'example'],  # Теги, используются для фильтрации в интерфейсе Airflow.
    is_paused_upon_creation=True  # Остановлен/запущен при появлении. Сразу запущен.
)
def sprint5_example_dds_users_restaurants_timestamps_products_orders_fact_dag():
    # Создаем подключение к базе dwh.
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    # Создаем подключение к базе подсистемы бонусов.
    # origin_pg_connect = ConnectionBuilder.pg_conn("PG_ORIGIN_BONUS_SYSTEM_CONNECTION")

    # Объявляем таск, который загружает данные
    @task(task_id="users_load")
    def load_users():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = UserDdsLoader(dwh_pg_connect, log)
        rest_loader.load_users()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    users_dict = load_users()
    # Далее задаем последовательность выполнения тасков.
    # Т.к. таск один, просто обозначим его здесь.

    @task(task_id="restaurants_load")
    def load_restaurants():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = RestaurantDdsLoader(dwh_pg_connect, log)
        rest_loader.load_restaurants()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    restaurants_dict = load_restaurants()

    @task(task_id="timestamps_load")
    def load_timestamps():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = TimestampDdsLoader(dwh_pg_connect, log)
        rest_loader.load_timestamps()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    timestamps_dict = load_timestamps()

    @task(task_id="products_load")
    def load_products():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = ProductDdsLoader(dwh_pg_connect, log)
        rest_loader.load_products()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    products_dict = load_products()

    @task(task_id="orders_load")
    def load_orders():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = OrdersDdsLoader(dwh_pg_connect, log)
        rest_loader.load_orders()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    orders_dict = load_orders()

    @task(task_id="fact_load")
    def load_fact():
        # создаем экземпляр класса, в котором реализована логика.
        rest_loader = FactDdsLoader(dwh_pg_connect, log)
        rest_loader.load_fact()  # Вызываем функцию, которая перельет данные.

    # Инициализируем объявленные таски.
    fact_dict = load_fact()

    cross_downstream(
        [users_dict, restaurants_dict, timestamps_dict],
        [products_dict, orders_dict]
    )
    products_dict >> fact_dict
    orders_dict >> fact_dict


stg_bonus_system_users_dag = sprint5_example_dds_users_restaurants_timestamps_products_orders_fact_dag()
