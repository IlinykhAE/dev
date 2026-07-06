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


class CouriersAPI:
    def __init__(self, base_url: str, nickname: str, cohort: str, api_key: str):
        self.base_url = base_url
        self.headers = {
            "X-Nickname": nickname,
            "X-Cohort": cohort,
            "X-API-KEY": api_key
        }

    def get_couriers(self, **params) -> List[Dict]:
        all_couriers = []
        offset = 0
        limit = 50  # Максимальный лимит API

        while True:
            params = {
                "limit": limit,
                "offset": offset,
                "sort_field": "_id",  # Сортируем по ID для стабильности
                "sort_direction": "asc"
            }

            response = requests.get(
                f"{self.base_url}/couriers",
                headers=self.headers,
                params=params
            )
            response.raise_for_status()

            batch = response.json()

            # Если пустой ответ - заканчиваем
            if not batch:
                break

            all_couriers.extend(batch)
            print(f"Загружено {len(batch)} записей, всего: {len(all_couriers)}")

            # Если получили меньше лимита - это последняя страница
            if len(batch) < limit:
                break

            offset += limit

        return all_couriers


class CouriersLoader:
    # _LOG_THRESHOLD = 2
    # _SESSION_LIMIT = 10000

    WF_KEY = "deliverie_couriers_origin_to_stg_workflow"
    LAST_LOADED_TS_KEY = "last_loaded_ts"

    def __init__(self, pg_dest: PgConnect, log: Logger, base_url: str, nickname: str, cohort: str, api_key: str) -> None:
        self.pg_dest = pg_dest
        self.origin = CouriersAPI(base_url, nickname, cohort, api_key)
        self.stg = PgSaver()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_couriers(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_TS_KEY: datetime(2022, 1, 1).isoformat()})

            # Вычитываем очередную пачку объектов.
            # last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.origin.get_couriers()
            # load_queue = self.stg.select_order(conn, last_loaded)

            self.log.info(f"Found {len(load_queue)} couriers to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Удаляем прошлые записи о курьерах

            self.stg.dell_object(conn)

            # Сохраняем объекты в базу dwh.
            for courier in load_queue:
                self.stg.save_object(conn, courier)

            # Сохраняем прогресс.

            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_TS_KEY]}")
