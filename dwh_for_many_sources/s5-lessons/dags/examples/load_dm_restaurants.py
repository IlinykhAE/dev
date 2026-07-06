from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime


class RestaurantDdsObj(BaseModel):
    restaurant_id: str
    restaurant_name: str
    active_from: datetime.datetime
    active_to: datetime.datetime


class RestaurantsStgData:

    def select_restaurant(self, conn: Connection, limit: int) -> List[RestaurantDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT object_value, id
                    FROM stg.ordersystem_restaurants
                    WHERE id > %(limit)s
                    ORDER BY id ASC
                """, {
                    "limit": limit
                }
            )
            result = cur.fetchall()

        restaurant_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)
            
            # Используем str2json для преобразования JSON строки в словарь
            restaurant_data = str2json(json_str)
            
            # Создаем объект RestaurantsDdsObj
            restaurant_obj = RestaurantDdsObj(
                restaurant_id=restaurant_data['_id'],
                restaurant_name=restaurant_data['name'],
                active_from=restaurant_data['update_ts'],
                active_to=datetime.datetime.strptime('2099-12-31 00:00:00', "%Y-%m-%d %H:%M:%S")
            )
            restaurant_objects.append(restaurant_obj)
        
        return restaurant_objects


class RestaurantsDdsData:

    def insert_restaurant(self, conn: Connection, restaurant: RestaurantDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_restaurants(restaurant_id, restaurant_name, active_from, active_to)
                    VALUES (%(restaurant_id)s, %(restaurant_name)s, %(active_from)s, %(active_to)s)
                    ON CONFLICT (restaurant_id) DO UPDATE
                    SET
                        restaurant_name = EXCLUDED.restaurant_name,
                        active_from = EXCLUDED.active_from,
                        active_to = EXCLUDED.active_to;
                """,
                {
                    "restaurant_id": restaurant.restaurant_id,
                    "restaurant_name": restaurant.restaurant_name,
                    "active_from": restaurant.active_from,
                    "active_to": restaurant.active_to
                },
            )


class RestaurantDdsLoader:
    WF_KEY = "example_restaurants_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    
    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = RestaurantsStgData()
        self.dds = RestaurantsDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_restaurants(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_restaurant(conn, last_loaded)  # ← ПЕРЕДАЕМ last_loaded, а не BATCH_LIMIT
            
            self.log.info(f"Found {len(load_queue)} restaurants to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for restaurant in load_queue:
                self.dds.insert_restaurant(conn, restaurant)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            with conn.cursor() as cur:
                cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_restaurants")
                max_id = cur.fetchone()[0]
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id
            
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")