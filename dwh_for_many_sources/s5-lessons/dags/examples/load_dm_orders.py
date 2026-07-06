from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime


class OrderDdsObj(BaseModel):
    order_key: str
    order_status: str
    restaurant_id: int
    timestamp_id: int
    user_id: int


class OrdersStgData:

    def select_restaurant(self, conn: Connection, restaurant_id: str) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id
                    FROM dds.dm_restaurants
                    WHERE restaurant_id = %(restaurant_id)s
                """, {
                    "restaurant_id": restaurant_id
                }
            )
            result = cur.fetchone()

        if result is None:
            raise ValueError(f"Restaurant with id '{restaurant_id}' not found")

        return result[0]
    
    def select_user(self, conn: Connection, user_id: str) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id
                    FROM dds.dm_users
                    WHERE user_id = %(user_id)s
                """, {
                    "user_id": user_id
                }
            )
            result = cur.fetchone()

        if result is None:
            raise ValueError(f"User with id '{user_id}' not found")

        return result[0]
    
    def select_timestamp(self, conn: Connection, ts: datetime.datetime) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id
                    FROM dds.dm_timestamps
                    WHERE ts = %(ts)s
                """, {
                    "ts": ts
                }
            )
            result = cur.fetchone()

        if result is None:
            raise ValueError(f"Timestamp with ts '{ts}' not found")

        return result[0]

    def select_order(self, conn: Connection, limit: int) -> List[OrderDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT object_value, id
                    FROM stg.ordersystem_orders
                    WHERE id > %(limit)s
                    ORDER BY id ASC
                """, {
                    "limit": limit
                }
            )
            result = cur.fetchall()

        order_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            order_data = str2json(json_str)
            restaurant_id_for_select = order_data['restaurant']['id']
            restaurant_id = self.select_restaurant(conn, restaurant_id_for_select)
            timestamp_id_for_select = order_data['date']
            timestamp_id = self.select_timestamp(conn, timestamp_id_for_select)
            user_id_for_select = order_data['user']['id']
            user_id = self.select_user(conn, user_id_for_select)
            # Создаем объект OrderDdsObj
            order_obj = OrderDdsObj(
                order_key=order_data['_id'],
                order_status=order_data['final_status'],
                restaurant_id=restaurant_id,
                timestamp_id=timestamp_id,
                user_id=user_id
            )
            order_objects.append(order_obj)

        return order_objects


class OrdersDdsData:

    def insert_order(self, conn: Connection, order: OrderDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_orders(order_key, order_status, restaurant_id, timestamp_id, user_id)
                    VALUES (%(order_key)s, %(order_status)s, %(restaurant_id)s, %(timestamp_id)s, %(user_id)s)
                    ON CONFLICT (order_key) DO UPDATE
                    SET
                        order_key = EXCLUDED.order_key,
                        order_status = EXCLUDED.order_status,
                        restaurant_id = EXCLUDED.restaurant_id,
                        timestamp_id = EXCLUDED.timestamp_id,
                        user_id = EXCLUDED.user_id;
                """,
                {
                    "order_key": order.order_key,
                    "order_status": order.order_status,
                    "restaurant_id": order.restaurant_id,
                    "timestamp_id": order.timestamp_id,
                    "user_id": order.user_id
                },
            )


class OrdersDdsLoader:
    WF_KEY = "example_orders_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"

    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = OrdersStgData()
        self.dds = OrdersDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_orders(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_order(conn, last_loaded)
            
            self.log.info(f"Found {len(load_queue)} orders to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for order in load_queue:
                self.dds.insert_order(conn, order)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            with conn.cursor() as cur:
                cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_orders")
                max_id = cur.fetchone()[0]
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id

            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")
