from logging import Logger
from typing import List

from lib.stg_settings_repository import EtlSetting, StgEtlSettingsRepository
from lib.pg_connect import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
from datetime import datetime


class DeliveriesDdsObj(BaseModel):
    order_id: int
    delivery_id: str
    courier_id: int
    address: str
    delivery_ts: datetime
    rate: int
    sum: float
    tip_sum: float


class DeliveriesStgData:

    def select_order(self, conn: Connection, order_id: str) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id
                    FROM dds.dm_orders
                    WHERE order_key = %(order_id)s
                """, {
                    "order_id": order_id
                }
            )
            result = cur.fetchone()
        if result is None:
            return None

        return result[0]

    def select_courier(self, conn: Connection, courier_id: str) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id
                    FROM dds.dm_couriers
                    WHERE courier_id = %(courier_id)s
                """, {
                    "courier_id": courier_id
                }
            )
            result = cur.fetchone()
        if result is None:
            raise ValueError(f"Courier with id '{courier_id}' not found")

        return result[0]

    def select_deliveries(self, conn: Connection) -> List[DeliveriesDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT object_value, id
                    FROM stg.deliveriessystem_deliveries
                    ORDER BY id ASC
                """
            )
            result = cur.fetchall()

        deliveries_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            delivery_data = str2json(json_str)
            order_id = self.select_order(conn, delivery_data['order_id'])
            if order_id is None:
                continue
            else:
                # Создаем объект DeliveriesDdsObj
                delivery_obj = DeliveriesDdsObj(
                    order_id=self.select_order(conn, delivery_data['order_id']),
                    delivery_id=delivery_data['delivery_id'],
                    courier_id=self.select_courier(conn, delivery_data['courier_id']),
                    address=delivery_data['address'],
                    delivery_ts=delivery_data['delivery_ts'],
                    rate=delivery_data['rate'],
                    sum=delivery_data['sum'],
                    tip_sum=delivery_data['tip_sum']
                )
            deliveries_objects.append(delivery_obj)

        return deliveries_objects


class DeliveriesDdsData:

    def insert_deliveries(self, conn: Connection, deliveries: DeliveriesDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_deliveries(order_id, delivery_id, courier_id, address, delivery_ts, rate, sum, tip_sum)
                    VALUES (%(order_id)s, %(delivery_id)s, %(courier_id)s, %(address)s, %(delivery_ts)s, %(rate)s, %(sum)s, %(tip_sum)s)
                    ON CONFLICT (delivery_id) DO UPDATE
                    SET
                        order_id = EXCLUDED.order_id,
                        delivery_id = EXCLUDED.delivery_id,
                        courier_id = EXCLUDED.courier_id,
                        address = EXCLUDED.address,
                        delivery_ts = EXCLUDED.delivery_ts,
                        rate = EXCLUDED.rate,
                        sum = EXCLUDED.sum,
                        tip_sum = EXCLUDED.tip_sum;
                """,
                {
                    "order_id": deliveries.order_id,
                    "delivery_id": deliveries.delivery_id,
                    "courier_id": deliveries.courier_id,
                    "address": deliveries.address,
                    "delivery_ts": deliveries.delivery_ts,
                    "rate": deliveries.rate,
                    "sum": deliveries.sum,
                    "tip_sum": deliveries.tip_sum
                },
            )


class DeliveriesDdsLoader:
    WF_KEY = "example_delivery_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    
    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = DeliveriesStgData()
        self.dds = DeliveriesDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_deliveries(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            # last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_deliveries(conn)

            self.log.info(f"Found {len(load_queue)} deliveries to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for delivery in load_queue:
                self.dds.insert_deliveries(conn, delivery)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            # with conn.cursor() as cur:
            #     cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_users")
            #     max_id = cur.fetchone()[0]
            #     wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id

            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")
