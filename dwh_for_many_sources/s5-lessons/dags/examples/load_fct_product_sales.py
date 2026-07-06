from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime


class FactDdsObj(BaseModel):
    product_id: int
    order_id: int
    count: int
    price: float
    total_sum: float
    bonus_payment: float
    bonus_grant: float


class FactStgData:

    def select_product(self, conn: Connection, product_id: str) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT id
                    FROM dds.dm_products
                    WHERE product_id = %(product_id)s
                """, {
                    "product_id": product_id
                }
            )
            result = cur.fetchone()

        if result is None:
            return -1

        return result[0]
    
    def select_order(self, conn: Connection, order_id: str):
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

        if not result:
            # Вместо исключения - возвращаем None и логируем
            return None

        return result[0]

    def select_fact(self, conn: Connection, limit: int) -> List[FactDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT event_value, id
                    FROM stg.bonussystem_events
                    WHERE id > %(limit)s and event_type = 'bonus_transaction'
                    ORDER BY id ASC
                """, {
                    "limit": limit
                }
            )
            result = cur.fetchall()

        fact_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            fact_data = str2json(json_str)
            order_id_for_select = fact_data['order_id']
            order_id = self.select_order(conn, order_id_for_select)
            if order_id is None:
                continue
            else:
                for product in fact_data['product_payments']:
                    product_id_for_select = product['product_id']
                    product_id = self.select_product(conn, product_id_for_select)
                    price = product['price']
                    total_sum = product['product_cost']
                    bonus_payment = product['bonus_payment']
                    bonus_grant = product['bonus_grant']
            # Создаем объект FactDdsObj
                    fact_obj = FactDdsObj(
                        product_id=product_id,
                        order_id=order_id,
                        count=product['quantity'],
                        price=price,
                        total_sum=total_sum,
                        bonus_payment=bonus_payment,
                        bonus_grant=bonus_grant
                    )
                    fact_objects.append(fact_obj)

        return fact_objects


class FactDdsData:

    def insert_fact(self, conn: Connection, fact: FactDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.fct_product_sales(product_id, order_id, count, price, total_sum, bonus_payment, bonus_grant)
                    VALUES (%(product_id)s, %(order_id)s, %(count)s, %(price)s, %(total_sum)s, %(bonus_payment)s, %(bonus_grant)s)
                    ON CONFLICT (product_id, order_id) DO UPDATE
                    SET
                        product_id = EXCLUDED.product_id,
                        order_id = EXCLUDED.order_id,
                        count = EXCLUDED.count,
                        price = EXCLUDED.price,
                        total_sum = EXCLUDED.total_sum,
                        bonus_payment = EXCLUDED.bonus_payment,
                        bonus_grant = EXCLUDED.bonus_grant;
                """,
                {
                    "product_id": fact.product_id,
                    "order_id": fact.order_id,
                    "count": fact.count,
                    "price": fact.price,
                    "total_sum": fact.total_sum,
                    "bonus_payment": fact.bonus_payment,
                    "bonus_grant": fact.bonus_grant
                },
            )


class FactDdsLoader:
    WF_KEY = "example_fact_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"

    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = FactStgData()
        self.dds = FactDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_fact(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_fact(conn, last_loaded)
            
            self.log.info(f"Found {len(load_queue)} facts to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for fact in load_queue:
                self.dds.insert_fact(conn, fact)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            with conn.cursor() as cur:
                cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.bonussystem_events")
                max_id = cur.fetchone()[0]
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id

            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")
