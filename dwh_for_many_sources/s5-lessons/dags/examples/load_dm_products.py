from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime


class ProductDdsObj(BaseModel):
    product_id: str
    product_name: str
    product_price: float
    active_from: datetime.datetime
    active_to: datetime.datetime
    restaurant_id: int


class ProductsStgData:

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

    def select_product(self, conn: Connection) -> List[ProductDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT object_value, id
                    FROM stg.ordersystem_orders
                    ORDER BY id ASC
                """
            )
            result = cur.fetchall()

        product_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            product_data = str2json(json_str)
            restaurant_id_for_select = product_data['restaurant']['id']
            restaurant_id = self.select_restaurant(conn, restaurant_id_for_select)
            for product in product_data['order_items']:

                # Создаем объект ProductDdsObj
                product_obj = ProductDdsObj(
                    product_id=product['id'],
                    product_name=product['name'],
                    product_price=product['price'],
                    active_from=datetime.datetime.strptime(product_data['update_ts'], "%Y-%m-%d %H:%M:%S"),
                    active_to=datetime.datetime.strptime('2099-12-31 00:00:00', "%Y-%m-%d %H:%M:%S"),
                    restaurant_id=restaurant_id
                )
                product_objects.append(product_obj)

        return product_objects


class ProductsDdsData:

    def insert_product(self, conn: Connection, product: ProductDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_products(product_id, product_name, product_price, active_from, active_to, restaurant_id)
                    VALUES (%(product_id)s, %(product_name)s, %(product_price)s, %(active_from)s, %(active_to)s, %(restaurant_id)s)
                    ON CONFLICT (product_id) DO UPDATE
                    SET
                        product_id = EXCLUDED.product_id,
                        product_name = EXCLUDED.product_name,
                        product_price = EXCLUDED.product_price,
                        active_from = EXCLUDED.active_from,
                        active_to = EXCLUDED.active_to,
                        restaurant_id = EXCLUDED.restaurant_id;
                """,
                {
                    "product_id": product.product_id,
                    "product_name": product.product_name,
                    "product_price": product.product_price,
                    "active_from": product.active_from,
                    "active_to": product.active_to,
                    "restaurant_id": product.restaurant_id
                },
            )


class ProductDdsLoader:
    WF_KEY = "example_products_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"

    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = ProductsStgData()
        self.dds = ProductsDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_products(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_product(conn)
            
            self.log.info(f"Found {len(load_queue)} products to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for product in load_queue:
                self.dds.insert_product(conn, product)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            # with conn.cursor() as cur:
            #     cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_products")
            #     max_id = cur.fetchone()[0]
            #     wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id
            
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")