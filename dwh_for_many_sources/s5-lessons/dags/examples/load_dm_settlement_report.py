from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime
from psycopg.rows import dict_row


class DmDdsObj(BaseModel):
    restaurant_id: str
    restaurant_name: str
    settlement_date: datetime.date
    orders_count: int
    orders_total_sum: float
    orders_bonus_payment_sum: float
    orders_bonus_granted_sum: float
    order_processing_fee: float
    restaurant_reward_sum: float


class DmDdsData:

    def select_dm(self, conn: Connection) -> List[DmDdsObj]:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                    select
                        r.restaurant_id,
                        r.restaurant_name,
                        t.date as settlement_date,
                        count(DISTINCT o.id) as orders_count,
                        sum(fps.total_sum) as orders_total_sum,
                        sum(fps.bonus_payment) as orders_bonus_payment_sum,
                        sum(fps.bonus_grant) as orders_bonus_granted_sum,
                        sum(fps.total_sum) * 0.25 as order_processing_fee,
                        sum(fps.total_sum) - sum(fps.bonus_payment) - sum(fps.total_sum) * 0.25 as restaurant_reward_sum
                    from dds.fct_product_sales fps
                    join dds.dm_orders o on fps.order_id = o.id
                    join dds.dm_restaurants r on o.restaurant_id = r.id
                    join dds.dm_timestamps t on o.timestamp_id = t.id
                    where o.order_status = 'CLOSED'
                    group by
                        r.restaurant_id,
                        r.restaurant_name,
                        t.date
                    order by
                        settlement_date desc
                """
            )
            result = cur.fetchall()

        dm_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            # json_str = row[0]
            # if not isinstance(json_str, (str, bytes, bytearray)):
            #     json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            # dm_data = str2json(row)
            # Создаем объект DmDdsObj
            dm_obj = DmDdsObj(
                restaurant_id=row['restaurant_id'],
                restaurant_name=row['restaurant_name'],
                settlement_date=row['settlement_date'],
                orders_count=row['orders_count'],
                orders_total_sum=row['orders_total_sum'],
                orders_bonus_payment_sum=row['orders_bonus_payment_sum'],
                orders_bonus_granted_sum=row['orders_bonus_granted_sum'],
                order_processing_fee=row['order_processing_fee'],
                restaurant_reward_sum=row['restaurant_reward_sum']
            )
            dm_objects.append(dm_obj)

        return dm_objects


class DmCdmData:

    def insert_dm(self, conn: Connection, dm: DmDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO cdm.dm_settlement_report(
                    restaurant_id, 
                    restaurant_name, 
                    settlement_date, 
                    orders_count, 
                    orders_total_sum, 
                    orders_bonus_payment_sum, 
                    orders_bonus_granted_sum, 
                    order_processing_fee, 
                    restaurant_reward_sum
                )
                VALUES (
                    %(restaurant_id)s, 
                    %(restaurant_name)s, 
                    %(settlement_date)s, 
                    %(orders_count)s, 
                    %(orders_total_sum)s, 
                    %(orders_bonus_payment_sum)s, 
                    %(orders_bonus_granted_sum)s, 
                    %(order_processing_fee)s, 
                    %(restaurant_reward_sum)s
                )
                ON CONFLICT (restaurant_id, settlement_date) DO UPDATE
                SET
                    restaurant_name = EXCLUDED.restaurant_name,
                    orders_count = EXCLUDED.orders_count,
                    orders_total_sum = EXCLUDED.orders_total_sum,
                    orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
                    orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
                    order_processing_fee = EXCLUDED.order_processing_fee,
                    restaurant_reward_sum = EXCLUDED.restaurant_reward_sum
                """,
                {
                    "restaurant_id": dm.restaurant_id,
                    "restaurant_name": dm.restaurant_name,
                    "settlement_date": dm.settlement_date,
                    "orders_count": dm.orders_count,
                    "orders_total_sum": float(dm.orders_total_sum),
                    "orders_bonus_payment_sum": float(dm.orders_bonus_payment_sum),
                    "orders_bonus_granted_sum": float(dm.orders_bonus_granted_sum),
                    "order_processing_fee": float(dm.order_processing_fee),
                    "restaurant_reward_sum": float(dm.restaurant_reward_sum)
                },
            )


class DmCdmLoader:
    # WF_KEY = "example_fact_stg_to_dds_workflow"
    # LAST_LOADED_ID_KEY = "last_loaded_id"

    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.dds = DmDdsData()
        self.cdm = DmCdmData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_dm(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            # wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            # if not wf_setting:
            #     wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            # last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.dds.select_dm(conn)

            self.log.info(f"Found {len(load_queue)} dm to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for dm in load_queue:
                self.cdm.insert_dm(conn, dm)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            # with conn.cursor() as cur:
            #     cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.bonussystem_events")
            #     max_id = cur.fetchone()[0]
            #     wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id

            # wf_setting_json = json2str(wf_setting.workflow_settings)
            # self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            # self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")
