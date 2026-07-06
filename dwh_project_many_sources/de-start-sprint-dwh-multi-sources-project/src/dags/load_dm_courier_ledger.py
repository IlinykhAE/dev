from logging import Logger
from typing import List

from elib.stg_settings_repository import EtlSetting, StgEtlSettingsRepository
from lib.pg_connect import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime
from psycopg.rows import dict_row


class DmCourDdsObj(BaseModel):
    courier_id: str
    courier_name: str
    settlement_year: int
    settlement_month: int
    orders_count: int
    orders_total_sum: float
    rate_avg: float
    order_processing_fee: float
    courier_order_sum: float
    courier_tips_sum: float
    courier_reward_sum: float


class DmCourDdsData:

    def select_dm(self, conn: Connection) -> List[DmCourDdsObj]:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                    select
                        c.courier_id as courier_id,
                        c.courier_name as courier_name,
                        t."year" as settlement_year,
                        t."month" as settlement_month,
                        count(DISTINCT o.id) as orders_count,
                        sum(d.sum) as orders_total_sum,
                        avg(d.rate) as rate_avg,
                        sum(d.sum) * 0.25 as order_processing_fee,
                        case
                            when avg(d.rate) < 4 then greatest(sum(d.sum) * 0.05, 100)
                            when avg(d.rate) < 4.5 then greatest(sum(d.sum) * 0.07, 150)
                            when avg(d.rate) < 4.9 then greatest(sum(d.sum) * 0.08, 175)
                            else greatest(sum(d.sum) * 0.1, 200)
                        end as courier_order_sum,
                        sum(d.tip_sum) as courier_tips_sum,
                        case
                            when avg(d.rate) < 4 then greatest(sum(d.sum) * 0.05, 100)
                            when avg(d.rate) < 4.5 then greatest(sum(d.sum) * 0.07, 150)
                            when avg(d.rate) < 4.9 then greatest(sum(d.sum) * 0.08, 175)
                            else greatest(sum(d.sum) * 0.1, 200)
                        end + (sum(d.tip_sum) * 0.95) as courier_reward_sum
                    from dds.dm_deliveries d
                    join dds.dm_couriers c on d.courier_id = c.id
                    join dds.dm_orders o on d.order_id = o.id
                    join dds.dm_timestamps t on o.timestamp_id = t.id
                    group by
                        c.courier_id,
                        c.courier_name,
                        t."year",
                        t."month"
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
            # Создаем объект DmCourDdsObj
            dm_obj = DmCourDdsObj(
                courier_id=row['courier_id'],
                courier_name=row['courier_name'],
                settlement_year=row['settlement_year'],
                settlement_month=row['settlement_month'],
                orders_count=row['orders_count'],
                orders_total_sum=row['orders_total_sum'],
                rate_avg=row['rate_avg'],
                order_processing_fee=row['order_processing_fee'],
                courier_order_sum=row['courier_order_sum'],
                courier_tips_sum=row['courier_tips_sum'],
                courier_reward_sum=row['courier_reward_sum'],
            )
            dm_objects.append(dm_obj)

        return dm_objects


class DmCourCdmData:

    def insert_dm(self, conn: Connection, dm: DmCourDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO cdm.dm_courier_ledger(
                    courier_id,
                    courier_name,
                    settlement_year,
                    settlement_month,
                    orders_count,
                    orders_total_sum,
                    rate_avg,
                    order_processing_fee,
                    courier_order_sum,
                    courier_tips_sum,
                    courier_reward_sum
                )
                VALUES (
                    %(courier_id)s, 
                    %(courier_name)s, 
                    %(settlement_year)s, 
                    %(settlement_month)s, 
                    %(orders_count)s, 
                    %(orders_total_sum)s, 
                    %(rate_avg)s, 
                    %(order_processing_fee)s, 
                    %(courier_order_sum)s,
                    %(courier_tips_sum)s,
                    %(courier_reward_sum)s
                )
                ON CONFLICT (courier_id, settlement_year, settlement_month) DO UPDATE
                SET
                    orders_count = EXCLUDED.orders_count,
                    courier_name = EXCLUDED.courier_name,
                    orders_total_sum = EXCLUDED.orders_total_sum,
                    rate_avg = EXCLUDED.rate_avg,
                    order_processing_fee = EXCLUDED.order_processing_fee,
                    courier_order_sum = EXCLUDED.courier_order_sum,
                    courier_tips_sum = EXCLUDED.courier_tips_sum,
                    courier_reward_sum = EXCLUDED.courier_reward_sum
                """,
                {
                    "courier_id": dm.courier_id,
                    "courier_name": dm.courier_name,
                    "settlement_year": dm.settlement_year,
                    "settlement_month": dm.settlement_month,
                    "orders_count": float(dm.orders_count),
                    "orders_total_sum": float(dm.orders_total_sum),
                    "rate_avg": float(dm.rate_avg),
                    "order_processing_fee": float(dm.order_processing_fee),
                    "courier_order_sum": float(dm.courier_order_sum),
                    "courier_tips_sum": float(dm.courier_tips_sum),
                    "courier_reward_sum": float(dm.courier_reward_sum)
                },
            )


class DmCourLoader:
    # WF_KEY = "example_couriers_dds_to_stg_workflow"
    # LAST_LOADED_ID_KEY = "last_loaded_id"

    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.dds = DmCourDdsData()
        self.cdm = DmCourCdmData()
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
