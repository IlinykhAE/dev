from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel
import datetime


class TimestampDdsObj(BaseModel):
    ts: datetime.datetime
    year: int
    month: int
    day: int
    date: datetime.date
    time: datetime.time


class TimestampsStgData:

    def select_timestamp(self, conn: Connection, limit: int) -> List[TimestampDdsObj]:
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

        timestamp_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            timestamp_data = str2json(json_str)

            # Создаем объект TimestampsDdsObj
            if timestamp_data['final_status'] in ['CANCELLED', 'CLOSED']:
                timestamp_obj = TimestampDdsObj(
                    ts=datetime.datetime.strptime(timestamp_data['date'], "%Y-%m-%d %H:%M:%S"),
                    year=datetime.datetime.strptime(timestamp_data['date'], "%Y-%m-%d %H:%M:%S").year,
                    month=datetime.datetime.strptime(timestamp_data['date'], "%Y-%m-%d %H:%M:%S").month,
                    day=datetime.datetime.strptime(timestamp_data['date'], "%Y-%m-%d %H:%M:%S").day,
                    date=datetime.datetime.strptime(timestamp_data['date'], "%Y-%m-%d %H:%M:%S").date(),
                    time=datetime.datetime.strptime(timestamp_data['date'], "%Y-%m-%d %H:%M:%S").time()
                )
                timestamp_objects.append(timestamp_obj)

        return timestamp_objects


class TimestampsDdsData:

    def insert_timestamp(self, conn: Connection, timestamp: TimestampDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_timestamps(ts, year, month, day, date, time)
                    VALUES (%(ts)s, %(year)s, %(month)s, %(day)s, %(date)s, %(time)s)
                    ON CONFLICT (ts) DO UPDATE
                    SET
                        year = EXCLUDED.year,
                        month = EXCLUDED.month,
                        day = EXCLUDED.day,
                        date = EXCLUDED.date,
                        time = EXCLUDED.time;
                """,
                {
                    "ts": timestamp.ts,
                    "year": timestamp.year,
                    "month": timestamp.month,
                    "day": timestamp.day,
                    "date": timestamp.date,
                    "time": timestamp.time,
                },
            )


class TimestampDdsLoader:
    WF_KEY = "example_timestamps_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"

    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = TimestampsStgData()
        self.dds = TimestampsDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_timestamps(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_timestamp(conn, last_loaded)  # ← ПЕРЕДАЕМ last_loaded, а не BATCH_LIMIT
            
            self.log.info(f"Found {len(load_queue)} timestamps to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for timestamp in load_queue:
                self.dds.insert_timestamp(conn, timestamp)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            # with conn.cursor() as cur:
            #     cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_timestamps")
            #     max_id = cur.fetchone()[0]
            #     wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id
            
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")