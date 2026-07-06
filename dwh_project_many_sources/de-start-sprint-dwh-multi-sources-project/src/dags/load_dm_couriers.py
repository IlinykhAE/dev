from logging import Logger
from typing import List

from lib.stg_settings_repository import EtlSetting, StgEtlSettingsRepository
from lib.pg_connect import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel


class CouriersDdsObj(BaseModel):
    courier_id: str
    courier_name: str


class CouriersStgData:

    def select_courier(self, conn: Connection) -> List[CouriersDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT object_value, id
                    FROM stg.deliveriessystem_couriers
                    ORDER BY id ASC
                """
            )
            result = cur.fetchall()

        courier_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)

            # Используем str2json для преобразования JSON строки в словарь
            courier_data = str2json(json_str)

            # Создаем объект CouriersDdsObj
            courier_obj = CouriersDdsObj(
                courier_id=courier_data['_id'],
                courier_name=courier_data['name']
            )
            courier_objects.append(courier_obj)

        return courier_objects


class CouriersDdsData:

    def insert_courier(self, conn: Connection, courier: CouriersDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_couriers(courier_id, courier_name)
                    VALUES (%(courier_id)s, %(courier_name)s)
                    ON CONFLICT (courier_id) DO UPDATE
                    SET
                        courier_name = EXCLUDED.courier_name;
                """,
                {
                    "courier_id": courier.courier_id,
                    "courier_name": courier.courier_name
                },
            )


class CouriersDdsLoader:
    WF_KEY = "example_couriers_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    
    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = CouriersStgData()
        self.dds = CouriersDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_couriers(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            # last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_courier(conn)  # ← ПЕРЕДАЕМ last_loaded, а не BATCH_LIMIT

            self.log.info(f"Found {len(load_queue)} couriers to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for courier in load_queue:
                self.dds.insert_courier(conn, courier)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            # with conn.cursor() as cur:
            #     cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_users")
            #     max_id = cur.fetchone()[0]
            #     wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id

            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")
