from logging import Logger
from typing import List

from examples.stg import EtlSetting, StgEtlSettingsRepository
from lib import PgConnect
from lib.dict_util import str2json, json2str
from psycopg import Connection
from pydantic import BaseModel


class UserDdsObj(BaseModel):
    user_id: str
    user_name: str
    user_login: str


class UsersStgData:

    def select_user(self, conn: Connection, limit: int) -> List[UserDdsObj]:
        with conn.cursor() as cur:
            cur.execute(
                """
                    SELECT object_value, id
                    FROM stg.ordersystem_users
                    WHERE id > %(limit)s
                    ORDER BY id ASC
                """, {
                    "limit": limit
                }
            )
            result = cur.fetchall()

        user_objects = []
        for row in result:
            # Проверяем тип данных и преобразуем в строку если нужно
            json_str = row[0]
            if not isinstance(json_str, (str, bytes, bytearray)):
                json_str = str(json_str)
            
            # Используем str2json для преобразования JSON строки в словарь
            user_data = str2json(json_str)
            
            # Создаем объект UserDdsObj
            user_obj = UserDdsObj(
                user_id=user_data['_id'],
                user_name=user_data['name'],
                user_login=user_data['login']
            )
            user_objects.append(user_obj)
        
        return user_objects


class UsersDdsData:

    def insert_user(self, conn: Connection, user: UserDdsObj) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO dds.dm_users(user_id, user_name, user_login)
                    VALUES (%(user_id)s, %(user_name)s, %(user_login)s)
                    ON CONFLICT (user_id) DO UPDATE
                    SET
                        user_name = EXCLUDED.user_name,
                        user_login = EXCLUDED.user_login;
                """,
                {
                    "user_id": user.user_id,
                    "user_name": user.user_name,
                    "user_login": user.user_login
                },
            )


class UserDdsLoader:
    WF_KEY = "example_users_stg_to_dds_workflow"
    LAST_LOADED_ID_KEY = "last_loaded_id"
    
    def __init__(self, pg_dest: PgConnect, log: Logger) -> None:
        self.pg_dest = pg_dest
        self.stg = UsersStgData()
        self.dds = UsersDdsData()
        self.settings_repository = StgEtlSettingsRepository()
        self.log = log

    def load_users(self):
        with self.pg_dest.connection() as conn:

            # Прочитываем состояние загрузки
            wf_setting = self.settings_repository.get_setting_dds(conn, self.WF_KEY)
            if not wf_setting:
                wf_setting = EtlSetting(id=0, workflow_key=self.WF_KEY, workflow_settings={self.LAST_LOADED_ID_KEY: -1})

            # Вычитываем очередную пачку объектов.
            last_loaded = wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]
            load_queue = self.stg.select_user(conn, last_loaded)  # ← ПЕРЕДАЕМ last_loaded, а не BATCH_LIMIT
            
            self.log.info(f"Found {len(load_queue)} users to load.")
            if not load_queue:
                self.log.info("Quitting.")
                return

            # Сохраняем объекты в базу dwh.
            for user in load_queue:
                self.dds.insert_user(conn, user)

            # Сохраняем прогресс.
            # Для определения последнего ID нужно выполнить дополнительный запрос
            with conn.cursor() as cur:
                cur.execute("SELECT COALESCE(MAX(id), 0) FROM stg.ordersystem_users")
                max_id = cur.fetchone()[0]
                wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY] = max_id
            
            wf_setting_json = json2str(wf_setting.workflow_settings)
            self.settings_repository.save_setting_dds(conn, wf_setting.workflow_key, wf_setting_json)

            self.log.info(f"Load finished on {wf_setting.workflow_settings[self.LAST_LOADED_ID_KEY]}")