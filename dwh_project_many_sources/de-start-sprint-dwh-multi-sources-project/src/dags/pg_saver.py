from datetime import datetime
from typing import Any
from lib.dict_util import json2str
from psycopg import Connection


class PgSaver:

    def dell_object(self, conn: Connection):
        with conn.cursor() as cur:
            cur.execute("""TRUNCATE TABLE stg.deliveriessystem_couriers;""")

    def dell_deliveries(self, conn: Connection):
        with conn.cursor() as cur:
            cur.execute("""TRUNCATE TABLE stg.deliveriessystem_deliveries;""")

    def save_object(self, conn: Connection, val: Any):
        str_val = json2str(val)
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO stg.deliveriessystem_couriers(object_value)
                    VALUES (%(object_value)s)
                """,
                {
                    "object_value": str_val
                }
            )

    def save_deliveries(self, conn: Connection, val: Any):
        str_val = json2str(val)
        with conn.cursor() as cur:
            cur.execute(
                """
                    INSERT INTO stg.deliveriessystem_deliveries(object_value)
                    VALUES (%(object_value)s)
                """,
                {
                    "object_value": str_val
                }
            )

    # def save_user(self, conn: Connection, id: str, update_ts: datetime, val: Any):
    #     str_val = json2str(val)
    #     with conn.cursor() as cur:
    #         cur.execute(
    #             """
    #                 INSERT INTO stg.ordersystem_users(object_id, object_value, update_ts)
    #                 VALUES (%(id)s, %(val)s, %(update_ts)s)
    #                 ON CONFLICT (object_id) DO UPDATE
    #                 SET
    #                     object_value = EXCLUDED.object_value,
    #                     update_ts = EXCLUDED.update_ts;
    #             """,
    #             {
    #                 "id": id,
    #                 "val": str_val,
    #                 "update_ts": update_ts
    #             }
    #         )
