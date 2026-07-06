from typing import List
from urllib.parse import quote_plus as quote
from pymongo.mongo_client import MongoClient
import datetime
from airflow.models.variable import Variable


class MongoConnect:
    def __init__(self,
                 cert_path: str,
                 user: str,
                 pw: str,
                 host: str,
                 rs: str,
                 auth_db: str,
                 main_db: str
                ) -> None:
        self.user = user
        self.pw = pw
        self.hosts = [host]
        self.replica_set = rs
        self.auth_db = auth_db
        self.main_db = main_db
        self.cert_path = cert_path

    def url(self) -> str:
        return 'mongodb://{user}:{pw}@{hosts}/?replicaSet={rs}&authSource={auth_src}'.format(
            user=quote(self.user),
            pw=quote(self.pw),
            hosts=','.join(self.hosts),
            rs=self.replica_set,
            auth_src=self.auth_db)

    def client(self):
        return MongoClient(self.url(), tlsCAFile=self.cert_path)[self.main_db]


# Создаём клиент к БД
mongo_connect = MongoConnect(cert_path, db_user, db_pw, hosts, rs, db, db)
self.dbs = mongo_connect.client()

# Объявляем параметры фильтрации
filter = {'update_ts': {'$gt': datetime.utcnow()}}

sort = [('update_ts', 1)]

# Вычитываем документы из MongoDB с применением фильтра и сортировки
docs = list(self.dbs.get_collection(collection_name).find(filter=filter, sort=sort, limit=100)) 