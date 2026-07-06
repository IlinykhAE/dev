Привет, в папке dags лежат все DAG'и


stg_load_currencies.py и stg_load_transactions.py DAG'и которые, поставляют данные из источника PostgreSQL.

cdm_load_mart.py DAG формирования витрины в Vertica


Параметры подключения к Vertica:
{'student_db_connection': {'dbname': 'dwh',
                           'host': 'vertica.data-engineer.education-services.ru',
                           'lifetime': 30,
                           'password': 'e8e225812e6e4d70b1edde17ea495ab4',
                           'port': 5433,
                           'user': 'vt251121cf119f'}}