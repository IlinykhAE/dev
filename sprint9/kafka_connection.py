import json
import time
from confluent_kafka import Consumer


def error_callback(err):
    print('Something went wrong: {}'.format(err))


def main():
    # Установка параметров консьюмера
    host = 'rc1a-7lnfra79v8i56242.mdb.yandexcloud.net'
    port = '9091'
    user = 'eclipse337'
    password = 'nbvf1998'
    cert_path = 'C:\\Users\\eclip\\.kafka\\YandexInternalRootCA.crt'
    group = 'main-consumer-group'

    params = {
        'bootstrap.servers': f'{host}:{port}',
        'security.protocol': 'SASL_SSL',
        'ssl.ca.location': cert_path,
        'sasl.mechanism': 'SCRAM-SHA-512',
        'sasl.username': user,
        'sasl.password': password,
        'group.id': group,
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False,
        'error_cb': error_callback,
        'debug': 'all',
        'client.id': 'someclientkey'
    }

    # Инициализация консьюмера
    consumer = Consumer(params)

    # Подписка консьюмера на топик Kafka
    topic = 'order-service_orders'
    consumer.subscribe([topic])

    # Запуск бесконечного цикла
    timeout: float = 3.0
    msg = consumer.poll(timeout=timeout)
    if not msg:
        return None

    if msg.error():
        raise Exception(msg.error())

    val = msg.value().decode()
    return json.loads(val)


if __name__ == '__main__':
    main()
