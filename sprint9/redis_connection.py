import redis


def main():
# указываем параметры, которые необходимы для подключения
    host = 'c-c9q6bln4a7gl0ncp6f3o.rw.mdb.yandexcloud.net'
    port = '6380'
    password = 'nbvf1998'
    ca_path = 'C:\\Users\\eclip\\.redis\\YandexInternalRootCA.crt'

# инициализируем клиент, с помощью которого будем подключаться к Redis
    client = redis.StrictRedis(
            host=host,
            port=port,
            password=password,
            ssl=True,
            ssl_ca_certs=ca_path)

# просто подключиться недостаточно, да и неинтересно: нужно же ещё и поработать с хранилищем

# запишем в Redis ключ here_is_the_key и соответствующее ему строковое значение string value
    # client.set("here_is_the_key", "string value")

# получим значение ключа с помощью команды get
    result = client.get("626a81ce9a8cd1920641e264")
    if not result:
        print("Запись с указанным ключом не найдена.")
        return

    result = result.decode("utf-8")
    print(result)

if __name__ == '__main__':
    main()