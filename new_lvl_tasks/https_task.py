import requests


cities = [
    'Омск',
    'Калининград',
    'Челябинск',
    'Владивосток',
    'Красноярск',
    'Москва',
    'Екатеринбург'
]


def make_url(city):
    # в URL задаём город, в котором узнаем погоду
    return f'http://wttr.in/{city}'


def make_parameters():
    params = {
        'format': 2,  # погода одной строкой
        'M': ''  # скорость ветра в "м/с"
    }
    return params


def what_weather(city):
    # Напишите тело этой функции.
    # Не изменяйте остальной код!
    weather_parameters = make_parameters()
    url = make_url(city)
    try:
        response = requests.get(url, params=weather_parameters)
        response.raise_for_status()
        return response.text
    except requests.ConnectionError:
        return '<сетевая ошибка>'
    except requests.HTTPError:
        return '<ошибка на сервере погоды>'
    
print('Погода в городах:')
for city in cities:
    print(city, what_weather(city))