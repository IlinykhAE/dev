import requests
import os

def_url = 'https://swapi.py4e.com/api/'


class APIRequester:
    def __init__(self, base_url):
        self.base_url = base_url

    def get(self):
        try:
            response = requests.get(self.base_url)
            if response.status_code != '200':
                if response.raise_for_status() is not None:
                    return '<ошибка на сервере>'
                return response
        except requests.ConnectionError:
            return '<сетевая ошибка>'
        except requests.HTTPError:
            return '<ошибка на сервере>'


class SWRequester(APIRequester):
    """Класс-наследник, для получения информации о категориях"""
    def get_sw_categories(self):
        response = self.get()
        return response.json().keys()

    def get_sw_info(self, sw_type):
        response = requests.get(f'{self.base_url}{sw_type}/')
        return response.text


def save_sw_data():
    swreq_object = SWRequester(def_url)
    os.makedirs('data', exist_ok=True)
    categories = swreq_object.get_sw_categories()
    for category in categories:
        category_info = swreq_object.get_sw_info(category)
        with open(f'/Users/ilinykhae/Desktop/dev/swapi/data/{category}.txt',
                  'w', encoding='utf-8') as file:
            file.write(category_info)
            file.close()


save_sw_data()
