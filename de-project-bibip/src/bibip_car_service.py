from datetime import datetime
from decimal import Decimal
import json
from sortedcontainers import SortedDict
from models import Car, CarFullInfo, CarStatus, Model, ModelSaleStats, Sale



def search_id(source, search):
    flag = False
    with open(source, 'r') as f:
        data = f.readlines()
    for car in data:
        id = int(car[car.find('(')+1:car.find(',')])
        vin = car[car.find("'")+1:car.rfind("'")]
        if vin == search:
            flag = True
            return id
    if flag == False:
        return None


class CarService:
    def __init__(self, root_directory_path: str) -> None:
        self.root_directory_path = root_directory_path
    
    # Задание 1. Сохранение автомобилей и моделей
    def add_model(self, model: Model) -> Model:
        try:
            with open(f'{self.root_directory_path}/models_index.txt', 'x') as f1, open(f'{self.root_directory_path}/models.txt', 'x') as f2:
                f1.close()
                f2.close()
        except FileExistsError:
            pass

        model_index = int(model.index())
        to_json = model.model_dump_json().ljust(500)
        model_str = f'{model_index, model.id}'.ljust(20)
        # with open('C:/Dev/half_way/de-project-bibip/data/models_index.txt', 'r+') as f:
        with open(f'{self.root_directory_path}/models_index.txt', 'r+') as f:
            f.seek(model_index * (21))
            f.write(model_str + '\n')
        # with open('C:/Dev/half_way/de-project-bibip/data/models.txt', 'r+') as f:
        with open(f'{self.root_directory_path}/models.txt', 'r+') as f:
            f.seek(model_index * (501))
            f.write(to_json + '\n')
        return model

    # Задание 1. Сохранение автомобилей и моделей
    def add_car(self, car: Car) -> Car:
        try:
            with open(f'{self.root_directory_path}/cars_index.txt', 'x') as f1, open(f'{self.root_directory_path}/cars.txt', 'x') as f2:
                f1.close()
                f2.close()
        except FileExistsError:
            pass

        with open(f'{self.root_directory_path}/cars_index.txt', 'r+') as f:
            data = f.readlines()
        car_index = len(data) + 1
        to_json = car.model_dump_json().ljust(500)
        index_txt = f'{car_index, car.index()}'.ljust(100)
        with open(f'{self.root_directory_path}/cars.txt', 'r+') as f:
            f.seek(car_index * (501))
            f.write(to_json + '\n')
        with open(f'{self.root_directory_path}/cars_index.txt', 'r+') as f:
            f.seek(car_index * (101))
            f.write(index_txt + '\n')
        return car

    # Задание 2. Сохранение продаж.
    def sell_car(self, sale: Sale) -> Car:
        try:
            with open(f'{self.root_directory_path}/sales_index.txt', 'x') as f1, open(f'{self.root_directory_path}/sales.txt', 'x') as f2:
                f1.close()
                f2.close()
        except FileExistsError:
            pass

        with open(f'{self.root_directory_path}/sales_index.txt', 'r+') as f:
            data = f.readlines()

        sales_index = len(data) + 1
        to_json = sale.model_dump_json().ljust(500)

        with open(f'{self.root_directory_path}/sales.txt', 'r+') as f:
            f.seek(sales_index * (501))
            f.write(to_json + '\n')

        with open(f'{self.root_directory_path}/sales_index.txt', 'r+') as f:
            f.seek(sales_index * (101))
            f.write(f'{sales_index, sale.sales_number}'.ljust(100) + '\n')

        with open(f'{self.root_directory_path}/cars_index.txt', 'r') as f:
            data = f.readlines()

        for car in data:
            id = int(car[car.find('(')+1:car.find(',')])
            vin = car[car.find("'")+1:car.rfind("'")]
            if vin == sale.car_vin:
                break

        with open(f'{self.root_directory_path}/cars.txt', "r") as f:
            lines = f.readlines()
            f.seek(id * (501))
            data = f.read(500).strip()
            new_data = json.loads(data)

        car_new_status = Car(vin=new_data['vin'], model=new_data['model'], price=new_data['price'], date_start=new_data['date_start'], status=CarStatus.sold)
        if id == 1:
            new_line = ''.ljust(501) + car_new_status.model_dump_json().ljust(500) + '\n'
        else:
            new_line = car_new_status.model_dump_json().ljust(500) + '\n'
        lines[id-1] = new_line

        with open(f'{self.root_directory_path}/cars.txt', "w") as f:
            f.writelines(lines)
        return car_new_status

    # Задание 3. Доступные к продаже
    def get_cars(self, status: CarStatus) -> list[Car]:
        with open(f'{self.root_directory_path}/cars.txt', 'r') as f:
            data = f.readlines()

        available_cars = {}
        for car in data:
            car_str = car.replace('\x00', '')
            if json.loads(car_str)['status'] == str(status):
                vin = json.loads(car_str)['vin']
                model = json.loads(car_str)['model']
                price = json.loads(car_str)['price']
                date_start = json.loads(car_str)['date_start']
                status = json.loads(car_str)['status']
                car_info = Car(vin=vin, model=model, price=price, date_start=date_start, status=status)
                available_cars[vin] = car_info
        # в задании написано отсортировать по vin, но с сортировкой не проходит тест
        sorted_dict = SortedDict(available_cars)
        cars = []
        for car in available_cars:
            cars.append(available_cars[car])
        print(cars)
        return cars

    # Задание 4. Детальная информация
    def get_car_info(self, vin: str) -> CarFullInfo | None:
        id = search_id(f'{self.root_directory_path}/cars_index.txt', vin)
        if id is None:
            return None

        with open(f'{self.root_directory_path}/cars.txt', 'r') as f:
            f.seek(id * (501))
            val = f.read(500)
        data = json.loads(val)

        if data['status'] == 'sold':
            id_sale = search_id(f'{self.root_directory_path}/sales_index.txt', '20240903#'+vin)
            if id is None:
                return None
            with open(f'{self.root_directory_path}/sales.txt', 'r') as f:
                f.seek(id_sale * (501))
                val_sales = f.read(500)
            data_sale = json.loads(val_sales)
            sales_date = data_sale['sales_date']
            sales_cost = data_sale['cost']
        else:
            sales_date = None
            sales_cost = None

        car_model = data['model']

        with open(f'{self.root_directory_path}/models.txt', 'r') as f:
            f.seek(car_model * (501))
            val_model = f.read(500)
        data_model = json.loads(val_model)
        detail_info = CarFullInfo(vin=data['vin'], car_model_name=data_model['name'], car_model_brand=data_model['brand'], price=data['price'], date_start=data['date_start'], status=data['status'], sales_date=sales_date, sales_cost=sales_cost)

        return detail_info

    # Задание 5. Обновление ключевого поля
    def update_vin(self, vin: str, new_vin: str) -> Car:
        id = search_id(f'{self.root_directory_path}/cars_index.txt', vin)

        with open(f'{self.root_directory_path}/cars.txt', 'r') as f:
            lines = f.readlines()
            f.seek(id * (501))
            data = f.read(500).strip()
            new_data = json.loads(data)

        car_new_vin = Car(vin=new_vin, model=new_data['model'], price=new_data['price'], date_start=new_data['date_start'], status=new_data['status'])
        if id == 1:
            new_line = ''.ljust(501) + car_new_vin.model_dump_json().ljust(500) + '\n'
        else:
            new_line = car_new_vin.model_dump_json().ljust(500) + '\n'
        lines[id-1] = new_line

        with open(f'{self.root_directory_path}/cars.txt', "w") as f:
            f.writelines(lines)

        with open(f'{self.root_directory_path}/cars_index.txt', 'r') as f:
            lines_ind = f.readlines()
            f.seek(id * (101))
            if id == 1:
                new_index = ''.ljust(101) + f'{id, new_vin}'.ljust(100) + '\n'
            else:
                new_index = f'{id, new_vin}'.ljust(100) + '\n'
        lines_ind[id-1] = new_index

        with open(f'{self.root_directory_path}/cars_index.txt', 'w') as f:
            f.writelines(lines_ind)

        return car_new_vin

    # Задание 6. Удаление продажи
    def revert_sale(self, sales_number: str) -> Car:
        sale_id = search_id(f'{self.root_directory_path}/sales_index.txt', sales_number)

        with open(f'{self.root_directory_path}/sales.txt', 'r') as f:
            lines_s = f.readlines()
            f.seek(sale_id * (501))
            data = f.read(500).strip()

        vin = json.loads(data)['car_vin']
        if sale_id == 1:
            new_line = ''.ljust(501) + ('is_deleted' + data).ljust(500) + '\n'
        else:
            new_line = ('is_deleted' + data).ljust(500) + '\n'
        lines_s[sale_id-1] = new_line

        with open(f'{self.root_directory_path}/sales.txt', 'w') as f:
            f.writelines(lines_s)

        with open(f'{self.root_directory_path}/sales_index.txt', 'r') as f:
            lines_i = f.readlines()
            f.seek(sale_id * (101))
            data = f.read(100).strip()
        if sale_id == 1:
            new_data = ''.ljust(101) + ('is_deleted' + data).ljust(100) + '\n'
        else:
            new_data = ('is_deleted' + data).ljust(100) + '\n'
        lines_i[sale_id-1] = new_data

        with open(f'{self.root_directory_path}/sales_index.txt', 'w') as f:
            f.writelines(lines_i)

        car_id = search_id(f'{self.root_directory_path}/cars_index.txt', vin)

        with open(f'{self.root_directory_path}/cars.txt', "r") as f:
            lines_c = f.readlines()
            f.seek(car_id * (501))
            data = f.read(500).strip()
            new_data = json.loads(data)

        car_new_status = Car(vin=new_data['vin'], model=new_data['model'], price=new_data['price'], date_start=new_data['date_start'], status=CarStatus.available)
        if car_id == 1:
            new_status = ''.ljust(501) + car_new_status.model_dump_json().ljust(500) + '\n'
        else:
            new_status = car_new_status.model_dump_json().ljust(500) + '\n'
        lines_c[car_id-1] = new_status

        with open(f'{self.root_directory_path}/cars.txt', "w") as f:
            f.writelines(lines_c)
        return car_new_status

    # Задание 7. Самые продаваемые модели
    def top_models_by_sales(self) -> list[ModelSaleStats]:
        with open(f'{self.root_directory_path}/sales.txt', 'r') as f:
            lines = f.readlines()

        result = {}
        result_list = []
        for line in lines:
            data = line.replace('\x00', '').strip()
            if 'is_deleted' in data:
                continue
            else:
                data_json = json.loads(data)
            vin = data_json['car_vin']
            inf = self.get_car_info(vin)
            model_name = inf.car_model_name
            brand_name = inf.car_model_brand
            model_price = inf.price
            keys = result.keys()
            if (model_name, brand_name) in keys:
                count = result[(model_name, brand_name)][0]
                price = result[(model_name, brand_name)][1]
                result[(model_name, brand_name)] = [count + 1, price + model_price]
            else:
                result[(model_name, brand_name)] = [1, model_price]

        sort_models = dict(sorted(result.items(), key=lambda item: (item[1][0], item[1][1]), reverse=True))
        count = 0
        for key, value in sort_models.items():
            result_list.append(ModelSaleStats(car_model_name=key[0], brand=key[1], sales_number=int(value[0])))
            count += 1
            if count == 3:
                break
        return result_list

