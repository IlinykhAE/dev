class Customer:
    __discount = 10

    def __init__(self, name):
        self.name = name
        self.__discount = self.__discount

    def get_price(self, price) -> float:
        return round(price * (100 - self.__discount) / 100, 2)

    def set_discount(self, discount):
        self.__discount = 80 if discount > 80 else discount


customer = Customer("Иван Иванович")
customer.get_price(100)
customer.set_discount(10)
customer.get_price(100)
print(customer.get_price(100))
