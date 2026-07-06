from datetime import datetime
from logging import Logger
from dds_loader.repository import DdsRepository
import json
from typing import List, Dict
import hashlib
from lib.kafka_connect import KafkaConsumer, KafkaProducer
import uuid


class DdsMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 producer: KafkaProducer,
                 dds_repository: DdsRepository,
                 batch_size: int,
                 logger: Logger
                 ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._dds_repository = dds_repository
        self._logger = logger
        self._batch_size = 30

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if not msg:
                break

            self._logger.info(f"{datetime.utcnow()}: Message received")

            object_id = msg["object_id"]
            object_type = msg["object_type"]
            order = msg["payload"]
            user_id = order["user"]["id"]
            restaurant_id = order["restaurant"]["id"]
            order_id = order["id"]
            load_src = "orders-system-kafka"
            load_dt = datetime.utcnow()
            order_dt = order["date"]
            h_order_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(order_id))
            h_restaurant_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(restaurant_id))
            h_user_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(user_id))
            hk_order_user_pk = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_order_pk}_{h_user_pk}")
            username = order["user"]["name"]
            userlogin = order["user"]["login"]
            hk_user_names_hashdiff = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_user_pk}_{username}_{userlogin}_{load_dt}_{load_src}")
            restaurant_name = order["restaurant"]["name"]
            hk_restaurant_names_hashdiff = uuid.uuid5(uuid.NAMESPACE_DNS,f"{h_restaurant_pk}_{restaurant_name}_{load_dt}_{load_src}")
            cost = order["cost"]
            payment = order["payment"]
            status = order["status"]

            self._logger.info(f"Processing order {order_id} with {len(order['products'])} products")

            dds_msg = {
                "object_id": object_id,
                "object_type": object_type,
                "payload": {
                    "hubs": {
                        "h_user": self._format_h_user(h_user_pk, user_id, load_dt, load_src),
                        "h_restaurant": self._format_h_restaurant(h_restaurant_pk, restaurant_id, load_dt, load_src),
                        "h_product": self._format_h_product(order["products"], load_dt, load_src),
                        "h_category": self._format_h_category(order["products"], load_dt, load_src),
                        "h_order": self._format_h_order(h_order_pk, order_id, order_dt, load_dt, load_src)
                    },
                    "links": {
                        "l_order_product": self._format_l_order_product(order["products"], h_order_pk, load_dt, load_src),
                        "l_product_category": self._format_l_product_category(order["products"], load_dt, load_src),
                        "l_order_user": self._format_l_order_user(hk_order_user_pk, h_order_pk, h_user_pk, load_dt, load_src),
                        "l_product_restaurant": self._format_l_product_restaurant(order["products"], h_restaurant_pk, load_dt, load_src),
                    },
                    "satellites": {
                        "s_user_names": self._format_s_user_names(h_user_pk, username, userlogin, load_dt, load_src, hk_user_names_hashdiff),
                        "s_restaurant_names": self._format_s_restaurant_names(h_restaurant_pk, restaurant_name, load_dt, load_src, hk_restaurant_names_hashdiff),
                        "s_product_names": self._format_s_product_names(order["products"], load_dt, load_src),
                        "s_order_cost": self._format_s_order_cost(h_order_pk, cost, payment, load_dt, load_src),
                        "s_order_status": self._format_s_order_status(h_order_pk, status, load_dt, load_src)
                    }
                }
            }
            self._producer.produce(dds_msg)
            self._logger.info(f"{datetime.utcnow()}. Message Sent")

        # Пишем в лог, что джоб успешно завершен.
        self._logger.info(f"{datetime.utcnow()}: FINISH")

    #функции форматов хабов, линков и саттелитов с вызовами функций для вставки данных в бд

    def _format_h_user(self, h_user_pk, user_id, load_dt, load_src) -> Dict[str, str]:
        self._logger.info(f"=== CALLING h_user_insert for user {user_id} with pk {h_user_pk}")
        try:
            self._dds_repository.h_user_insert(h_user_pk,
                                               user_id,
                                               load_dt,
                                               load_src)
            self._logger.info(f"=== SUCCESS h_user_insert for user {user_id}")
        except Exception as e:
            self._logger.error(f"=== ERROR h_user_insert for user {user_id}: {e}")
            raise

        return {
            "h_user_pk": str(h_user_pk),
            "user_id": user_id,
            "load_src": load_src,
            "load_dt": str(load_dt)
        }

    def _format_h_restaurant(self, h_restaurant_pk, restaurant_id, load_dt, load_src) -> Dict[str, str]:
        self._dds_repository.h_restaurant_insert(h_restaurant_pk,
                                                 restaurant_id,
                                                 load_dt,
                                                 load_src
                                                 )
        
        result = {
            "h_restaurant_pk": str(h_restaurant_pk),
            "restaurant_id": restaurant_id,
            "load_src": load_src,
            "load_dt": str(load_dt)
        }
        self._logger.info(f"Formatted h_restaurant: {result}")
        return result


    def _format_h_product(self, products, load_dt, load_src) -> List[Dict[str, str]]:
        products_list = []
        for product in products:
            product_id = product["id"]
            h_product_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(product_id))
            self._dds_repository.h_product_insert(h_product_pk,
                                                  product_id,
                                                  load_dt,
                                                  load_src
                                                  )

            product_items = {
                "h_product_pk": str(h_product_pk),
                "product_id": product_id,
                "load_dt": str(load_dt),
                "load_src": load_src
            }
            products_list.append(product_items)    
        return products_list

    def _format_h_category(self, products, load_dt, load_src) -> List[Dict[str, str]]:
        category_list = []
        for product in products:
            category_name = product["category"]
            h_category_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(category_name))
            self._dds_repository.h_category_insert(h_category_pk,
                                                   category_name,
                                                   load_dt,
                                                   load_src
                                                   )

            category_items = {
                "h_category_pk": str(h_category_pk),
                "category_name": category_name,
                "load_dt": str(load_dt),
                "load_src": load_src
            }
            category_list.append(category_items)    
        return category_list

    def _format_h_order(self, h_order_pk, order_id, order_dt, load_dt, load_src) -> Dict[str, str]:
        self._dds_repository.h_order_insert(h_order_pk,
                                            order_id,
                                            order_dt,
                                            load_dt,
                                            load_src
                                            )

        return {
            "h_order_pk": str(h_order_pk),
            "order_id": order_id,
            "order_dt": order_dt,
            "load_src": load_src,
            "load_dt": str(load_dt)
        }

    def _format_l_order_product(self, products, h_order_pk, load_dt, load_src) -> List[Dict[str, str]]:
        order_product_list = []
        for product in products:
            product_id = product["id"]
            h_product_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(product_id))
            hk_order_product_pk = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_order_pk}_{h_product_pk}")
            self._dds_repository.l_order_product_insert(hk_order_product_pk,
                                                        h_order_pk,
                                                        h_product_pk,
                                                        load_dt,
                                                        load_src
                                                        )

            order_product_item = {
                "hk_order_product_pk": str(hk_order_product_pk),
                "h_order_pk": str(h_order_pk),
                "h_product_pk": str(h_product_pk),
                "load_src": load_src,
                "load_dt": str(load_dt)
            }
            order_product_list.append(order_product_item)
        return order_product_list

    def _format_l_product_category(self, products, load_dt, load_src) -> List[Dict[str, str]]:
        product_category_list = []
        for product in products:
            product_id = product["id"]
            category_name = product["category"]
            h_category_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(category_name))
            h_product_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(product_id))
            hk_product_category_pk = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_product_pk}_{category_name}")
            self._dds_repository.l_product_category_insert(hk_product_category_pk,
                                                           h_product_pk,
                                                           h_category_pk,
                                                           load_dt,
                                                           load_src
                                                           )

            product_category_item = {
                "hk_product_category_pk": str(hk_product_category_pk),
                "h_product_pk": str(h_product_pk),
                "h_category_pk": str(h_category_pk),
                "load_src": load_src,
                "load_dt": str(load_dt)
            }
            product_category_list.append(product_category_item)
        return product_category_list

    def _format_l_order_user(self, hk_order_user_pk, h_order_pk, h_user_pk, load_dt, load_src) -> Dict[str, str]:
        self._dds_repository.l_order_user_insert(hk_order_user_pk,
                                                 h_order_pk,
                                                 h_user_pk,
                                                 load_dt,
                                                 load_src
        )

        return {
            "hk_order_user_pk": str(hk_order_user_pk),
            "h_order_pk": str(h_order_pk),
            "h_user_pk": str(h_user_pk),
            "load_src": load_src,
            "load_dt": str(load_dt)
        }

    def _format_l_product_restaurant(self, products, h_restaurant_pk, load_dt, load_src) -> List[Dict[str, str]]:
        product_restaurant_list = []
        for product in products:
            product_id = product["id"]
            h_product_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(product_id))
            hk_product_restaurant_pk = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_product_pk}_{h_restaurant_pk}")
            self._dds_repository.l_product_restaurant_insert(hk_product_restaurant_pk,
                                                             h_product_pk,
                                                             h_restaurant_pk,
                                                             load_dt,
                                                             load_src
                                                             )

            product_restaurant_item = {
                "hk_product_restaurant_pk": str(hk_product_restaurant_pk),
                "h_product_pk": str(h_product_pk),
                "h_restaurant_pk": str(h_restaurant_pk),
                "load_src": load_src,
                "load_dt": str(load_dt)
            }
            product_restaurant_list.append(product_restaurant_item)
        return product_restaurant_list

    def _format_s_user_names(self, h_user_pk, username, userlogin, load_dt, load_src, hk_user_names_hashdiff) -> Dict[str, str]:
        self._dds_repository.s_user_names_insert(h_user_pk,
                                                 username,
                                                 userlogin,
                                                 load_dt,
                                                 load_src,
                                                 hk_user_names_hashdiff
                                                 )

        return {
            "h_user_pk": str(h_user_pk),
            "username": username,
            "userlogin": userlogin,
            "load_src": load_src,
            "load_dt": str(load_dt),
            "hk_user_names_hashdiff": str(hk_user_names_hashdiff)
        }

    def _format_s_restaurant_names(self, h_restaurant_pk, restaurant_name, load_dt, load_src, hk_restaurant_names_hashdiff) -> Dict[str, str]:
        self._dds_repository.s_restaurant_names_insert(h_restaurant_pk,
                                                       restaurant_name,
                                                       load_dt,
                                                       load_src,
                                                       hk_restaurant_names_hashdiff
                                                       )

        return {
            "h_restaurant_pk": str(h_restaurant_pk),
            "name": restaurant_name,
            "load_src": load_src,
            "load_dt": str(load_dt),
            "hk_restaurant_names_hashdiff": str(hk_restaurant_names_hashdiff)
        }

    def _format_s_product_names(self, products, load_dt, load_src) -> List[Dict[str, str]]:
        products_list = []
        for product in products:
            product_id = product["id"]
            h_product_pk = uuid.uuid5(uuid.NAMESPACE_DNS, str(product_id))
            name = product["name"]
            hk_product_names_hashdiff = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_product_pk}_{name}_{load_dt}_{load_src}")
            self._dds_repository.s_product_names_insert(h_product_pk,
                                                        name,
                                                        load_dt,
                                                        load_src,
                                                        hk_product_names_hashdiff
                                                        )
            product_name_items = {
                "h_product_pk": str(h_product_pk),
                "name": name,
                "load_dt": str(load_dt),
                "load_src": load_src,
                "hk_product_names_hashdiff": str(hk_product_names_hashdiff)
            }
            products_list.append(product_name_items)    
        return products_list

    def _format_s_order_cost(self, h_order_pk, cost, payment, load_dt, load_src) -> Dict[str, str]:
        hk_order_cost_hashdiff = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_order_pk}_{cost}_{payment}_{load_dt}_{load_src}")
        self._dds_repository.s_order_cost_insert(h_order_pk,
                                                 cost,
                                                 payment,
                                                 load_dt,
                                                 load_src,
                                                 hk_order_cost_hashdiff
                                                 )

        return {
            "h_order_pk": str(h_order_pk),
            "cost": cost,
            "payment": payment,
            "load_dt": str(load_dt),
            "load_src": load_src,
            "hk_order_cost_hashdiff": str(hk_order_cost_hashdiff)
        }

    def _format_s_order_status(self, h_order_pk, status, load_dt, load_src) -> Dict[str, str]:
        hk_order_status_hashdiff = uuid.uuid5(uuid.NAMESPACE_DNS, f"{h_order_pk}_{status}_{load_dt}_{load_src}")
        self._dds_repository.s_order_status_insert(h_order_pk,
                                                   status,
                                                   load_dt,
                                                   load_src,
                                                   hk_order_status_hashdiff
                                                   )

        return {
            "h_order_pk": str(h_order_pk),
            "status": status,
            "load_dt": str(load_dt),
            "load_src": load_src,
            "hk_order_status_hashdiff": str(hk_order_status_hashdiff)
        }
