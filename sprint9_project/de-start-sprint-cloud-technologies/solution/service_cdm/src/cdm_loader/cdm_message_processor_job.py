from datetime import datetime
from logging import Logger
from uuid import UUID
from typing import List, Dict
from cdm_loader.repository import CdmRepository
from lib.kafka_connect import KafkaConsumer, KafkaProducer
from collections import Counter


class CdmMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 producer: KafkaProducer,
                 cdm_repository: CdmRepository,
                 batch_size: int,
                 logger: Logger,
                 ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._cdm_repository = cdm_repository
        self._logger = logger
        self._batch_size = 30

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if not msg:
                break

            self._logger.info(f"{datetime.utcnow()}: Message received")
    
            self._logger.info(f"Full message structure: {msg}")
            self._logger.info(f"Message type: {type(msg)}")
            self._logger.info(f"Message keys: {list(msg.keys()) if isinstance(msg, dict) else 'Not a dict'}")
            
            if 'payload' in msg:
                payload = msg['payload']
                self._logger.info(f"Found 'payload' key. Payload type: {type(payload)}")
                self._logger.info(f"Payload keys: {list(payload.keys()) if isinstance(payload, dict) else 'Not a dict'}")
            else:
                payload = msg
                self._logger.info(f"No 'payload' key. Using entire message. Keys: {list(payload.keys()) if isinstance(payload, dict) else 'Not a dict'}")

            # Проверяем наличие 'hubs'
            if 'hubs' not in payload:
                self._logger.error(f"CRITICAL: 'hubs' not found in payload! Available keys: {list(payload.keys()) if isinstance(payload, dict) else 'Not a dict'}")
                continue
                
            hubs = payload["hubs"]
            user_id = hubs["h_user"]["h_user_pk"]
            products = payload["satellites"]["s_product_names"]
            categories = payload["hubs"]["h_category"]
            load_dt = datetime.utcnow()
# подсчет количества продуктов для пользователя, 1 раз за 1 заказ
            product_counts = Counter(item["h_product_pk"] for item in products)
            name_to_product = {item["h_product_pk"]: item["name"] for item in products}
            result_product = [
                {
                    "user_id": str(user_id),
                    "product_id": str(pk),
                    "product_name": name_to_product[pk],
                    "order_cnt": count,
                    "load_dt": str(load_dt)
                }
                for pk, count in product_counts.items()
            ]

            for item in result_product:
                product_id = UUID(item["product_id"])
                product_name = item["product_name"]
                product_cnt = item["order_cnt"]
                self._cdm_repository.user_product_counters_insert(user_id,
                                                                  product_id,
                                                                  product_name,
                                                                  product_cnt
                                                                  )
                self._producer.produce(item)
# подсчет количества категорий для пользователя, 1 раз за 1 заказ
            category_counts = Counter(item["h_category_pk"] for item in categories)
            name_to_category = {item["h_category_pk"]: item["name"] for item in categories}
            result_category = [
                {
                    "user_id": str(user_id),
                    "category_id": str(pk),
                    "category_name": name_to_category[pk],
                    "order_cnt": count,
                    "load_dt": str(load_dt)
                }
                for pk, count in category_counts.items()
            ]

            self._logger.info(f"=== RESULT CATEGORY ===")
            if result_category:
                self._logger.info(f"First result_category: {result_category[0]}")
                for key, value in result_category[0].items():
                    self._logger.info(f"  {key}: type={type(value)}, value={value}")

            for item in result_category:
                category_id = UUID(item["category_id"])
                category_name = item["category_name"]
                category_cnt = item["order_cnt"]
                self._cdm_repository.user_category_counters_insert(user_id,
                                                                   category_id,
                                                                   category_name,
                                                                   category_cnt
                                                                   )
                self._producer.produce(item)

        self._logger.info(f"{datetime.utcnow()}: FINISH")
