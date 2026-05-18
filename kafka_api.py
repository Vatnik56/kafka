from kafka.admin import KafkaAdminClient, NewTopic
from kafka import KafkaProducer, KafkaConsumer
import pandas as pd
import json
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class KafkaAPI:
    """
    API для взаимодействия с Kafka
    """

    def __init__(self, bootstrap_servers='localhost:9092'):
        """
        Инициализация подключения к Kafka

        Args:
            bootstrap_servers (str): Адрес Kafka брокера
        """
        self.bootstrap_servers = bootstrap_servers
        logger.info(f"Подключение к Kafka: {bootstrap_servers}")

    def create_topic(self, topic_name, num_partitions=1, replication_factor=1):
        """
        Создание топика в Kafka
        """
        admin_client = KafkaAdminClient(
            bootstrap_servers=self.bootstrap_servers,
            client_id='kafka_api'
        )
        try:
            topic = NewTopic(
                name=topic_name,
                num_partitions=num_partitions,
                replication_factor=replication_factor
            )
            admin_client.create_topics([topic])
            logger.info(f"✅ Топик '{topic_name}' успешно создан")
        except Exception as e:
            logger.error(f"Ошибка при создании топика '{topic_name}': {e}")
        finally:
            admin_client.close()

    def delete_topic(self, topic_name):
        """
        Удаление топика из Kafka
        """
        admin_client = KafkaAdminClient(
            bootstrap_servers=self.bootstrap_servers,
            client_id='kafka_api'
        )
        try:
            admin_client.delete_topics([topic_name])
            logger.info(f"❌ Топик '{topic_name}' успешно удалён")
        except Exception as e:
            logger.error(f"Ошибка при удалении топика '{topic_name}': {e}")
        finally:
            admin_client.close()

    def produce_data(self, topic_name, dataframe):
        """
        Запись данных из pandas DataFrame в топик Kafka
        """
        producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
        )

        try:
            for _, row in dataframe.iterrows():
                producer.send(topic_name, value=row.to_dict())
            producer.flush()
            logger.info(f"📤 {len(dataframe)} строк отправлено в топик '{topic_name}'")
        except Exception as e:
            logger.error(f"Ошибка при отправке данных в топик '{topic_name}': {e}")
        finally:
            producer.close()

    def consume_data(self, topic_name, timeout_ms=5000):
        """
        Чтение данных из топика Kafka и возврат pandas DataFrame
        """
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=self.bootstrap_servers,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id=f'{topic_name}_group',
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            consumer_timeout_ms=timeout_ms
        )

        records = []
        try:
            for message in consumer:
                records.append(message.value)
            logger.info(f"📥 Прочитано {len(records)} сообщений из топика '{topic_name}'")
        except Exception as e:
            logger.error(f"Ошибка при чтении данных из топика '{topic_name}': {e}")
        finally:
            consumer.close()

        return pd.DataFrame(records)