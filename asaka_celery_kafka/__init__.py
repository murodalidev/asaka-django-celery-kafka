"""
asaka-django-celery-kafka
~~~~~~~~~~~~~~~~~~~~~~~~~

Django + Celery + Kafka integration library.

Provides:
- Celery broker configuration for Kafka Cluster
- KafkaProducer — easy event publishing to Kafka topics
- KafkaConsumer — Django management command base for consuming events
- @kafka_task — Celery task decorator that publishes result events to Kafka

Usage::

    # settings.py
    from asaka_celery_kafka import make_celery_kafka_config

    CELERY_BROKER_URL = make_celery_kafka_config(
        brokers=["kafka-broker-0:9092", "kafka-broker-1:9092", "kafka-broker-2:9092"]
    )["CELERY_BROKER_URL"]

    # producer
    from asaka_celery_kafka import KafkaProducer

    producer = KafkaProducer()
    producer.publish("task.created", {"task_id": 1, "user_id": 42})

    # task decorator
    from asaka_celery_kafka import kafka_task

    @kafka_task(publish_to="task.processed")
    def process_task(task_id: int) -> dict:
        return {"task_id": task_id, "status": "done"}
"""

from asaka_celery_kafka.config import make_celery_kafka_config
from asaka_celery_kafka.producer import KafkaProducer
from asaka_celery_kafka.consumer import BaseKafkaConsumer
from asaka_celery_kafka.decorators import kafka_task

__all__ = [
    "make_celery_kafka_config",
    "KafkaProducer",
    "BaseKafkaConsumer",
    "kafka_task",
]

__version__ = "0.1.0"
