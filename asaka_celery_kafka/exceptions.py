"""
asaka_celery_kafka.exceptions
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Custom exceptions for asaka-django-celery-kafka.
"""


class AsakaKafkaError(Exception):
    """Base exception for asaka-django-celery-kafka."""


class AsakaKafkaProducerError(AsakaKafkaError):
    """Raised when Kafka message production fails."""


class AsakaKafkaConsumerError(AsakaKafkaError):
    """Raised when Kafka consumer configuration or polling fails."""


class AsakaKafkaConfigError(AsakaKafkaError):
    """Raised when Kafka/Celery configuration is invalid."""
