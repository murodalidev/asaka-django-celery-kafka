"""
asaka_celery_kafka.producer
~~~~~~~~~~~~~~~~~~~~~~~~~~~

KafkaProducer — a simple, reusable Kafka event publisher
for Django microservices.

Wraps confluent-kafka Producer with:
- JSON serialization out of the box
- Delivery confirmation and error logging
- Django settings integration
- Singleton pattern per broker config
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Producer as ConfluentProducer, KafkaException
from django.conf import settings

from asaka_celery_kafka.exceptions import AsakaKafkaProducerError

logger = logging.getLogger(__name__)


class KafkaProducer:
    """
    Kafka event producer for Django microservices.

    Publishes JSON messages to Kafka topics. Each message is
    automatically enriched with metadata (event_id, timestamp, source).

    Usage::

        # Simple usage with Django settings
        producer = KafkaProducer()
        producer.publish("task.created", {"task_id": 1, "user_id": 42})

        # With custom brokers
        producer = KafkaProducer(
            brokers=["kafka-0:9092", "kafka-1:9092"],
            source="task-service",
        )

        # Context manager — flushes on exit
        with KafkaProducer() as producer:
            producer.publish("user.deleted", {"user_id": 99})
    """

    def __init__(
        self,
        brokers: list[str] | None = None,
        source: str | None = None,
        extra_config: dict[str, Any] | None = None,
    ) -> None:
        """
        Args:
            brokers: Kafka broker list. If None, reads from
                     settings.KAFKA_BROKERS or CELERY_BROKER_TRANSPORT_OPTIONS
            source: Service name added to every event as metadata.
                    If None, reads from settings.KAFKA_PRODUCER_SOURCE
                    or settings.SERVICE_NAME
            extra_config: Additional confluent-kafka Producer config
        """
        self._brokers = brokers or self._get_brokers_from_settings()
        self._source = source or getattr(settings, "KAFKA_PRODUCER_SOURCE", None) or \
                       getattr(settings, "SERVICE_NAME", "unknown-service")
        self._extra_config = extra_config or {}
        self._producer: ConfluentProducer | None = None

    def _get_brokers_from_settings(self) -> list[str]:
        """Resolve broker list from Django settings."""
        # Try KAFKA_BROKERS first
        if hasattr(settings, "KAFKA_BROKERS"):
            brokers = settings.KAFKA_BROKERS
            if isinstance(brokers, (list, tuple)):
                return list(brokers)
            if isinstance(brokers, str):
                return [b.strip() for b in brokers.split(",")]

        # Fallback to Celery transport options
        transport_opts = getattr(settings, "CELERY_BROKER_TRANSPORT_OPTIONS", {})
        if "bootstrap_servers" in transport_opts:
            servers = transport_opts["bootstrap_servers"]
            if isinstance(servers, (list, tuple)):
                return list(servers)
            return [s.strip() for s in servers.split(",")]

        raise AsakaKafkaProducerError(
            "Kafka brokers not configured. Set KAFKA_BROKERS in settings "
            "or CELERY_BROKER_TRANSPORT_OPTIONS['bootstrap_servers']."
        )

    def _get_producer(self) -> ConfluentProducer:
        """Lazy-init the confluent Producer (reuse across calls)."""
        if self._producer is None:
            config: dict[str, Any] = {
                "bootstrap.servers": ",".join(self._brokers),
                "acks": "all",
                "retries": 3,
                "linger.ms": 5,
                "compression.type": "gzip",
                "enable.idempotence": True,
                **self._extra_config,
            }
            self._producer = ConfluentProducer(config)
            logger.debug("KafkaProducer initialized with brokers: %s", self._brokers)
        return self._producer

    def publish(
        self,
        topic: str,
        payload: dict[str, Any],
        key: str | int | None = None,
        headers: dict[str, str] | None = None,
        enrich: bool = True,
    ) -> None:
        """
        Publish an event to a Kafka topic.

        Args:
            topic: Kafka topic name. e.g. "task.created", "user.deleted"
            payload: Event data as dict. Will be JSON-serialized.
            key: Kafka message key for partition routing.
                 Use entity ID (user_id, task_id) for ordering guarantees.
            headers: Optional Kafka message headers.
            enrich: If True, adds event_id, timestamp, source to payload.

        Example::

            producer.publish(
                topic="task.assigned",
                payload={"task_id": 123, "assigned_to": 456},
                key=123,   # ensures all task-123 events go to same partition
            )
        """
        if enrich:
            payload = self._enrich(payload)

        message = json.dumps(payload, default=str).encode("utf-8")
        raw_key = str(key).encode("utf-8") if key is not None else None

        kafka_headers: list[tuple[str, bytes]] | None = None
        if headers:
            kafka_headers = [(k, v.encode()) for k, v in headers.items()]

        try:
            producer = self._get_producer()
            producer.produce(
                topic=topic,
                value=message,
                key=raw_key,
                headers=kafka_headers,
                on_delivery=self._on_delivery,
            )
            # Non-blocking poll to trigger delivery callbacks
            producer.poll(0)
            logger.debug("Published to topic '%s': %s", topic, payload)
        except KafkaException as exc:
            logger.error("Failed to publish to topic '%s': %s", topic, exc)
            raise AsakaKafkaProducerError(
                f"Failed to publish to topic '{topic}': {exc}"
            ) from exc

    def publish_many(
        self,
        topic: str,
        payloads: list[dict[str, Any]],
        key_field: str | None = None,
    ) -> None:
        """
        Publish multiple events to a topic in a batch.

        Args:
            topic: Kafka topic name
            payloads: List of event dicts
            key_field: Field name in payload to use as Kafka key.
                       e.g. "user_id" means key = payload["user_id"]
        """
        for payload in payloads:
            key = payload.get(key_field) if key_field else None
            self.publish(topic, payload, key=key)
        self.flush()

    def flush(self, timeout: float = 10.0) -> None:
        """
        Wait for all pending messages to be delivered.

        Call after a batch of publishes or at end of request/task.
        """
        if self._producer is not None:
            remaining = self._producer.flush(timeout=timeout)
            if remaining > 0:
                logger.warning(
                    "%d messages were not delivered within %.1fs timeout",
                    remaining,
                    timeout,
                )

    def _enrich(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Add standard metadata fields to every event."""
        return {
            **payload,
            "_event_id": str(uuid.uuid4()),
            "_timestamp": datetime.now(timezone.utc).isoformat(),
            "_source": self._source,
        }

    @staticmethod
    def _on_delivery(err: Any, msg: Any) -> None:
        """Delivery callback — called by librdkafka for each message."""
        if err is not None:
            logger.error(
                "Message delivery failed | topic=%s partition=%s error=%s",
                msg.topic(),
                msg.partition(),
                err,
            )
        else:
            logger.debug(
                "Message delivered | topic=%s partition=%s offset=%s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )

    def __enter__(self) -> "KafkaProducer":
        return self

    def __exit__(self, *args: Any) -> None:
        self.flush()

    def __del__(self) -> None:
        if self._producer is not None:
            try:
                self._producer.flush(timeout=5)
            except Exception:
                pass
