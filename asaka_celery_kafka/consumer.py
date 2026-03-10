"""
asaka_celery_kafka.consumer
~~~~~~~~~~~~~~~~~~~~~~~~~~~

BaseKafkaConsumer — base class for Django management commands
that consume Kafka events.

Each microservice creates its own consumer command by inheriting
from BaseKafkaConsumer and implementing handle_message().

Usage::

    # notifications/management/commands/consume_events.py
    from asaka_celery_kafka import BaseKafkaConsumer

    class Command(BaseKafkaConsumer):
        topics = [
            "task.created",
            "task.assigned",
            "account.user.created",
        ]
        group_id = "notification-service"

        def handle_message(self, topic: str, payload: dict) -> None:
            if topic == "task.created":
                send_task_notification.delay(payload["task_id"])
            elif topic == "task.assigned":
                send_assignment_email.delay(payload)
            elif topic == "account.user.created":
                send_welcome_email.delay(payload["email"])

    # Run:
    # python manage.py consume_events
"""

from __future__ import annotations

import json
import logging
import signal
import time
from typing import Any

from confluent_kafka import Consumer as ConfluentConsumer, KafkaError, KafkaException
from django.core.management.base import BaseCommand
from django.conf import settings

from asaka_celery_kafka.exceptions import AsakaKafkaConsumerError

logger = logging.getLogger(__name__)


class BaseKafkaConsumer(BaseCommand):
    """
    Base Django management command for consuming Kafka events.

    Subclass this and set:
        topics   — list of Kafka topics to subscribe to
        group_id — consumer group ID (unique per service)

    Then implement:
        handle_message(topic, payload) — process each event

    Handles:
        - Graceful shutdown on SIGTERM/SIGINT (Kubernetes pod termination)
        - Automatic offset commit after successful processing
        - Error logging without crashing the consumer loop
        - Deserialization of JSON payloads
    """

    help = "Consume events from Kafka topics"

    # Override in subclass
    topics: list[str] = []
    group_id: str = ""

    # Tunable in subclass
    poll_timeout: float = 1.0       # seconds to wait for message
    commit_every: int = 1           # commit after N messages (1 = per-message)
    max_retries: int = 3            # retries on transient errors

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._running = True
        self._consumer: ConfluentConsumer | None = None
        self._message_count = 0

        # Register graceful shutdown handlers
        signal.signal(signal.SIGTERM, self._handle_shutdown)
        signal.signal(signal.SIGINT, self._handle_shutdown)

    def add_arguments(self, parser: Any) -> None:
        parser.add_argument(
            "--topics",
            nargs="+",
            default=None,
            help="Override topics to consume (space-separated)",
        )
        parser.add_argument(
            "--group-id",
            default=None,
            help="Override consumer group ID",
        )
        parser.add_argument(
            "--from-beginning",
            action="store_true",
            default=False,
            help="Start consuming from the beginning of each topic",
        )

    def handle(self, *args: Any, **options: Any) -> None:
        topics = options.get("topics") or self.topics
        group_id = options.get("group_id") or self.group_id

        if not topics:
            raise AsakaKafkaConsumerError(
                "No topics configured. Set 'topics' class attribute or pass --topics."
            )
        if not group_id:
            raise AsakaKafkaConsumerError(
                "No group_id configured. Set 'group_id' class attribute or pass --group-id."
            )

        auto_offset_reset = "earliest" if options.get("from_beginning") else "latest"

        self.stdout.write(
            self.style.SUCCESS(
                f"Starting Kafka consumer | group={group_id} | topics={topics}"
            )
        )

        self._consumer = self._create_consumer(
            group_id=group_id,
            auto_offset_reset=auto_offset_reset,
        )

        try:
            self._consumer.subscribe(topics)
            self._consume_loop()
        finally:
            self._shutdown()

    def _create_consumer(
        self,
        group_id: str,
        auto_offset_reset: str,
    ) -> ConfluentConsumer:
        """Create and return a configured ConfluentConsumer."""
        brokers = self._get_brokers_from_settings()

        config: dict[str, Any] = {
            "bootstrap.servers": ",".join(brokers),
            "group.id": group_id,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": False,        # We commit manually after processing
            "max.poll.interval.ms": 300_000,    # 5 min — prevent rebalance on slow tasks
            "session.timeout.ms": 30_000,
        }

        # Merge security config from settings if present
        kafka_config = getattr(settings, "KAFKA_CONSUMER_CONFIG", {})
        config.update(kafka_config)

        return ConfluentConsumer(config)

    def _consume_loop(self) -> None:
        """Main polling loop — runs until shutdown signal."""
        while self._running:
            try:
                msg = self._consumer.poll(timeout=self.poll_timeout)

                if msg is None:
                    continue

                if msg.error():
                    self._handle_kafka_error(msg.error())
                    continue

                self._process_message(msg)

            except KafkaException as exc:
                logger.error("KafkaException in consume loop: %s", exc)
                time.sleep(1)  # Brief backoff before retry
            except Exception as exc:
                logger.exception("Unexpected error in consume loop: %s", exc)
                time.sleep(1)

    def _process_message(self, msg: Any) -> None:
        """Deserialize and dispatch a single Kafka message."""
        topic = msg.topic()
        raw_value = msg.value()

        try:
            payload = json.loads(raw_value.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error(
                "Failed to deserialize message from topic '%s': %s | raw=%r",
                topic,
                exc,
                raw_value,
            )
            # Commit even on bad messages to avoid poison-pill loop
            self._commit(msg)
            return

        logger.debug("Received message | topic=%s | payload=%s", topic, payload)

        try:
            self.handle_message(topic=topic, payload=payload)
            self._message_count += 1

            if self._message_count % self.commit_every == 0:
                self._commit(msg)

        except Exception as exc:
            logger.exception(
                "Error handling message from topic '%s': %s | payload=%s",
                topic,
                exc,
                payload,
            )
            # Commit to skip the bad message — prevents infinite retry loop
            # Override this method if you want dead-letter queue behavior
            self._commit(msg)

    def _commit(self, msg: Any) -> None:
        """Commit offset for processed message."""
        try:
            self._consumer.commit(message=msg, asynchronous=False)
        except KafkaException as exc:
            logger.warning("Failed to commit offset: %s", exc)

    def _handle_kafka_error(self, error: KafkaError) -> None:
        """Handle Kafka protocol errors."""
        if error.code() == KafkaError._PARTITION_EOF:
            # End of partition — normal, not an error
            logger.debug("Reached end of partition")
        else:
            logger.error("Kafka error: %s", error)

    def _handle_shutdown(self, signum: int, frame: Any) -> None:
        """Signal handler for graceful shutdown."""
        self.stdout.write(self.style.WARNING("\nShutdown signal received. Stopping..."))
        self._running = False

    def _shutdown(self) -> None:
        """Clean up consumer on exit."""
        if self._consumer is not None:
            logger.info(
                "Closing Kafka consumer. Total messages processed: %d",
                self._message_count,
            )
            self._consumer.close()
            self._consumer = None

    def _get_brokers_from_settings(self) -> list[str]:
        """Resolve broker list from Django settings."""
        if hasattr(settings, "KAFKA_BROKERS"):
            brokers = settings.KAFKA_BROKERS
            if isinstance(brokers, (list, tuple)):
                return list(brokers)
            if isinstance(brokers, str):
                return [b.strip() for b in brokers.split(",")]

        transport_opts = getattr(settings, "CELERY_BROKER_TRANSPORT_OPTIONS", {})
        if "bootstrap_servers" in transport_opts:
            servers = transport_opts["bootstrap_servers"]
            if isinstance(servers, (list, tuple)):
                return list(servers)
            return [s.strip() for s in servers.split(",")]

        raise AsakaKafkaConsumerError(
            "Kafka brokers not configured. Set KAFKA_BROKERS in settings."
        )

    def handle_message(self, topic: str, payload: dict[str, Any]) -> None:
        """
        Process a single Kafka message.

        Override this method in your subclass.

        Args:
            topic: The Kafka topic this message came from
            payload: Deserialized JSON payload as dict

        Example::

            def handle_message(self, topic: str, payload: dict) -> None:
                if topic == "task.created":
                    notify_user.delay(payload["user_id"], payload["task_id"])
                elif topic == "account.user.deleted":
                    cleanup_user_data.delay(payload["user_id"])
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} must implement handle_message()"
        )
