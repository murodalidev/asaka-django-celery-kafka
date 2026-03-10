"""
asaka_celery_kafka.config
~~~~~~~~~~~~~~~~~~~~~~~~~

Helper functions to generate Celery + Kafka configuration.
Reduces boilerplate in settings.py across microservices.
"""

from __future__ import annotations

from typing import Any


def make_celery_kafka_config(
    brokers: list[str],
    security_protocol: str = "PLAINTEXT",
    sasl_mechanism: str | None = None,
    sasl_username: str | None = None,
    sasl_password: str | None = None,
    ssl_cafile: str | None = None,
    result_backend: str | None = None,
    task_serializer: str = "json",
    result_serializer: str = "json",
    accept_content: list[str] | None = None,
    task_default_queue: str = "default",
    task_acks_late: bool = True,
    worker_prefetch_multiplier: int = 1,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """
    Generate complete Celery configuration for Kafka broker.

    Args:
        brokers: List of Kafka broker addresses.
                 e.g. ["kafka-0.kafka:9092", "kafka-1.kafka:9092"]
        security_protocol: PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
        sasl_mechanism: PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512 (if SASL used)
        sasl_username: SASL username
        sasl_password: SASL password
        ssl_cafile: Path to CA certificate file (for SSL)
        result_backend: Celery result backend URL.
                        e.g. "redis://redis-cluster:6379/0"
                        If None, results are not stored.
        task_serializer: Task serialization format, default "json"
        result_serializer: Result serialization format, default "json"
        accept_content: Accepted content types, default ["json"]
        task_default_queue: Default Kafka topic/queue name
        task_acks_late: Acknowledge task after execution (safer)
        worker_prefetch_multiplier: How many tasks worker prefetches
        extra: Additional Celery config keys to merge

    Returns:
        Dict with all Celery config keys ready to unpack into settings.py

    Example::

        # settings.py
        from asaka_celery_kafka import make_celery_kafka_config

        celery_config = make_celery_kafka_config(
            brokers=[
                "kafka-broker-0.kafka.svc.cluster.local:9092",
                "kafka-broker-1.kafka.svc.cluster.local:9092",
                "kafka-broker-2.kafka.svc.cluster.local:9092",
            ],
            result_backend="redis://redis-cluster:6379/0",
            task_default_queue="account-service",
        )

        # Unpack all keys into settings
        CELERY_BROKER_URL = celery_config["CELERY_BROKER_URL"]
        CELERY_RESULT_BACKEND = celery_config["CELERY_RESULT_BACKEND"]
        CELERY_TASK_SERIALIZER = celery_config["CELERY_TASK_SERIALIZER"]
        # ... or use vars() trick:
        locals().update(celery_config)
    """
    broker_url = "kafka://" + ",".join(brokers)

    transport_options: dict[str, Any] = {
        "bootstrap_servers": brokers,
        "security_protocol": security_protocol,
    }

    if sasl_mechanism:
        transport_options["sasl_mechanism"] = sasl_mechanism
    if sasl_username:
        transport_options["sasl_plain_username"] = sasl_username
    if sasl_password:
        transport_options["sasl_plain_password"] = sasl_password
    if ssl_cafile:
        transport_options["ssl_cafile"] = ssl_cafile

    config: dict[str, Any] = {
        # Broker
        "CELERY_BROKER_URL": broker_url,
        "CELERY_BROKER_TRANSPORT_OPTIONS": transport_options,
        # Result backend
        "CELERY_RESULT_BACKEND": result_backend,
        # Serialization
        "CELERY_TASK_SERIALIZER": task_serializer,
        "CELERY_RESULT_SERIALIZER": result_serializer,
        "CELERY_ACCEPT_CONTENT": accept_content or ["json"],
        # Queue
        "CELERY_TASK_DEFAULT_QUEUE": task_default_queue,
        # Reliability
        "CELERY_TASK_ACKS_LATE": task_acks_late,
        "CELERY_WORKER_PREFETCH_MULTIPLIER": worker_prefetch_multiplier,
        # Always use UTC
        "CELERY_ENABLE_UTC": True,
        "CELERY_TIMEZONE": "UTC",
    }

    if extra:
        config.update(extra)

    return config


def make_producer_config(
    brokers: list[str],
    security_protocol: str = "PLAINTEXT",
    sasl_mechanism: str | None = None,
    sasl_username: str | None = None,
    sasl_password: str | None = None,
    acks: str = "all",
    retries: int = 3,
    linger_ms: int = 5,
    compression_type: str = "gzip",
) -> dict[str, Any]:
    """
    Generate confluent-kafka Producer configuration dict.

    Args:
        brokers: Kafka broker list
        security_protocol: Connection security protocol
        sasl_mechanism: SASL mechanism if applicable
        sasl_username: SASL username
        sasl_password: SASL password
        acks: Producer acks. "all" = most durable
        retries: Number of retries on failure
        linger_ms: Milliseconds to wait for batching
        compression_type: Message compression: gzip | snappy | lz4 | none

    Returns:
        confluent-kafka Producer config dict
    """
    config: dict[str, Any] = {
        "bootstrap.servers": ",".join(brokers),
        "security.protocol": security_protocol,
        "acks": acks,
        "retries": retries,
        "linger.ms": linger_ms,
        "compression.type": compression_type,
        # Idempotent producer — prevents duplicate messages on retry
        "enable.idempotence": True,
    }

    if sasl_mechanism:
        config["sasl.mechanism"] = sasl_mechanism
    if sasl_username:
        config["sasl.username"] = sasl_username
    if sasl_password:
        config["sasl.password"] = sasl_password

    return config


def make_consumer_config(
    brokers: list[str],
    group_id: str,
    security_protocol: str = "PLAINTEXT",
    sasl_mechanism: str | None = None,
    sasl_username: str | None = None,
    sasl_password: str | None = None,
    auto_offset_reset: str = "earliest",
    enable_auto_commit: bool = False,
    max_poll_interval_ms: int = 300_000,
) -> dict[str, Any]:
    """
    Generate confluent-kafka Consumer configuration dict.

    Args:
        brokers: Kafka broker list
        group_id: Consumer group ID (unique per service)
        security_protocol: Connection security protocol
        sasl_mechanism: SASL mechanism if applicable
        sasl_username: SASL username
        sasl_password: SASL password
        auto_offset_reset: Where to start reading: earliest | latest
        enable_auto_commit: Auto-commit offsets. False = manual commit (safer)
        max_poll_interval_ms: Max time between polls before rebalance

    Returns:
        confluent-kafka Consumer config dict
    """
    config: dict[str, Any] = {
        "bootstrap.servers": ",".join(brokers),
        "security.protocol": security_protocol,
        "group.id": group_id,
        "auto.offset.reset": auto_offset_reset,
        "enable.auto.commit": enable_auto_commit,
        "max.poll.interval.ms": max_poll_interval_ms,
    }

    if sasl_mechanism:
        config["sasl.mechanism"] = sasl_mechanism
    if sasl_username:
        config["sasl.username"] = sasl_username
    if sasl_password:
        config["sasl.password"] = sasl_password

    return config
