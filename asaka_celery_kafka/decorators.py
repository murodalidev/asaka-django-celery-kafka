"""
asaka_celery_kafka.decorators
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

@kafka_task decorator — wraps a Celery task so it automatically
publishes its result (or failure) to a Kafka topic when done.

Usage::

    from asaka_celery_kafka import kafka_task

    # Publish result to Kafka after task completes
    @kafka_task(publish_to="task.processed")
    def process_task(task_id: int, user_id: int) -> dict:
        # ... do work
        return {"task_id": task_id, "status": "done", "user_id": user_id}

    # Publish to different topics on success vs failure
    @kafka_task(
        publish_to="task.completed",
        publish_error_to="task.failed",
        key_field="task_id",   # use task_id as Kafka partition key
    )
    def heavy_task(task_id: int) -> dict:
        return {"task_id": task_id, "result": "..."}

    # Calling it is the same as any Celery task
    process_task.delay(task_id=1, user_id=42)
    process_task.apply_async(args=[1, 42], countdown=60)
"""

from __future__ import annotations

import functools
import logging
from typing import Any, Callable

from celery import shared_task

logger = logging.getLogger(__name__)


def kafka_task(
    publish_to: str | None = None,
    publish_error_to: str | None = None,
    key_field: str | None = None,
    enrich: bool = True,
    **celery_kwargs: Any,
) -> Callable:
    """
    Celery task decorator that publishes result events to Kafka.

    Wraps @shared_task and adds a post-execution Kafka publish step.
    The original task return value is passed through unchanged.

    Args:
        publish_to: Kafka topic to publish successful result.
                    If None, no event is published on success.
        publish_error_to: Kafka topic to publish on task failure.
                          If None, errors are only logged.
        key_field: Field in the result dict to use as Kafka message key.
                   Ensures ordering for the same entity (e.g. task_id).
        enrich: Add _event_id, _timestamp, _source metadata to message.
        **celery_kwargs: Any additional kwargs passed to @shared_task.
                         e.g. bind=True, max_retries=3, queue="priority"

    Example::

        @kafka_task(
            publish_to="notification.send",
            publish_error_to="notification.failed",
            key_field="user_id",
            max_retries=3,
            default_retry_delay=60,
        )
        def send_notification(user_id: int, message: str) -> dict:
            # ... send notification
            return {"user_id": user_id, "sent": True}
    """

    def decorator(func: Callable) -> Callable:
        @shared_task(name=func.__name__, **celery_kwargs)
        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            # Import here to avoid circular imports at module load
            from asaka_celery_kafka.producer import KafkaProducer

            try:
                result = func(*args, **kwargs)

                if publish_to and isinstance(result, dict):
                    key = result.get(key_field) if key_field else None
                    try:
                        with KafkaProducer() as producer:
                            producer.publish(
                                topic=publish_to,
                                payload=result,
                                key=key,
                                enrich=enrich,
                            )
                        logger.debug(
                            "Task '%s' result published to topic '%s'",
                            func.__name__,
                            publish_to,
                        )
                    except Exception as kafka_exc:
                        # Never fail the task because of Kafka publish failure
                        logger.error(
                            "Failed to publish task '%s' result to Kafka topic '%s': %s",
                            func.__name__,
                            publish_to,
                            kafka_exc,
                        )

                return result

            except Exception as task_exc:
                if publish_error_to:
                    error_payload = {
                        "task": func.__name__,
                        "args": list(args),
                        "kwargs": kwargs,
                        "error": str(task_exc),
                        "error_type": type(task_exc).__name__,
                    }
                    try:
                        with KafkaProducer() as producer:
                            producer.publish(
                                topic=publish_error_to,
                                payload=error_payload,
                                enrich=enrich,
                            )
                    except Exception as kafka_exc:
                        logger.error(
                            "Failed to publish task error to Kafka: %s",
                            kafka_exc,
                        )
                raise  # Re-raise original task exception

        return wrapper

    return decorator
