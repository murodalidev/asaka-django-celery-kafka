# asaka-django-celery-kafka

Django + Celery + Kafka integration — broker config, producer, consumer, and task decorator.

## Installation

```bash
pip install asaka-django-celery-kafka

# With Redis Cluster result backend support:
pip install "asaka-django-celery-kafka[redis]"
```

## Quick Start

### 1. settings.py

```python
from asaka_celery_kafka import make_celery_kafka_config

celery_config = make_celery_kafka_config(
    brokers=[
        "kafka-broker-0.kafka.svc.cluster.local:9092",
        "kafka-broker-1.kafka.svc.cluster.local:9092",
        "kafka-broker-2.kafka.svc.cluster.local:9092",
    ],
    result_backend="redis://redis-cluster:6379/0",
    task_default_queue="account-service",  # service-specific default queue
)

CELERY_BROKER_URL              = celery_config["CELERY_BROKER_URL"]
CELERY_RESULT_BACKEND          = celery_config["CELERY_RESULT_BACKEND"]
CELERY_TASK_SERIALIZER         = celery_config["CELERY_TASK_SERIALIZER"]
CELERY_RESULT_SERIALIZER       = celery_config["CELERY_RESULT_SERIALIZER"]
CELERY_ACCEPT_CONTENT          = celery_config["CELERY_ACCEPT_CONTENT"]
CELERY_TASK_DEFAULT_QUEUE      = celery_config["CELERY_TASK_DEFAULT_QUEUE"]
CELERY_TASK_ACKS_LATE          = celery_config["CELERY_TASK_ACKS_LATE"]
CELERY_WORKER_PREFETCH_MULTIPLIER = celery_config["CELERY_WORKER_PREFETCH_MULTIPLIER"]
CELERY_ENABLE_UTC              = celery_config["CELERY_ENABLE_UTC"]
CELERY_TIMEZONE                = celery_config["CELERY_TIMEZONE"]

# Optional — used by KafkaProducer to auto-discover brokers
KAFKA_BROKERS = [
    "kafka-broker-0.kafka.svc.cluster.local:9092",
    "kafka-broker-1.kafka.svc.cluster.local:9092",
    "kafka-broker-2.kafka.svc.cluster.local:9092",
]
SERVICE_NAME = "account-service"   # added to every Kafka event as _source
```

---

### 2. Publish events with KafkaProducer

```python
from asaka_celery_kafka import KafkaProducer

producer = KafkaProducer()

# Single event
producer.publish(
    topic="task.created",
    payload={"task_id": 123, "user_id": 456, "title": "Fix bug"},
    key=123,  # partition key — ensures ordering for same task
)

# Batch events
producer.publish_many(
    topic="task.assigned",
    payloads=[
        {"task_id": 1, "user_id": 10},
        {"task_id": 2, "user_id": 20},
    ],
    key_field="task_id",
)

# Context manager — auto-flushes on exit
with KafkaProducer() as producer:
    producer.publish("user.deleted", {"user_id": 99})
```

Every message is automatically enriched with:
```json
{
  "task_id": 123,
  "_event_id": "uuid4",
  "_timestamp": "2024-01-15T10:30:00Z",
  "_source": "account-service"
}
```

---

### 3. Consume events with BaseKafkaConsumer

Create a Django management command:

```python
# notifications/management/commands/consume_events.py
from asaka_celery_kafka import BaseKafkaConsumer
from myapp.tasks import send_notification, send_welcome_email

class Command(BaseKafkaConsumer):
    topics = [
        "task.created",
        "task.assigned",
        "account.user.created",
        "chat.message.sent",
    ]
    group_id = "notification-service"

    def handle_message(self, topic: str, payload: dict) -> None:
        if topic == "task.created":
            send_notification.delay(
                user_id=payload["user_id"],
                message=f"New task: {payload['title']}"
            )
        elif topic == "task.assigned":
            send_notification.delay(
                user_id=payload["assigned_to"],
                message="You have a new task assigned"
            )
        elif topic == "account.user.created":
            send_welcome_email.delay(payload["email"])
        elif topic == "chat.message.sent":
            send_notification.delay(
                user_id=payload["recipient_id"],
                message=f"New message from {payload['sender']}"
            )
```

Run the consumer:
```bash
python manage.py consume_events

# Override topics at runtime
python manage.py consume_events --topics task.created task.assigned

# Start from beginning
python manage.py consume_events --from-beginning
```

In Kubernetes, run as a separate Deployment:
```yaml
# kubernetes/notification-consumer.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: notification-consumer
spec:
  replicas: 2   # Multiple replicas = parallel consumers in same group
  template:
    spec:
      containers:
        - name: consumer
          command: ["python", "manage.py", "consume_events"]
```

---

### 4. @kafka_task decorator

```python
from asaka_celery_kafka import kafka_task

# Publishes result to Kafka after task completes
@kafka_task(
    publish_to="task.processed",
    publish_error_to="task.failed",
    key_field="task_id",
)
def process_task(task_id: int, user_id: int) -> dict:
    # ... heavy work
    return {"task_id": task_id, "user_id": user_id, "status": "done"}

# Call exactly like regular Celery task
process_task.delay(task_id=1, user_id=42)
```

---

## Kafka Topic Naming Convention

We recommend dot-separated naming: `<service>.<entity>.<event>`

```
account.user.created
account.user.deleted
task.task.created
task.task.assigned
task.task.completed
chat.message.sent
notification.email.sent
```

---

## SSL / SASL Configuration

```python
# SASL_SSL (production)
celery_config = make_celery_kafka_config(
    brokers=["kafka-broker-0:9093"],
    security_protocol="SASL_SSL",
    sasl_mechanism="SCRAM-SHA-256",
    sasl_username=env("KAFKA_USERNAME"),
    sasl_password=env("KAFKA_PASSWORD"),
    ssl_cafile="/etc/ssl/certs/ca.crt",
)
```

---

## Compatibility

| Package         | Version  |
|-----------------|----------|
| Python          | 3.10+    |
| Django          | 4.2+     |
| Celery          | 5.3+     |
| confluent-kafka | 2.3+     |

## License

MIT
