"""Test settings for asaka-django-celery-kafka."""

SECRET_KEY = "test-secret-key-not-for-production"

INSTALLED_APPS = [
    "django.contrib.contenttypes",
    "django.contrib.auth",
]

KAFKA_BROKERS = ["localhost:9092"]
SERVICE_NAME = "test-service"

CELERY_BROKER_URL = "memory://"
CELERY_RESULT_BACKEND = "cache+memory://"
CELERY_TASK_ALWAYS_EAGER = True
