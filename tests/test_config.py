"""Tests for asaka_celery_kafka.config"""

import pytest
from asaka_celery_kafka.config import (
    make_celery_kafka_config,
    make_producer_config,
    make_consumer_config,
)

BROKERS = ["kafka-0:9092", "kafka-1:9092", "kafka-2:9092"]


class TestMakeCeleryKafkaConfig:
    def test_broker_url_format(self):
        config = make_celery_kafka_config(brokers=BROKERS)
        assert config["CELERY_BROKER_URL"] == "kafka://kafka-0:9092,kafka-1:9092,kafka-2:9092"

    def test_transport_options_contains_brokers(self):
        config = make_celery_kafka_config(brokers=BROKERS)
        opts = config["CELERY_BROKER_TRANSPORT_OPTIONS"]
        assert opts["bootstrap_servers"] == BROKERS

    def test_default_serializer(self):
        config = make_celery_kafka_config(brokers=BROKERS)
        assert config["CELERY_TASK_SERIALIZER"] == "json"
        assert config["CELERY_RESULT_SERIALIZER"] == "json"
        assert "json" in config["CELERY_ACCEPT_CONTENT"]

    def test_result_backend_none_by_default(self):
        config = make_celery_kafka_config(brokers=BROKERS)
        assert config["CELERY_RESULT_BACKEND"] is None

    def test_result_backend_set(self):
        config = make_celery_kafka_config(
            brokers=BROKERS,
            result_backend="redis://redis:6379/0",
        )
        assert config["CELERY_RESULT_BACKEND"] == "redis://redis:6379/0"

    def test_sasl_options_included(self):
        config = make_celery_kafka_config(
            brokers=BROKERS,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_username="user",
            sasl_password="pass",
        )
        opts = config["CELERY_BROKER_TRANSPORT_OPTIONS"]
        assert opts["security_protocol"] == "SASL_PLAINTEXT"
        assert opts["sasl_mechanism"] == "PLAIN"
        assert opts["sasl_plain_username"] == "user"
        assert opts["sasl_plain_password"] == "pass"

    def test_extra_keys_merged(self):
        config = make_celery_kafka_config(
            brokers=BROKERS,
            extra={"CELERY_TASK_SOFT_TIME_LIMIT": 300},
        )
        assert config["CELERY_TASK_SOFT_TIME_LIMIT"] == 300

    def test_utc_always_enabled(self):
        config = make_celery_kafka_config(brokers=BROKERS)
        assert config["CELERY_ENABLE_UTC"] is True
        assert config["CELERY_TIMEZONE"] == "UTC"

    def test_reliability_defaults(self):
        config = make_celery_kafka_config(brokers=BROKERS)
        assert config["CELERY_TASK_ACKS_LATE"] is True
        assert config["CELERY_WORKER_PREFETCH_MULTIPLIER"] == 1


class TestMakeProducerConfig:
    def test_bootstrap_servers(self):
        config = make_producer_config(brokers=BROKERS)
        assert config["bootstrap.servers"] == "kafka-0:9092,kafka-1:9092,kafka-2:9092"

    def test_idempotence_enabled(self):
        config = make_producer_config(brokers=BROKERS)
        assert config["enable.idempotence"] is True

    def test_acks_all_by_default(self):
        config = make_producer_config(brokers=BROKERS)
        assert config["acks"] == "all"

    def test_sasl_fields_added_when_provided(self):
        config = make_producer_config(
            brokers=BROKERS,
            sasl_mechanism="PLAIN",
            sasl_username="u",
            sasl_password="p",
        )
        assert config["sasl.mechanism"] == "PLAIN"
        assert config["sasl.username"] == "u"
        assert config["sasl.password"] == "p"

    def test_no_sasl_fields_when_not_provided(self):
        config = make_producer_config(brokers=BROKERS)
        assert "sasl.mechanism" not in config
        assert "sasl.username" not in config


class TestMakeConsumerConfig:
    def test_bootstrap_servers(self):
        config = make_consumer_config(brokers=BROKERS, group_id="my-service")
        assert config["bootstrap.servers"] == "kafka-0:9092,kafka-1:9092,kafka-2:9092"

    def test_group_id(self):
        config = make_consumer_config(brokers=BROKERS, group_id="notification-service")
        assert config["group.id"] == "notification-service"

    def test_auto_commit_disabled_by_default(self):
        config = make_consumer_config(brokers=BROKERS, group_id="svc")
        assert config["enable.auto.commit"] is False

    def test_auto_offset_reset_earliest_by_default(self):
        config = make_consumer_config(brokers=BROKERS, group_id="svc")
        assert config["auto.offset.reset"] == "earliest"
