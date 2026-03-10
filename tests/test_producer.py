"""Tests for asaka_celery_kafka.producer"""

import pytest
from unittest.mock import MagicMock, patch, call
from asaka_celery_kafka.producer import KafkaProducer
from asaka_celery_kafka.exceptions import AsakaKafkaProducerError


class TestKafkaProducerBrokerResolution:
    def test_brokers_from_constructor(self):
        producer = KafkaProducer(brokers=["kafka-0:9092"])
        assert producer._brokers == ["kafka-0:9092"]

    def test_brokers_from_kafka_brokers_setting(self, settings):
        settings.KAFKA_BROKERS = ["kafka-0:9092", "kafka-1:9092"]
        producer = KafkaProducer()
        assert producer._brokers == ["kafka-0:9092", "kafka-1:9092"]

    def test_brokers_from_string_setting(self, settings):
        settings.KAFKA_BROKERS = "kafka-0:9092,kafka-1:9092"
        producer = KafkaProducer()
        assert producer._brokers == ["kafka-0:9092", "kafka-1:9092"]

    def test_brokers_from_celery_transport_options(self, settings):
        del settings.KAFKA_BROKERS
        settings.CELERY_BROKER_TRANSPORT_OPTIONS = {
            "bootstrap_servers": ["kafka-0:9092"]
        }
        producer = KafkaProducer()
        assert producer._brokers == ["kafka-0:9092"]

    def test_raises_when_no_brokers_configured(self, settings):
        if hasattr(settings, "KAFKA_BROKERS"):
            del settings.KAFKA_BROKERS
        if hasattr(settings, "CELERY_BROKER_TRANSPORT_OPTIONS"):
            del settings.CELERY_BROKER_TRANSPORT_OPTIONS
        with pytest.raises(AsakaKafkaProducerError, match="not configured"):
            KafkaProducer()


class TestKafkaProducerPublish:
    def _make_producer(self) -> tuple[KafkaProducer, MagicMock]:
        mock_confluent = MagicMock()
        producer = KafkaProducer(brokers=["kafka-0:9092"], source="test-service")
        producer._producer = mock_confluent
        return producer, mock_confluent

    def test_publish_calls_produce(self):
        producer, mock_confluent = self._make_producer()
        producer.publish("test.topic", {"key": "value"})
        mock_confluent.produce.assert_called_once()
        call_kwargs = mock_confluent.produce.call_args
        assert call_kwargs.kwargs["topic"] == "test.topic"

    def test_publish_with_key(self):
        producer, mock_confluent = self._make_producer()
        producer.publish("test.topic", {"task_id": 123}, key=123)
        call_kwargs = mock_confluent.produce.call_args
        assert call_kwargs.kwargs["key"] == b"123"

    def test_publish_enriches_payload_by_default(self):
        import json
        producer, mock_confluent = self._make_producer()
        producer.publish("test.topic", {"data": "x"})
        call_kwargs = mock_confluent.produce.call_args
        value = json.loads(call_kwargs.kwargs["value"].decode())
        assert "_event_id" in value
        assert "_timestamp" in value
        assert "_source" in value
        assert value["_source"] == "test-service"

    def test_publish_without_enrich(self):
        import json
        producer, mock_confluent = self._make_producer()
        producer.publish("test.topic", {"data": "x"}, enrich=False)
        call_kwargs = mock_confluent.produce.call_args
        value = json.loads(call_kwargs.kwargs["value"].decode())
        assert "_event_id" not in value

    def test_context_manager_flushes(self):
        producer, mock_confluent = self._make_producer()
        with producer:
            producer.publish("test.topic", {"x": 1})
        mock_confluent.flush.assert_called()


class TestKafkaProducerPublishMany:
    def test_publish_many_calls_publish_for_each(self):
        producer = KafkaProducer(brokers=["kafka-0:9092"])
        with patch.object(producer, "publish") as mock_publish, \
             patch.object(producer, "flush"):
            payloads = [{"id": 1}, {"id": 2}, {"id": 3}]
            producer.publish_many("test.topic", payloads)
            assert mock_publish.call_count == 3

    def test_publish_many_with_key_field(self):
        producer = KafkaProducer(brokers=["kafka-0:9092"])
        with patch.object(producer, "publish") as mock_publish, \
             patch.object(producer, "flush"):
            payloads = [{"user_id": 1, "data": "x"}]
            producer.publish_many("test.topic", payloads, key_field="user_id")
            mock_publish.assert_called_once_with("test.topic", payloads[0], key=1)
