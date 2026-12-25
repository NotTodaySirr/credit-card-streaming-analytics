"""Kafka boundary for a one-partition, ordered POS simulation."""

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic


TIMEOUT_SECONDS = 15


class KafkaSink:
    def __init__(self, brokers: str, topic: str):
        self.topic = topic
        shared = {"bootstrap.servers": brokers, "client.id": "hd10-pos"}
        admin = AdminClient(shared)
        request = NewTopic(topic, num_partitions=1, replication_factor=1)
        future = admin.create_topics(
            [request], operation_timeout=10, request_timeout=TIMEOUT_SECONDS
        )[topic]
        try:
            future.result(timeout=TIMEOUT_SECONDS + 1)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        self.producer = Producer({
            **shared, "enable.idempotence": True, "acks": "all",
            "delivery.timeout.ms": TIMEOUT_SECONDS * 1000,
        })

    def send(self, value: bytes) -> tuple[int, int]:
        """Return (partition, offset) only after the broker confirms this record."""
        receipt = None
        failure = None

        def delivered(error, message):
            nonlocal receipt, failure
            if error is not None:
                failure = error
                return
            receipt = (message.partition(), message.offset())

        self.producer.produce(self.topic, value=value, partition=0, on_delivery=delivered)
        pending = self.producer.flush(TIMEOUT_SECONDS + 1)
        if failure is not None:
            raise KafkaException(failure)
        if pending or receipt is None:
            raise TimeoutError("Delivery was not confirmed; check offsets before replaying.")
        return receipt
