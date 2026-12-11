import logging
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from meteo import config

log = logging.getLogger(__name__)

TOPICS = {config.TOPIC_MEASUREMENTS: 3, config.TOPIC_REJECTS: 1}


def make_producer():
    return Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
    })


def make_consumer():
    return Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": config.CONSUMER_GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def wait_for_broker(admin, attempts=30, delay=2):
    for attempt in range(1, attempts + 1):
        try:
            admin.list_topics(timeout=5)
            return
        except KafkaException as exc:
            if attempt == attempts:
                raise
            log.warning("Kafka indisponible (%s), nouvel essai dans %d s", exc, delay)
            time.sleep(delay)


def ensure_topics():
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    wait_for_broker(admin)
    topics = [NewTopic(name, num_partitions=n, replication_factor=1) for name, n in TOPICS.items()]
    for name, future in admin.create_topics(topics).items():
        try:
            future.result()
            log.info("topic %s créé", name)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
