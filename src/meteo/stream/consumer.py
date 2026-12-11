import contextlib
import json
import logging
import signal
import threading
import time

import psycopg
from confluent_kafka import KafkaException, TopicPartition

from meteo import config, db
from meteo.kafka_utils import ensure_topics, make_consumer
from meteo.transform import normalize

log = logging.getLogger("meteo.stream.consumer")

RETRY_DELAY = 5
LOG_INTERVAL = 60


def handle_invalid(msg, reason):
    log.warning("message invalide (partition %d, offset %d) : %s", msg.partition(), msg.offset(), reason)


def decode(msg):
    data = json.loads(msg.value())
    if not isinstance(data, dict):
        raise ValueError("objet JSON attendu")
    return data


def process(conn, msg):
    try:
        data = decode(msg)
    except (TypeError, ValueError) as exc:
        handle_invalid(msg, f"JSON illisible ({exc})")
        return False

    record, reasons = normalize(data.get("dataset"), data.get("city_id"), data.get("observed_at"), data.get("values"))
    if record is None:
        handle_invalid(msg, " ; ".join(reasons))
        return False

    try:
        db.upsert_measurements(conn, data["dataset"], [record], source=data.get("source", "stream"))
        conn.commit()
    except psycopg.IntegrityError as exc:
        conn.rollback()
        handle_invalid(msg, f"refusé par PostgreSQL ({exc.diag.message_primary})")
        return False

    # Point d'insertion du lot 4 : mise à jour de Redis, après PostgreSQL et avant le commit de l'offset.
    return True


def reconnect(conn, stop):
    with contextlib.suppress(psycopg.Error):
        conn.rollback()
    conn.close()
    stop.wait(RETRY_DELAY)
    return db.connect()


def commit_offset(consumer, msg):
    try:
        consumer.commit(message=msg, asynchronous=False)
    except KafkaException as exc:
        log.warning("commit de l'offset %d impossible : %s", msg.offset(), exc)


def main():
    config.setup_logging()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    ensure_topics()
    conn = db.connect()
    db.sync_cities(conn)
    consumer = make_consumer()
    consumer.subscribe([config.TOPIC_MEASUREMENTS])
    log.info("consommateur %s abonné à %s", config.CONSUMER_GROUP, config.TOPIC_MEASUREMENTS)

    written = invalid = 0
    last_log = time.monotonic()
    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is not None and msg.error():
                log.error("erreur Kafka : %s", msg.error())
            elif msg is not None:
                try:
                    ok = process(conn, msg)
                except psycopg.OperationalError as exc:
                    log.error("PostgreSQL indisponible (%s), nouvel essai dans %d s", exc, RETRY_DELAY)
                    conn = reconnect(conn, stop)
                    consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                    continue
                commit_offset(consumer, msg)
                if ok:
                    written += 1
                else:
                    invalid += 1

            if time.monotonic() - last_log >= LOG_INTERVAL:
                log.info("%d messages écrits, %d invalides", written, invalid)
                last_log = time.monotonic()
    finally:
        consumer.close()
        conn.close()
        log.info("consommateur arrêté : %d messages écrits, %d invalides", written, invalid)


if __name__ == "__main__":
    main()
