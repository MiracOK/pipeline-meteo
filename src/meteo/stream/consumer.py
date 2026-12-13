import contextlib
import json
import logging
import signal
import threading
import time
from datetime import datetime, timezone

import psycopg
import redis
from confluent_kafka import KafkaException, TopicPartition

from meteo import config, db, redis_store
from meteo.kafka_utils import ensure_topics, make_consumer, make_producer
from meteo.transform import normalize

log = logging.getLogger("meteo.stream.consumer")

RETRY_DELAY = 5
LOG_INTERVAL = 60


def save_reject(conn, reason, raw):
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = None
    if not isinstance(payload, dict):
        payload = {"raw": raw}
    city_id = payload.get("city_id")
    try:
        db.insert_reject(conn, "stream", reason, payload, payload.get("dataset"),
                         city_id if isinstance(city_id, str) else None)
        conn.commit()
    except psycopg.Error as exc:
        with contextlib.suppress(psycopg.Error):
            conn.rollback()
        log.error("rejet non enregistré dans PostgreSQL : %s", exc)


def handle_invalid(producer, conn, rds, msg, reason):
    log.warning("message invalide (partition %d, offset %d) : %s", msg.partition(), msg.offset(), reason)
    raw = (msg.value() or b"").decode("utf-8", errors="replace")
    key = msg.key().decode("utf-8", errors="replace") if msg.key() else None
    reject = {
        "reason": reason,
        "topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "key": key,
        "raw": raw,
        "rejected_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    producer.produce(config.TOPIC_REJECTS, key=msg.key(), value=json.dumps(reject, ensure_ascii=False).encode("utf-8"))
    if producer.flush(10):
        log.error("rejet non publié sur %s (offset %d)", config.TOPIC_REJECTS, msg.offset())
    save_reject(conn, reason, raw)
    rds.hincrby("meteo:stats", "messages_rejected", 1)


def decode(msg):
    data = json.loads(msg.value())
    if not isinstance(data, dict):
        raise ValueError("objet JSON attendu")
    return data


def process(producer, conn, rds, msg):
    try:
        data = decode(msg)
    except (TypeError, ValueError) as exc:
        handle_invalid(producer, conn, rds, msg, f"JSON illisible ({exc})")
        return False

    record, reasons = normalize(data.get("dataset"), data.get("city_id"), data.get("observed_at"), data.get("values"))
    if record is None:
        handle_invalid(producer, conn, rds, msg, " ; ".join(reasons))
        return False

    try:
        db.upsert_measurements(conn, data["dataset"], [record], source=data.get("source", "stream"))
        conn.commit()
    except psycopg.IntegrityError as exc:
        conn.rollback()
        handle_invalid(producer, conn, rds, msg, f"refusé par PostgreSQL ({exc.diag.message_primary})")
        return False

    redis_store.store(rds, data["dataset"], record)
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
    rds = redis_store.connect()
    producer = make_producer()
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
                    ok = process(producer, conn, rds, msg)
                except psycopg.OperationalError as exc:
                    log.error("PostgreSQL indisponible (%s), nouvel essai dans %d s", exc, RETRY_DELAY)
                    conn = reconnect(conn, stop)
                    consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                    continue
                except redis.ConnectionError as exc:
                    log.error("Redis indisponible (%s), nouvel essai dans %d s", exc, RETRY_DELAY)
                    stop.wait(RETRY_DELAY)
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
