import argparse
import json
import logging
import signal
import threading
from datetime import datetime, timezone

from meteo import config
from meteo.http_client import ApiError
from meteo.kafka_utils import ensure_topics, make_producer
from meteo.openmeteo import DATASETS, fetch_current
from meteo.transform import parse_timestamp

log = logging.getLogger("meteo.stream.producer")


def build_message(dataset, city_id, observed_at, values, source):
    return {
        "schema_version": 1,
        "dataset": dataset,
        "city_id": city_id,
        "observed_at": parse_timestamp(observed_at).isoformat(),
        "source": source,
        "produced_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "values": values,
    }


def current_messages(dataset):
    variables = DATASETS[dataset]["variables"]
    for city, response in fetch_current(dataset, config.CITIES):
        current = response.get("current") or {}
        if "time" not in current:
            log.warning("%s / %s : pas de bloc current dans la réponse", dataset, city.city_id)
            continue
        observed_at = parse_timestamp(current["time"], response.get("utc_offset_seconds", 0))
        values = {column: current.get(api) for api, column in variables.items()}
        yield city.city_id, build_message(dataset, city.city_id, observed_at, values, "stream")


def on_delivery(err, msg):
    if err is not None:
        log.error("échec de livraison sur %s (clé %s) : %s", msg.topic(), msg.key(), err)


def publish_cycle(producer):
    sent = 0
    for dataset in DATASETS:
        try:
            messages = list(current_messages(dataset))
        except ApiError as exc:
            log.error("%s : %s", dataset, exc)
            continue
        for city_id, message in messages:
            producer.produce(
                config.TOPIC_MEASUREMENTS,
                key=city_id.encode("utf-8"),
                value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                on_delivery=on_delivery,
            )
            sent += 1
        producer.poll(0)
    producer.flush(30)
    log.info("%d messages publiés sur %s", sent, config.TOPIC_MEASUREMENTS)


def main():
    config.setup_logging()
    parser = argparse.ArgumentParser(prog="python -m meteo.stream.producer", description="Publie les conditions actuelles dans Kafka.")
    parser.add_argument("--once", action="store_true", help="un seul cycle, puis arrêt")
    args = parser.parse_args()

    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    ensure_topics()
    producer = make_producer()
    while not stop.is_set():
        publish_cycle(producer)
        if args.once:
            break
        stop.wait(config.POLL_INTERVAL)
    producer.flush(30)
    log.info("producteur arrêté")


if __name__ == "__main__":
    main()
