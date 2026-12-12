import argparse
import json
import logging
import os
import random
import signal
import threading
from datetime import datetime, timezone

from meteo import config
from meteo.batch.load import raw_files
from meteo.http_client import ApiError
from meteo.kafka_utils import ensure_topics, make_producer
from meteo.openmeteo import DATASETS, fetch_current
from meteo.transform import COLUMNS, parse_timestamp, rows_from_response

log = logging.getLogger("meteo.stream.producer")

CORRUPTIONS = ("hors_bornes", "ville_inconnue", "horodatage", "type", "json_tronque")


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


def send(producer, city_id, payload):
    if isinstance(payload, dict):
        payload = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    producer.produce(config.TOPIC_MEASUREMENTS, key=city_id.encode("utf-8"), value=payload, on_delivery=on_delivery)


def publish_cycle(producer):
    sent = 0
    for dataset in DATASETS:
        try:
            messages = list(current_messages(dataset))
        except ApiError as exc:
            log.error("%s : %s", dataset, exc)
            continue
        for city_id, message in messages:
            send(producer, city_id, message)
            sent += 1
        producer.poll(0)
    producer.flush(30)
    log.info("%d messages publiés sur %s", sent, config.TOPIC_MEASUREMENTS)


def replay_messages(now=None):
    now = now or datetime.now(timezone.utc)
    messages = {}
    for path in raw_files():
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    envelope = json.loads(line)
                except ValueError:
                    continue
                dataset, city_id = envelope.get("dataset"), envelope.get("city_id")
                if dataset not in DATASETS:
                    continue
                for t, values, _, offset in rows_from_response(dataset, envelope.get("response") or {}):
                    try:
                        observed_at = parse_timestamp(t, offset)
                    except (TypeError, ValueError):
                        continue
                    if observed_at <= now:
                        message = build_message(dataset, city_id, observed_at, values, "replay")
                        messages[(observed_at, dataset, city_id)] = (city_id, message)
    return [messages[key] for key in sorted(messages)]


def corrupt(message):
    bad = json.loads(json.dumps(message))
    first_column = COLUMNS[bad["dataset"]][0]
    kind = random.choice(CORRUPTIONS)
    if kind == "hors_bornes":
        bad["values"][first_column] = 9999
    elif kind == "ville_inconnue":
        bad["city_id"] = "atlantis"
    elif kind == "horodatage":
        bad["observed_at"] = "hier soir"
    elif kind == "type":
        bad["values"][first_column] = "beaucoup"
    else:
        return json.dumps(bad).encode("utf-8")[:40]
    return bad


def simulate(producer, stop, rate, invalid_ratio, once):
    messages = replay_messages()
    if not messages:
        log.error("rien à rejouer : couche brute et échantillon vides")
        return
    delay = 1 / rate if rate > 0 else 0
    log.info("simulation : %d mesures à rejouer, %.0f msg/s, %.0f %% de messages invalides",
             len(messages), rate, invalid_ratio * 100)

    loop = 0
    while not stop.is_set():
        loop += 1
        sent = injected = 0
        for city_id, message in messages:
            if stop.is_set():
                break
            send(producer, city_id, message)
            sent += 1
            if random.random() < invalid_ratio:
                send(producer, city_id, corrupt(message))
                injected += 1
            producer.poll(0)
            stop.wait(delay)
        producer.flush(30)
        log.info("passage %d : %d mesures rejouées, %d messages invalides injectés", loop, sent, injected)
        if once:
            break


def main():
    config.setup_logging()
    parser = argparse.ArgumentParser(prog="python -m meteo.stream.producer", description="Publie les conditions actuelles dans Kafka.")
    parser.add_argument("--once", action="store_true", help="un seul cycle (ou un seul passage en simulation), puis arrêt")
    parser.add_argument("--simulation", action="store_true",
                        default=os.getenv("PRODUCER_MODE", "live") == "simulation",
                        help="rejoue l'historique de la couche brute, sans réseau")
    parser.add_argument("--rate", type=float, default=float(os.getenv("SIMULATION_RATE", "20")),
                        help="messages par seconde en simulation")
    parser.add_argument("--invalid-ratio", type=float, default=float(os.getenv("SIMULATION_INVALID_RATIO", "0.03")),
                        help="proportion de messages invalides injectés en simulation")
    args = parser.parse_args()

    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    ensure_topics()
    producer = make_producer()
    if args.simulation:
        simulate(producer, stop, args.rate, args.invalid_ratio, args.once)
    else:
        while not stop.is_set():
            publish_cycle(producer)
            if args.once:
                break
            stop.wait(config.POLL_INTERVAL)
    producer.flush(30)
    log.info("producteur arrêté")


if __name__ == "__main__":
    main()
