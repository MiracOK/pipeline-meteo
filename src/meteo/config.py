import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.getenv("DATA_DIR", PACKAGE_DIR.parents[1] / "data"))
RAW_DIR = DATA_DIR / "raw"
SAMPLE_DIR = DATA_DIR / "sample"

POSTGRES = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", "5433")),
    "dbname": os.getenv("POSTGRES_DB", "meteo"),
    "user": os.getenv("POSTGRES_USER", "meteo"),
    "password": os.getenv("POSTGRES_PASSWORD", "change_me"),
}

HTTP_TIMEOUT = float(os.getenv("HTTP_TIMEOUT_SECONDS", "10"))
HTTP_MAX_RETRIES = int(os.getenv("HTTP_MAX_RETRIES", "5"))
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "35"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC_MEASUREMENTS = os.getenv("TOPIC_MEASUREMENTS", "meteo.measurements")
TOPIC_REJECTS = os.getenv("TOPIC_REJECTS", "meteo.rejects")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "meteo-consumer")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "900"))

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))


@dataclass(frozen=True)
class City:
    city_id: str
    name: str
    latitude: float
    longitude: float


with open(PACKAGE_DIR / "cities.json", encoding="utf-8") as f:
    CITIES = [City(**c) for c in json.load(f)]

CITIES_BY_ID = {c.city_id: c for c in CITIES}


def setup_logging():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-7s %(name)s - %(message)s",
    )
