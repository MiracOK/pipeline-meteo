import json
import logging
import time
from datetime import datetime, timezone

import redis

from meteo import alerts, config

log = logging.getLogger(__name__)

RANKINGS = {
    "temperature": ("weather", "temperature_c"),
    "wind": ("weather", "wind_speed_kmh"),
    "aqi": ("air_quality", "european_aqi"),
}

# Écrit la mesure seulement si elle n'est pas plus ancienne que celle déjà stockée.
UPDATE_LATEST = """
local current = tonumber(redis.call('HGET', KEYS[1], ARGV[1]) or '0')
local ts = tonumber(ARGV[2])
if ts < current then
  return 0
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
for i = 3, #ARGV, 2 do
  if ARGV[i + 1] == '' then
    redis.call('HDEL', KEYS[1], ARGV[i])
  else
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
  end
end
return 1
"""


def latest_key(city_id):
    return f"meteo:latest:{city_id}"


def connect(attempts=30, delay=2):
    client = redis.Redis(host=config.REDIS_HOST, port=config.REDIS_PORT, decode_responses=True)
    for attempt in range(1, attempts + 1):
        try:
            client.ping()
            return client
        except redis.ConnectionError as exc:
            if attempt == attempts:
                raise
            log.warning("Redis indisponible (%s), nouvel essai dans %d s", exc, delay)
            time.sleep(delay)


def update_alerts(client, pipe, city_id):
    active = alerts.evaluate(client.hgetall(latest_key(city_id)))
    if active:
        pipe.hset("meteo:alerts:active", city_id, json.dumps(active, ensure_ascii=False))
    else:
        pipe.hdel("meteo:alerts:active", city_id)
    for alert in active:
        score = datetime.fromisoformat(alert["observed_at"]).timestamp()
        pipe.zadd("meteo:alerts:log", {f"{city_id}|{alert['code']}|{alert['observed_at']}": score})


def distinct_member(dataset, observed_at):
    return f"{dataset}|{observed_at.astimezone(timezone.utc).isoformat()}"


def update_latest(client, pipe, dataset, record):
    city_id = record["city_id"]
    observed_at = record["observed_at"]
    args = [f"{dataset}_ts", int(observed_at.timestamp()), f"{dataset}_observed_at", observed_at.isoformat()]
    for column, value in record.items():
        if column not in ("city_id", "observed_at"):
            args += [column, "" if value is None else value]

    is_latest = client.eval(UPDATE_LATEST, 1, latest_key(city_id), *args) == 1
    if is_latest:
        for name, (ranking_dataset, column) in RANKINGS.items():
            if ranking_dataset == dataset and record.get(column) is not None:
                pipe.zadd(f"meteo:rank:{name}", {city_id: record[column]})
        update_alerts(client, pipe, city_id)
    return is_latest


def store(client, dataset, record):
    pipe = client.pipeline()
    is_latest = update_latest(client, pipe, dataset, record)
    pipe.pfadd(f"meteo:distinct:{record['city_id']}", distinct_member(dataset, record["observed_at"]))
    pipe.hincrby("meteo:stats", "messages_ok", 1)
    pipe.hincrby("meteo:stats", f"ok_{dataset}", 1)
    pipe.set("meteo:consumer:heartbeat", datetime.now(timezone.utc).isoformat(timespec="seconds"))
    pipe.execute()
    return is_latest
