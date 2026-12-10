import json
import logging
from datetime import datetime, timedelta, timezone

from meteo import config
from meteo.http_client import ApiError
from meteo.openmeteo import DATASETS, fetch_history

log = logging.getLogger(__name__)


def start_date_for(checkpoint, today):
    if checkpoint is None:
        return today - timedelta(days=config.HISTORY_DAYS)
    return checkpoint.date()


def extract(checkpoints, cities=None, today=None):
    cities = cities or config.CITIES
    now = datetime.now(timezone.utc)
    today = today or now.date()
    run_id = now.strftime("%Y%m%dT%H%M%SZ")
    written = []

    for dataset in DATASETS:
        folder = config.RAW_DIR / dataset
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{run_id}.jsonl"
        lines = 0

        with open(path, "w", encoding="utf-8") as f:
            for city in cities:
                start = start_date_for(checkpoints.get((dataset, city.city_id)), today)
                try:
                    url, params, response = fetch_history(dataset, city, start, today)
                except ApiError as exc:
                    log.error("%s / %s : %s", dataset, city.city_id, exc)
                    continue
                envelope = {
                    "fetched_at": datetime.now(timezone.utc).isoformat(),
                    "dataset": dataset,
                    "city_id": city.city_id,
                    "url": url,
                    "params": params,
                    "response": response,
                }
                f.write(json.dumps(envelope, ensure_ascii=False) + "\n")
                lines += 1
                log.info("%s / %s : %s -> %s", dataset, city.city_id, start, today)

        if lines:
            written.append(path)
        else:
            path.unlink()

    return written
