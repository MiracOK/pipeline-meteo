import json
import logging

from meteo import config, db
from meteo.openmeteo import DATASETS
from meteo.transform import clean_raw_line, deduplicate, parse_timestamp

log = logging.getLogger(__name__)

STATS = ("read", "inserted", "updated", "unchanged", "rejected")


def raw_files():
    for root in (config.RAW_DIR, config.SAMPLE_DIR):
        paths = sorted(p for dataset in DATASETS for p in (root / dataset).glob("*.jsonl"))
        if paths:
            if root == config.SAMPLE_DIR:
                log.info("couche brute vide, chargement de l'échantillon %s", root)
            return paths
    return []


def read_envelope(line):
    envelope = json.loads(line)
    if not isinstance(envelope, dict):
        raise ValueError("objet JSON attendu")
    return envelope


def safe_timestamp(value, offset):
    try:
        return parse_timestamp(value, offset)
    except (TypeError, ValueError):
        return None


def load_file(conn, path, full):
    stats = dict.fromkeys(STATS, 0)
    checkpoints = {} if full else db.get_checkpoints(conn)
    records = {dataset: [] for dataset in DATASETS}
    rejects = []
    skipped = 0

    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                envelope = read_envelope(line)
            except ValueError:
                rejects.append(("ligne JSON illisible", {"raw": line}, path.parent.name, None, None))
                continue

            dataset, city_id = envelope.get("dataset"), envelope.get("city_id")
            offset = (envelope.get("response") or {}).get("utc_offset_seconds", 0)
            good, bad, _ = clean_raw_line(envelope)
            stats["read"] += len(good) + len(bad)
            for r in bad:
                observed_at = safe_timestamp(r["payload"].get("observed_at"), offset)
                rejects.append((r["reason"], r["payload"], dataset, city_id, observed_at))

            checkpoint = checkpoints.get((dataset, city_id))
            kept = [r for r in good if checkpoint is None or r["observed_at"] >= checkpoint]
            skipped += len(good) - len(kept)
            if kept:
                records[dataset].extend(kept)

    duplicates = 0
    for dataset, rows in records.items():
        rows, n = deduplicate(rows)
        duplicates += n
        for key, value in db.upsert_measurements(conn, dataset, rows, source="batch").items():
            stats[key] += value
        latest = {}
        for r in rows:
            latest[r["city_id"]] = max(latest.get(r["city_id"], r["observed_at"]), r["observed_at"])
        for city_id, ts in latest.items():
            db.update_checkpoint(conn, dataset, city_id, ts)

    for reason, payload, dataset, city_id, observed_at in rejects:
        db.insert_reject(conn, "batch", reason, payload, dataset, city_id, observed_at)
    stats["rejected"] = len(rejects)

    log.info(
        "%s/%s : %d lues, %d insérées, %d mises à jour, %d inchangées, %d rejetées, %d déjà chargées, %d doublons",
        path.parent.name, path.name, stats["read"], stats["inserted"], stats["updated"],
        stats["unchanged"], stats["rejected"], skipped, duplicates,
    )
    return stats


def load_files(conn, paths, full=False):
    totals = dict.fromkeys(STATS, 0)
    for path in paths:
        try:
            stats = load_file(conn, path, full)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        for key in STATS:
            totals[key] += stats[key]
    return totals
