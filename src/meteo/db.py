import logging
import time

import psycopg
from psycopg.types.json import Jsonb

from meteo import config
from meteo.transform import COLUMNS

log = logging.getLogger(__name__)

TABLES = {"weather": "weather_measurement", "air_quality": "air_quality_measurement"}


def connect(attempts=30, delay=2):
    for attempt in range(1, attempts + 1):
        try:
            return psycopg.connect(**config.POSTGRES)
        except psycopg.OperationalError as exc:
            if attempt == attempts:
                raise
            log.warning("PostgreSQL indisponible (%s), nouvel essai dans %d s", exc, delay)
            time.sleep(delay)


def sync_cities(conn, cities=None):
    with conn.cursor() as cur:
        for c in cities or config.CITIES:
            cur.execute(
                """
                INSERT INTO city (city_id, name, latitude, longitude)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (city_id) DO UPDATE
                SET name = EXCLUDED.name, latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude
                """,
                (c.city_id, c.name, c.latitude, c.longitude),
            )
    conn.commit()


def _upsert_sql(dataset):
    table = TABLES[dataset]
    cols = COLUMNS[dataset]
    names = ", ".join(cols)
    placeholders = ", ".join(["%s"] * (len(cols) + 3))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols)
    current = ", ".join(f"{table}.{c}" for c in cols)
    incoming = ", ".join(f"EXCLUDED.{c}" for c in cols)
    return f"""
        INSERT INTO {table} (city_id, observed_at, {names}, source)
        VALUES ({placeholders})
        ON CONFLICT (city_id, observed_at) DO UPDATE
        SET {updates}, source = EXCLUDED.source, ingested_at = now()
        WHERE ({current}) IS DISTINCT FROM ({incoming})
        RETURNING (xmax = 0) AS inserted
    """


UPSERT_SQL = {dataset: _upsert_sql(dataset) for dataset in TABLES}


def upsert_measurements(conn, dataset, records, source):
    counts = {"inserted": 0, "updated": 0, "unchanged": 0}
    sql = UPSERT_SQL[dataset]
    with conn.cursor() as cur:
        for r in records:
            values = [r["city_id"], r["observed_at"]] + [r[c] for c in COLUMNS[dataset]] + [source]
            cur.execute(sql, values)
            row = cur.fetchone()
            if row is None:
                counts["unchanged"] += 1
            elif row[0]:
                counts["inserted"] += 1
            else:
                counts["updated"] += 1
    return counts


def insert_reject(conn, pipeline, reason, payload, dataset=None, city_id=None, observed_at=None):
    if dataset not in TABLES:
        dataset = None
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO rejected_record (pipeline, dataset, city_id, observed_at, reason, payload)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (pipeline, payload_hash, reason) DO NOTHING
            """,
            (pipeline, dataset, city_id, observed_at, reason, Jsonb(payload)),
        )
        return cur.rowcount == 1


def get_checkpoints(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT dataset, city_id, last_observed_at FROM batch_checkpoint")
        return {(dataset, city_id): ts for dataset, city_id, ts in cur.fetchall()}


def update_checkpoint(conn, dataset, city_id, last_observed_at):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO batch_checkpoint (dataset, city_id, last_observed_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (dataset, city_id) DO UPDATE
            SET last_observed_at = GREATEST(batch_checkpoint.last_observed_at, EXCLUDED.last_observed_at),
                updated_at = now()
            """,
            (dataset, city_id, last_observed_at),
        )


def start_run(conn):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO batch_run DEFAULT VALUES RETURNING run_id")
        run_id = cur.fetchone()[0]
    conn.commit()
    return run_id


def finish_run(conn, run_id, status, stats):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_run
            SET finished_at = now(), status = %s, rows_read = %s, rows_inserted = %s,
                rows_updated = %s, rows_unchanged = %s, rows_rejected = %s
            WHERE run_id = %s
            """,
            (status, stats["read"], stats["inserted"], stats["updated"],
             stats["unchanged"], stats["rejected"], run_id),
        )
    conn.commit()
