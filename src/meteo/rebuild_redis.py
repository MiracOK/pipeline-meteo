import logging
from collections import defaultdict

from psycopg import sql
from psycopg.rows import dict_row

from meteo import config, db, redis_store
from meteo.transform import COLUMNS

log = logging.getLogger("meteo.rebuild_redis")

PATTERNS = ("meteo:latest:*", "meteo:rank:*", "meteo:distinct:*")
BATCH_SIZE = 5000


def clear(rds):
    deleted = 0
    for pattern in PATTERNS:
        for key in rds.scan_iter(match=pattern, count=500):
            deleted += rds.delete(key)
    return deleted + rds.delete("meteo:alerts:active")


def latest_records(conn, dataset):
    query = sql.SQL("""
        SELECT DISTINCT ON (city_id) city_id, observed_at, {columns}
        FROM {table}
        ORDER BY city_id, observed_at DESC
    """).format(
        columns=sql.SQL(", ").join(map(sql.Identifier, COLUMNS[dataset])),
        table=sql.Identifier(db.TABLES[dataset]),
    )
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(query).fetchall()


def restore_latest(conn, rds):
    for dataset in COLUMNS:
        records = latest_records(conn, dataset)
        for record in records:
            pipe = rds.pipeline()
            redis_store.update_latest(rds, pipe, dataset, record)
            pipe.execute()
        log.info("%s : dernière mesure rechargée pour %d villes", dataset, len(records))


def reload_distinct(conn, rds):
    total = 0
    for dataset, table in db.TABLES.items():
        with conn.cursor(name=f"distinct_{dataset}") as cur:
            cur.execute(sql.SQL("SELECT city_id, observed_at FROM {}").format(sql.Identifier(table)))
            while rows := cur.fetchmany(BATCH_SIZE):
                members = defaultdict(list)
                for city_id, observed_at in rows:
                    members[city_id].append(redis_store.distinct_member(dataset, observed_at))
                pipe = rds.pipeline(transaction=False)
                for city_id, keys in members.items():
                    pipe.pfadd(f"meteo:distinct:{city_id}", *keys)
                pipe.execute()
                total += len(rows)
    return total


def main():
    config.setup_logging()
    rds = redis_store.connect()
    with db.connect() as conn:
        log.info("%d clés Redis supprimées", clear(rds))
        restore_latest(conn, rds)
        log.info("%d clés naturelles rechargées dans les HyperLogLog", reload_distinct(conn, rds))
    log.info("Redis reconstruit depuis PostgreSQL ; les compteurs meteo:stats sont conservés")


if __name__ == "__main__":
    main()
