import functools
import json
from dataclasses import asdict
from datetime import datetime, timezone

import psycopg
import redis
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from psycopg import sql
from psycopg.rows import dict_row

from meteo import config, db, redis_store
from meteo.transform import COLUMNS

app = FastAPI(title="API pipeline météo", version="1.0",
              description="Historique (PostgreSQL), temps réel et alertes (Redis).")


@functools.cache
def redis_client():
    return redis_store.connect(attempts=1)


def postgres():
    conn = db.connect(attempts=1)
    conn.row_factory = dict_row
    return conn


def check_city(city_id):
    if city_id not in config.CITIES_BY_ID:
        raise HTTPException(404, f"ville inconnue : {city_id}")


def utc(value):
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value


@app.exception_handler(psycopg.OperationalError)
def postgres_unavailable(request, exc):
    return JSONResponse({"detail": "PostgreSQL indisponible"}, status_code=503)


@app.exception_handler(redis.ConnectionError)
def redis_unavailable(request, exc):
    return JSONResponse({"detail": "Redis indisponible"}, status_code=503)


@app.get("/health")
def health():
    status = {"postgres": "ok", "redis": "ok"}
    try:
        with postgres() as conn:
            conn.execute("SELECT 1")
    except psycopg.Error:
        status["postgres"] = "indisponible"
    try:
        redis_client().ping()
    except redis.RedisError:
        status["redis"] = "indisponible"
    ok = all(value == "ok" for value in status.values())
    return JSONResponse(status, status_code=200 if ok else 503)


@app.get("/cities")
def cities():
    return [asdict(city) for city in config.CITIES]


@app.get("/cities/{city_id}/latest")
def latest(city_id: str):
    check_city(city_id)
    rds = redis_client()
    alerts = rds.hget("meteo:alerts:active", city_id)
    return {
        "city_id": city_id,
        "name": config.CITIES_BY_ID[city_id].name,
        "latest": rds.hgetall(redis_store.latest_key(city_id)),
        "alerts": json.loads(alerts) if alerts else [],
    }


@app.get("/cities/{city_id}/history")
def history(city_id: str, dataset: str = "weather", start: datetime | None = None, end: datetime | None = None,
            limit: int = Query(500, ge=1, le=10000)):
    check_city(city_id)
    if dataset not in COLUMNS:
        raise HTTPException(422, f"jeu de données inconnu : {dataset} (attendu : {', '.join(COLUMNS)})")
    query = sql.SQL("""
        SELECT observed_at, {columns}, source FROM {table}
        WHERE city_id = %(city_id)s
          AND (%(start)s::timestamptz IS NULL OR observed_at >= %(start)s)
          AND (%(end)s::timestamptz IS NULL OR observed_at <= %(end)s)
        ORDER BY observed_at DESC
        LIMIT %(limit)s
    """).format(
        columns=sql.SQL(", ").join(map(sql.Identifier, COLUMNS[dataset])),
        table=sql.Identifier(db.TABLES[dataset]),
    )
    params = {"city_id": city_id, "start": utc(start), "end": utc(end), "limit": limit}
    with postgres() as conn:
        rows = conn.execute(query, params).fetchall()
    return {"city_id": city_id, "dataset": dataset, "count": len(rows), "measurements": rows}


@app.get("/rankings/{name}")
def ranking(name: str):
    if name not in redis_store.RANKINGS:
        raise HTTPException(404, f"classement inconnu : {name} (attendu : {', '.join(redis_store.RANKINGS)})")
    scores = redis_client().zrevrange(f"meteo:rank:{name}", 0, -1, withscores=True)
    return [
        {"rank": i, "city_id": city_id, "name": config.CITIES_BY_ID[city_id].name, "value": value}
        for i, (city_id, value) in enumerate(scores, start=1)
        if city_id in config.CITIES_BY_ID
    ]


@app.get("/alerts")
def alerts():
    rds = redis_client()
    active = {city_id: json.loads(raw) for city_id, raw in rds.hgetall("meteo:alerts:active").items()}
    log = []
    for member in rds.zrevrange("meteo:alerts:log", 0, 49):
        city_id, code, observed_at = member.split("|", 2)
        log.append({"city_id": city_id, "code": code, "observed_at": observed_at})
    return {"active": active, "log": log}


@app.get("/rejects")
def rejects(limit: int = Query(50, ge=1, le=1000)):
    with postgres() as conn:
        return conn.execute(
            """
            SELECT reject_id, rejected_at, pipeline, dataset, city_id, observed_at, reason, payload
            FROM rejected_record
            ORDER BY rejected_at DESC, reject_id DESC
            LIMIT %s
            """,
            (limit,),
        ).fetchall()
