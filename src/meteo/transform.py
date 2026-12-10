import math
from datetime import datetime, timedelta, timezone

from meteo.config import CITIES_BY_ID
from meteo.openmeteo import DATASETS

COLUMNS = {name: list(spec["variables"].values()) for name, spec in DATASETS.items()}

BOUNDS = {
    "temperature_c": (-80, 60),
    "apparent_temperature_c": (-100, 70),
    "relative_humidity_pct": (0, 100),
    "precipitation_mm": (0, 500),
    "wind_speed_kmh": (0, 400),
    "wind_gusts_kmh": (0, 500),
    "wind_direction_deg": (0, 360),
    "pressure_hpa": (850, 1100),
    "cloud_cover_pct": (0, 100),
    "weather_code": (0, 99),
    "pm10_ugm3": (0, 2000),
    "pm2_5_ugm3": (0, 2000),
    "nitrogen_dioxide_ugm3": (0, 2000),
    "ozone_ugm3": (0, 1000),
    "european_aqi": (0, 500),
}

INTEGER_COLUMNS = {"weather_code", "european_aqi"}

REQUIRED_ONE_OF = {
    "weather": ["temperature_c", "relative_humidity_pct", "precipitation_mm", "wind_speed_kmh", "pressure_hpa"],
    "air_quality": COLUMNS["air_quality"],
}

UNIT_CONVERSIONS = {
    "°F": lambda v: (v - 32) * 5 / 9,
    "mph": lambda v: v * 1.609344,
    "m/s": lambda v: v * 3.6,
    "kn": lambda v: v * 1.852,
    "inch": lambda v: v * 25.4,
}


def parse_timestamp(value, utc_offset_seconds=0):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone(timedelta(seconds=utc_offset_seconds)))
    return dt.astimezone(timezone.utc)


def to_number(value):
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ValueError(value)
    number = float(value)
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def normalize(dataset, city_id, observed_at, values, utc_offset_seconds=0, units=None, now=None):
    if dataset not in COLUMNS:
        return None, [f"jeu de données inconnu : {dataset!r}"]

    reasons = []
    if city_id not in CITIES_BY_ID:
        reasons.append(f"ville inconnue : {city_id!r}")

    ts = None
    try:
        ts = parse_timestamp(observed_at, utc_offset_seconds)
    except (TypeError, ValueError):
        reasons.append(f"horodatage invalide : {observed_at!r}")
    now = now or datetime.now(timezone.utc)
    if ts and ts > now + timedelta(hours=1):
        reasons.append(f"horodatage dans le futur : {ts.isoformat()}")

    if not isinstance(values, dict):
        return None, reasons + ["valeurs absentes ou mal formées"]

    units = units or {}
    record = {"city_id": city_id, "observed_at": ts}
    for column in COLUMNS[dataset]:
        raw = values.get(column)
        try:
            value = to_number(raw)
        except (TypeError, ValueError):
            reasons.append(f"{column} non numérique : {raw!r}")
            value = None
        if value is not None:
            convert = UNIT_CONVERSIONS.get(units.get(column))
            if convert:
                value = convert(value)
            low, high = BOUNDS[column]
            if not low <= value <= high:
                reasons.append(f"{column} hors bornes : {value}")
            value = int(round(value)) if column in INTEGER_COLUMNS else round(value, 2)
        record[column] = value

    if all(record[c] is None for c in REQUIRED_ONE_OF[dataset]):
        reasons.append("aucune valeur mesurée")

    if reasons:
        return None, reasons
    return record, []


def rows_from_response(dataset, response):
    variables = DATASETS[dataset]["variables"]
    hourly = response.get("hourly") or {}
    raw_units = response.get("hourly_units") or {}
    units = {column: raw_units.get(api) for api, column in variables.items()}
    offset = response.get("utc_offset_seconds", 0)

    for i, t in enumerate(hourly.get("time") or []):
        values = {}
        for api, column in variables.items():
            serie = hourly.get(api) or []
            values[column] = serie[i] if i < len(serie) else None
        yield t, values, units, offset


def clean_raw_line(envelope, now=None):
    now = now or datetime.now(timezone.utc)
    dataset = envelope.get("dataset")
    city_id = envelope.get("city_id")
    records, rejects, future = [], [], 0

    if dataset not in DATASETS:
        rejects.append({"reason": f"jeu de données inconnu : {dataset!r}", "payload": envelope})
        return records, rejects, future

    for t, values, units, offset in rows_from_response(dataset, envelope.get("response") or {}):
        try:
            if parse_timestamp(t, offset) > now:
                future += 1
                continue
        except (TypeError, ValueError):
            pass
        record, reasons = normalize(dataset, city_id, t, values, offset, units, now)
        if record:
            records.append(record)
        else:
            rejects.append({
                "reason": " ; ".join(reasons),
                "payload": {"dataset": dataset, "city_id": city_id, "observed_at": t, "values": values},
            })

    return records, rejects, future


def deduplicate(records):
    unique = {}
    for record in records:
        unique[(record["city_id"], record["observed_at"])] = record
    return list(unique.values()), len(records) - len(unique)
