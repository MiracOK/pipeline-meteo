from datetime import datetime, timedelta, timezone

from meteo.transform import clean_raw_line, deduplicate, normalize, parse_timestamp

NOW = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)


def weather(**values):
    base = {"temperature_c": 8.0, "relative_humidity_pct": 80, "wind_speed_kmh": 12.0}
    base.update(values)
    return base


def test_parse_timestamp_with_offset():
    assert parse_timestamp("2026-12-11T14:00", 3600) == datetime(2026, 12, 11, 13, tzinfo=timezone.utc)


def test_parse_timestamp_keeps_explicit_zone():
    assert parse_timestamp("2026-12-11T14:00+02:00", 3600) == datetime(2026, 12, 11, 12, tzinfo=timezone.utc)


def test_valid_measurement():
    record, reasons = normalize("weather", "paris", "2026-12-11T10:00", weather(), now=NOW)
    assert reasons == []
    assert record["observed_at"] == datetime(2026, 12, 11, 10, tzinfo=timezone.utc)
    assert record["temperature_c"] == 8.0
    assert record["pressure_hpa"] is None


def test_unit_conversions():
    units = {"temperature_c": "°F", "wind_speed_kmh": "m/s"}
    record, _ = normalize("weather", "paris", "2026-12-11T10:00", weather(temperature_c=50, wind_speed_kmh=10),
                          units=units, now=NOW)
    assert record["temperature_c"] == 10.0
    assert record["wind_speed_kmh"] == 36.0


def test_out_of_bounds():
    record, reasons = normalize("weather", "paris", "2026-12-11T10:00", weather(temperature_c=99), now=NOW)
    assert record is None
    assert any("temperature_c hors bornes" in r for r in reasons)


def test_not_a_number():
    record, reasons = normalize("weather", "paris", "2026-12-11T10:00", weather(temperature_c="doux"), now=NOW)
    assert record is None
    assert any("non numérique" in r for r in reasons)


def test_unknown_city():
    record, reasons = normalize("weather", "atlantis", "2026-12-11T10:00", weather(), now=NOW)
    assert record is None
    assert any("ville inconnue" in r for r in reasons)


def test_future_timestamp():
    later = (NOW + timedelta(hours=3)).isoformat()
    record, reasons = normalize("weather", "paris", later, weather(), now=NOW)
    assert record is None
    assert any("futur" in r for r in reasons)


def test_no_measured_value():
    record, reasons = normalize("air_quality", "paris", "2026-12-11T10:00", {}, now=NOW)
    assert record is None
    assert "aucune valeur mesurée" in reasons


def test_clean_raw_line_skips_future_hours():
    envelope = {
        "dataset": "weather",
        "city_id": "lyon",
        "response": {
            "utc_offset_seconds": 0,
            "hourly": {
                "time": ["2026-12-11T10:00", "2026-12-11T11:00", "2026-12-11T15:00"],
                "temperature_2m": [5.0, 99.0, 7.0],
            },
        },
    }
    records, rejects, future = clean_raw_line(envelope, now=NOW)
    assert [r["temperature_c"] for r in records] == [5.0]
    assert len(rejects) == 1 and "hors bornes" in rejects[0]["reason"]
    assert future == 1


def test_deduplicate_keeps_last():
    ts = datetime(2026, 12, 11, 10, tzinfo=timezone.utc)
    records = [
        {"city_id": "paris", "observed_at": ts, "temperature_c": 5.0},
        {"city_id": "paris", "observed_at": ts, "temperature_c": 6.0},
        {"city_id": "lyon", "observed_at": ts, "temperature_c": 4.0},
    ]
    unique, duplicates = deduplicate(records)
    assert duplicates == 1
    assert {(r["city_id"], r["temperature_c"]) for r in unique} == {("paris", 6.0), ("lyon", 4.0)}
