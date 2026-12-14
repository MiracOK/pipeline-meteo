import json
from datetime import datetime, timedelta, timezone

import pytest

from meteo.stream import producer
from meteo.transform import normalize

VALUES = {
    "weather": {"temperature_c": 8.1, "relative_humidity_pct": 87, "wind_speed_kmh": 11.0},
    "air_quality": {"pm10_ugm3": 12.0, "european_aqi": 30},
}


def message(dataset):
    observed_at = datetime(2026, 12, 11, 13, tzinfo=timezone.utc)
    return producer.build_message(dataset, "paris", observed_at, VALUES[dataset], "replay")


def test_build_message_format():
    paris_time = datetime(2026, 12, 11, 14, 15, tzinfo=timezone(timedelta(hours=1)))
    msg = producer.build_message("weather", "paris", paris_time, VALUES["weather"], "stream")
    assert set(msg) == {"schema_version", "dataset", "city_id", "observed_at", "source", "produced_at", "values"}
    assert msg["schema_version"] == 1
    assert msg["observed_at"] == "2026-12-11T13:15:00+00:00"
    assert msg["source"] == "stream"
    assert msg["values"] == VALUES["weather"]
    assert datetime.fromisoformat(msg["produced_at"]).utcoffset() == timedelta(0)
    json.dumps(msg)


@pytest.mark.parametrize("dataset", list(VALUES))
def test_valid_message_is_accepted(dataset):
    msg = message(dataset)
    record, reasons = normalize(msg["dataset"], msg["city_id"], msg["observed_at"], msg["values"])
    assert record is not None, reasons


@pytest.mark.parametrize("dataset", list(VALUES))
@pytest.mark.parametrize("kind", producer.CORRUPTIONS)
def test_corrupt_message_is_always_rejected(monkeypatch, dataset, kind):
    monkeypatch.setattr(producer.random, "choice", lambda choices: kind)
    original = message(dataset)
    before = json.dumps(original)
    bad = producer.corrupt(original)
    assert json.dumps(original) == before
    if isinstance(bad, bytes):
        with pytest.raises(ValueError):
            json.loads(bad)
        return
    record, reasons = normalize(bad["dataset"], bad["city_id"], bad["observed_at"], bad["values"])
    assert record is None
    assert reasons
