import pytest

from meteo.alerts import RULES, evaluate

OBSERVED = {"weather_observed_at": "2026-12-11T10:00:00+00:00", "air_quality_observed_at": "2026-12-11T10:00:00+00:00"}


def codes(latest):
    return {alert["code"] for alert in evaluate({**OBSERVED, **latest})}


@pytest.mark.parametrize("code, label, column, comparison, threshold", RULES)
def test_rule_triggers_at_threshold(code, label, column, comparison, threshold):
    assert code in codes({column: str(threshold)})


@pytest.mark.parametrize("code, label, column, comparison, threshold", RULES)
def test_rule_does_not_trigger_before_threshold(code, label, column, comparison, threshold):
    value = threshold + 0.1 if comparison == "<=" else threshold - 0.1
    assert code not in codes({column: str(value)})


def test_alert_content():
    [alert] = evaluate({**OBSERVED, "european_aqi": "75"})
    assert alert == {"code": "air_degrade", "label": "Air dégradé", "value": 75.0, "threshold": 60,
                     "observed_at": "2026-12-11T10:00:00+00:00"}


def test_missing_values_raise_no_alert():
    assert evaluate({"temperature_c": "", "european_aqi": ""}) == []
