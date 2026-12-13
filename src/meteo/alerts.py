import operator

from meteo.transform import COLUMNS

RULES = [
    ("gel", "Gel", "temperature_c", "<=", 0),
    ("canicule", "Canicule", "temperature_c", ">=", 35),
    ("vent_violent", "Vent violent", "wind_gusts_kmh", ">=", 70),
    ("fortes_pluies", "Fortes pluies", "precipitation_mm", ">=", 10),
    ("air_degrade", "Air dégradé", "european_aqi", ">=", 60),
]

COMPARISONS = {"<=": operator.le, ">=": operator.ge}

DATASET_OF = {column: dataset for dataset, columns in COLUMNS.items() for column in columns}


def evaluate(latest):
    active = []
    for code, label, column, comparison, threshold in RULES:
        value = latest.get(column)
        if value in (None, ""):
            continue
        value = float(value)
        if COMPARISONS[comparison](value, threshold):
            active.append({
                "code": code,
                "label": label,
                "value": value,
                "threshold": threshold,
                "observed_at": latest.get(f"{DATASET_OF[column]}_observed_at"),
            })
    return active
