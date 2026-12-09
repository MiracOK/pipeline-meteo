CREATE TABLE IF NOT EXISTS city (
    city_id    TEXT             PRIMARY KEY CHECK (city_id ~ '^[a-z0-9_-]+$'),
    name       TEXT             NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude  DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    UNIQUE (latitude, longitude)
);

CREATE TABLE IF NOT EXISTS weather_measurement (
    city_id                TEXT        NOT NULL REFERENCES city (city_id),
    observed_at            TIMESTAMPTZ NOT NULL,
    temperature_c          REAL        CHECK (temperature_c BETWEEN -80 AND 60),
    apparent_temperature_c REAL        CHECK (apparent_temperature_c BETWEEN -100 AND 70),
    relative_humidity_pct  REAL        CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm       REAL        CHECK (precipitation_mm BETWEEN 0 AND 500),
    wind_speed_kmh         REAL        CHECK (wind_speed_kmh BETWEEN 0 AND 400),
    wind_gusts_kmh         REAL        CHECK (wind_gusts_kmh BETWEEN 0 AND 500),
    wind_direction_deg     REAL        CHECK (wind_direction_deg BETWEEN 0 AND 360),
    pressure_hpa           REAL        CHECK (pressure_hpa BETWEEN 850 AND 1100),
    cloud_cover_pct        REAL        CHECK (cloud_cover_pct BETWEEN 0 AND 100),
    weather_code           SMALLINT    CHECK (weather_code BETWEEN 0 AND 99),
    source                 TEXT        NOT NULL CHECK (source IN ('batch', 'stream', 'replay')),
    ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city_id, observed_at),
    CHECK (num_nonnulls(temperature_c, relative_humidity_pct, precipitation_mm,
                        wind_speed_kmh, pressure_hpa) > 0)
);

CREATE TABLE IF NOT EXISTS air_quality_measurement (
    city_id               TEXT        NOT NULL REFERENCES city (city_id),
    observed_at           TIMESTAMPTZ NOT NULL,
    pm10_ugm3             REAL        CHECK (pm10_ugm3 BETWEEN 0 AND 2000),
    pm2_5_ugm3            REAL        CHECK (pm2_5_ugm3 BETWEEN 0 AND 2000),
    nitrogen_dioxide_ugm3 REAL        CHECK (nitrogen_dioxide_ugm3 BETWEEN 0 AND 2000),
    ozone_ugm3            REAL        CHECK (ozone_ugm3 BETWEEN 0 AND 1000),
    european_aqi          SMALLINT    CHECK (european_aqi BETWEEN 0 AND 500),
    source                TEXT        NOT NULL CHECK (source IN ('batch', 'stream', 'replay')),
    ingested_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city_id, observed_at),
    CHECK (num_nonnulls(pm10_ugm3, pm2_5_ugm3, nitrogen_dioxide_ugm3,
                        ozone_ugm3, european_aqi) > 0)
);

CREATE INDEX IF NOT EXISTS idx_weather_observed_at ON weather_measurement (observed_at);
CREATE INDEX IF NOT EXISTS idx_air_quality_observed_at ON air_quality_measurement (observed_at);

-- Pas de clé étrangère sur city_id : la ville d'un rejet peut être inconnue.
CREATE TABLE IF NOT EXISTS rejected_record (
    reject_id    BIGSERIAL   PRIMARY KEY,
    pipeline     TEXT        NOT NULL CHECK (pipeline IN ('batch', 'stream')),
    dataset      TEXT        CHECK (dataset IN ('weather', 'air_quality')),
    city_id      TEXT,
    observed_at  TIMESTAMPTZ,
    reason       TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    payload_hash TEXT        GENERATED ALWAYS AS (md5(payload::text)) STORED,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (pipeline, payload_hash, reason)
);

CREATE INDEX IF NOT EXISTS idx_rejected_at ON rejected_record (rejected_at DESC);

CREATE TABLE IF NOT EXISTS batch_checkpoint (
    dataset          TEXT        NOT NULL CHECK (dataset IN ('weather', 'air_quality')),
    city_id          TEXT        NOT NULL REFERENCES city (city_id),
    last_observed_at TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, city_id)
);

CREATE TABLE IF NOT EXISTS batch_run (
    run_id         BIGSERIAL   PRIMARY KEY,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,
    status         TEXT        NOT NULL DEFAULT 'running'
                               CHECK (status IN ('running', 'success', 'failed')),
    rows_read      INTEGER     NOT NULL DEFAULT 0 CHECK (rows_read >= 0),
    rows_inserted  INTEGER     NOT NULL DEFAULT 0 CHECK (rows_inserted >= 0),
    rows_updated   INTEGER     NOT NULL DEFAULT 0 CHECK (rows_updated >= 0),
    rows_unchanged INTEGER     NOT NULL DEFAULT 0 CHECK (rows_unchanged >= 0),
    rows_rejected  INTEGER     NOT NULL DEFAULT 0 CHECK (rows_rejected >= 0)
);
