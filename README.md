# Pipeline météo : lots, flux et restitution

Projet final du module *Bases de Données Relationnelles et NoSQL* (M1 IASI).

La météo et la qualité de l'air de huit villes françaises sont récupérées auprès
d'Open-Meteo, chargées par lots (historique), diffusées en continu dans Kafka,
stockées dans PostgreSQL et Redis, puis affichées dans un tableau de bord Streamlit.

```mermaid
flowchart LR
    A[API Open-Meteo<br/>historique] -->|lots idempotents,<br/>incrémentaux| R[(Couche brute<br/>JSON Lines)]
    R --> PG[(PostgreSQL)]
    B[API Open-Meteo<br/>toutes les 15 min] --> P[Producteur] -->|clé = ville| K{{Kafka<br/>meteo.measurements}}
    K --> C[Consommateur]
    C --> PG
    C --> RD[(Redis)]
    C -.->|messages invalides| KR{{Kafka<br/>meteo.rejects}}
    PG --> S[Streamlit]
    RD --> S
```

## Cadrage

### API choisie

| | Météo | Qualité de l'air (deuxième API) |
|---|---|---|
| API | Open-Meteo Forecast | Open-Meteo Air Quality |
| URL | `https://api.open-meteo.com/v1/forecast` | `https://air-quality-api.open-meteo.com/v1/air-quality` |
| Mesures | température, ressenti, humidité, précipitations, vent (vitesse, rafales, direction), pression au niveau de la mer, nébulosité, code météo WMO | PM10, PM2.5, NO₂, O₃, indice européen de qualité de l'air (EAQI) |
| Historique | `hourly` avec `start_date` / `end_date`, jusqu'à 92 jours en arrière | idem (modèle CAMS) |
| Temps réel | bloc `current`, résolution **15 min** (`interval: 900`) | bloc `current`, résolution **1 h** (`interval: 3600`) |

**Fréquence réelle de mise à jour.** Les conditions actuelles sont publiées au
quart d'heure, mais les modèles météo sous-jacents ne sont recalculés que toutes
les 1 à 6 heures selon le modèle : deux appels successifs peuvent renvoyer la
même valeur. La qualité de l'air est horaire et ses prévisions CAMS sont
recalculées environ une fois par jour. Le producteur interroge donc l'API toutes
les 15 minutes (`POLL_INTERVAL_SECONDS=900`) ; le mode simulation fournit un
flux régulier indépendamment de cette fréquence.

**Limites.** Gratuit, sans clé, pour un usage non commercial : 600 appels par
minute, 5 000 par heure, 10 000 par jour. Une seule requête interroge toutes les
villes (coordonnées séparées par des virgules) : en mode réel, le flux consomme
2 appels toutes les 15 minutes, soit 192 par jour. Les données sont sous licence
CC BY 4.0. Elles décrivent des points géographiques : **aucune donnée personnelle**.

### Villes suivies

Paris, Lyon, Marseille, Toulouse, Lille, Bordeaux, Strasbourg et Brest. Le
référentiel (identifiant, nom, coordonnées) est dans `src/meteo/cities.json`.

### Clé naturelle

Une mesure est identifiée par **`(city_id, observed_at)`** : la ville (le point
de grille Open-Meteo correspondant à ses coordonnées) et l'horodatage UTC de la
mesure, en ISO 8601. La même clé sert aux deux jeux de données, chacun dans sa
table. L'historique (horaire) et le flux (au quart d'heure) écrivent dans la même
table : une mesure de 14 h 00 reçue par les deux chemins n'existe qu'une fois.

### Schéma PostgreSQL

Script complet : [`sql/init.sql`](sql/init.sql), exécuté au premier démarrage
du conteneur.

```sql
CREATE TABLE city (
    city_id    TEXT PRIMARY KEY CHECK (city_id ~ '^[a-z0-9_-]+$'),
    name       TEXT NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude  DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    UNIQUE (latitude, longitude)
);

CREATE TABLE weather_measurement (
    city_id                TEXT        NOT NULL REFERENCES city (city_id),
    observed_at            TIMESTAMPTZ NOT NULL,
    temperature_c          REAL CHECK (temperature_c BETWEEN -80 AND 60),
    apparent_temperature_c REAL CHECK (apparent_temperature_c BETWEEN -100 AND 70),
    relative_humidity_pct  REAL CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm       REAL CHECK (precipitation_mm BETWEEN 0 AND 500),
    wind_speed_kmh         REAL CHECK (wind_speed_kmh BETWEEN 0 AND 400),
    wind_gusts_kmh         REAL CHECK (wind_gusts_kmh BETWEEN 0 AND 500),
    wind_direction_deg     REAL CHECK (wind_direction_deg BETWEEN 0 AND 360),
    pressure_hpa           REAL CHECK (pressure_hpa BETWEEN 850 AND 1100),
    cloud_cover_pct        REAL CHECK (cloud_cover_pct BETWEEN 0 AND 100),
    weather_code           SMALLINT CHECK (weather_code BETWEEN 0 AND 99),
    source                 TEXT NOT NULL CHECK (source IN ('batch', 'stream', 'replay')),
    ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city_id, observed_at),
    CHECK (num_nonnulls(temperature_c, relative_humidity_pct, precipitation_mm,
                        wind_speed_kmh, pressure_hpa) > 0)
);

CREATE TABLE air_quality_measurement (
    city_id               TEXT        NOT NULL REFERENCES city (city_id),
    observed_at           TIMESTAMPTZ NOT NULL,
    pm10_ugm3             REAL CHECK (pm10_ugm3 BETWEEN 0 AND 2000),
    pm2_5_ugm3            REAL CHECK (pm2_5_ugm3 BETWEEN 0 AND 2000),
    nitrogen_dioxide_ugm3 REAL CHECK (nitrogen_dioxide_ugm3 BETWEEN 0 AND 2000),
    ozone_ugm3            REAL CHECK (ozone_ugm3 BETWEEN 0 AND 1000),
    european_aqi          SMALLINT CHECK (european_aqi BETWEEN 0 AND 500),
    source                TEXT NOT NULL CHECK (source IN ('batch', 'stream', 'replay')),
    ingested_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city_id, observed_at),
    CHECK (num_nonnulls(pm10_ugm3, pm2_5_ugm3, nitrogen_dioxide_ugm3,
                        ozone_ugm3, european_aqi) > 0)
);

CREATE TABLE rejected_record (
    reject_id    BIGSERIAL PRIMARY KEY,
    pipeline     TEXT NOT NULL CHECK (pipeline IN ('batch', 'stream')),
    dataset      TEXT CHECK (dataset IN ('weather', 'air_quality')),
    city_id      TEXT,
    observed_at  TIMESTAMPTZ,
    reason       TEXT NOT NULL,
    payload      JSONB NOT NULL,
    payload_hash TEXT GENERATED ALWAYS AS (md5(payload::text)) STORED,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (pipeline, payload_hash, reason)
);

CREATE TABLE batch_checkpoint (
    dataset          TEXT NOT NULL CHECK (dataset IN ('weather', 'air_quality')),
    city_id          TEXT NOT NULL REFERENCES city (city_id),
    last_observed_at TIMESTAMPTZ NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset, city_id)
);
```

La table `batch_run` journalise chaque exécution du batch (lignes lues, insérées, mises à jour, rejetées).

Choix principaux :

- la clé primaire composite porte la clé naturelle : c'est elle qui rend
  `INSERT ... ON CONFLICT` idempotent ;
- les contraintes `CHECK` sont un second filet derrière la validation Python :
  une valeur physiquement impossible ne peut pas entrer en base ;
- `batch_checkpoint` mémorise le dernier horodatage chargé par lot, séparément
  du flux : le flux écrit des mesures récentes, et un `MAX(observed_at)` sur la
  table ferait sauter au batch les jours non encore chargés ;
- `rejected_record` garde l'enregistrement d'origine (`JSONB`) et la raison du
  rejet ; l'unicité sur l'empreinte évite d'empiler les mêmes rejets à chaque
  relance.

### Structures Redis

Redis ne garde que l'état « du moment » ; tout ce qui y est stocké est
recalculable depuis PostgreSQL.

| Clé | Type | Contenu | Idempotent ? |
|---|---|---|---|
| `meteo:latest:<ville>` | Hash | dernière mesure météo + air de la ville | oui : mise à jour seulement si l'horodatage reçu est plus récent (script Lua) |
| `meteo:rank:temperature`, `meteo:rank:wind`, `meteo:rank:aqi` | Sorted set | classement des villes sur leur dernière valeur | oui : `ZADD` remplace le score |
| `meteo:distinct:<ville>` | HyperLogLog | clés naturelles déjà vues : nombre de mesures distinctes | oui : ajouter deux fois la même clé ne change rien |
| `meteo:stats` | Hash | compteurs de messages traités / rejetés | non : compte des livraisons (une relivraison est recomptée) |
| `meteo:alerts:active` | Hash | alertes en cours par ville (JSON) | oui : recalculées à partir de la dernière valeur |
| `meteo:alerts:log` | Sorted set | historique des alertes, score = horodatage | oui : le membre contient la clé naturelle |
| `meteo:consumer:heartbeat` | String | date du dernier message traité | oui |

### Clé Kafka

Topic `meteo.measurements` (3 partitions), clé du message = **`city_id`** : Kafka
ne garantit l'ordre qu'au sein d'une partition, et la clé envoie toutes les
mesures d'une ville dans la même partition, donc elles sont consommées dans
l'ordre chronologique (l'ordre entre villes différentes n'a pas d'importance).
Les messages invalides partent dans `meteo.rejects`.
