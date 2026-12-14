# Pipeline météo : lots, flux et restitution

Projet final du module *Bases de Données Relationnelles et NoSQL* (M1 IASI).

La météo et la qualité de l'air de huit villes françaises sont récupérées auprès
d'Open-Meteo, chargées par lots (historique), diffusées en continu dans Kafka,
stockées dans PostgreSQL et Redis, puis affichées dans un tableau de bord Streamlit
et exposées par une API FastAPI.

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
    PG --> API[FastAPI]
    RD --> API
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

La table `batch_run` journalise chaque exécution du batch (lignes lues, insérées, mises à jour, inchangées, rejetées).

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
recalculable depuis PostgreSQL, sauf les compteurs `meteo:stats` (des livraisons)
et le heartbeat du consommateur.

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

## Lancer le projet

Il faut seulement Docker (avec Docker Compose). Aucune installation Python n'est
nécessaire.

```bash
cp .env.example .env        # puis changer POSTGRES_PASSWORD
docker compose up --build
```

Au démarrage :

1. PostgreSQL crée le schéma (`sql/init.sql`) ;
2. le service `batch` télécharge l'historique (35 jours) dans `data/raw/`, le
   charge dans PostgreSQL puis s'arrête ; sans réseau, il charge la couche brute
   déjà présente ou, à défaut, l'échantillon `data/sample/` ;
3. une fois le batch terminé, le producteur rejoue l'historique en simulation
   dans Kafka, et le consommateur alimente PostgreSQL et Redis ;
4. le tableau de bord et l'API démarrent.

Adresses :

- tableau de bord : http://localhost:8501
- API : http://localhost:8000/docs

Pour interroger la vraie API toutes les 15 minutes au lieu de la simulation,
mettre `PRODUCER_MODE=live` dans `.env` puis `docker compose up -d producer`.

Commandes utiles :

```bash
# relancer le batch (incrémental : seules les nouvelles heures sont insérées)
docker compose run --rm batch

# recharger toute la couche brute : tout doit ressortir "inchangées", donc aucun doublon
docker compose run --rm batch python -m meteo.batch --full

# lire les messages rejetés
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic meteo.rejects --from-beginning --max-messages 5

# reconstruire Redis depuis PostgreSQL
docker compose run --rm batch python -m meteo.rebuild_redis

# lancer les tests (aucun service nécessaire)
docker compose run --rm --no-deps -v ./tests:/app/tests -v ./pyproject.toml:/app/pyproject.toml batch sh -c "pip install -q pytest==9.2.0 && pytest -q"

# arrêter, puis tout effacer (bases et Redis)
docker compose down
docker compose down -v
```

Sous Git Bash, préfixer les commandes qui contiennent un chemin `/app/...` ou
`/opt/...` par `MSYS_NO_PATHCONV=1`, sinon Git Bash le transforme en chemin
Windows. Hors Docker, les tests se lancent aussi avec
`pip install -r requirements-dev.txt` puis `pytest`.

La couche brute `data/raw/` reste sur le disque après `down -v` ; on peut la
supprimer à la main pour repartir de zéro.

## Arborescence

```text
.
├── docker-compose.yml        services, healthchecks et dépendances
├── Dockerfile                image Python commune à tous les services
├── .env.example              variables à copier dans .env
├── requirements.txt          dépendances (requirements-dev.txt : + pytest)
├── pyproject.toml            configuration de pytest
├── sql/init.sql              schéma PostgreSQL
├── data/
│   ├── raw/                  couche brute JSON Lines (non versionnée)
│   └── sample/               7 jours réels pour travailler sans réseau
├── src/meteo/
│   ├── config.py             configuration (variables d'environnement)
│   ├── cities.json           référentiel des villes
│   ├── http_client.py        appels HTTP avec délai maximal et nouvelles tentatives
│   ├── openmeteo.py          requêtes Open-Meteo
│   ├── transform.py          validation, conversions d'unités, déduplication
│   ├── db.py                 upserts, rejets, checkpoints, journal du batch
│   ├── redis_store.py        indicateurs temps réel dans Redis
│   ├── alerts.py             règles d'alerte
│   ├── rebuild_redis.py      reconstruction de Redis depuis PostgreSQL
│   ├── kafka_utils.py        producteur, consommateur et topics Kafka
│   ├── batch/                extraction, chargement et point d'entrée du batch
│   ├── stream/               producteur et consommateur
│   ├── dashboard/            tableau de bord Streamlit (accueil et 3 pages)
│   └── api/                  API FastAPI
└── tests/                    tests unitaires pytest
```

## Doublons et reprises après panne

Côté lots :

- chaque mesure est écrite avec `INSERT ... ON CONFLICT (city_id, observed_at)
  DO UPDATE ... WHERE (...) IS DISTINCT FROM (...)` : une mesure déjà présente
  avec les mêmes valeurs n'est pas réécrite (`inchangées`), une valeur corrigée
  par l'API est mise à jour, et il ne peut pas y avoir de doublon ;
- `batch_checkpoint` garde la dernière heure chargée par ville et par jeu de
  données : l'extraction reprend à cette date et le chargement ignore ce qui est
  plus ancien. `--full` ignore les checkpoints et recharge tout, ce qui montre
  que tout est `inchangées` ;
- les rejets ne s'empilent pas d'une relance à l'autre grâce à l'unicité
  `(pipeline, payload_hash, reason)` ;
- chaque fichier est chargé dans une seule transaction : si le batch plante au
  milieu d'un fichier, rien de ce fichier n'est gardé et le checkpoint n'avance
  pas.

Côté flux :

- la livraison est « au moins une fois » : l'auto-commit Kafka est désactivé et
  l'offset n'est validé qu'après l'écriture dans PostgreSQL et Redis ;
- si le consommateur s'arrête entre l'écriture et la validation de l'offset, le
  message est relu au redémarrage : `ON CONFLICT` évite le doublon en base, et le
  script Lua de Redis ignore une mesure plus ancienne que celle déjà stockée (une
  mesure identique réécrit les mêmes valeurs) ;
- si PostgreSQL ou Redis tombe, le consommateur ne valide pas l'offset, revient
  sur le message (`seek`) et réessaie après une pause : pas de perte ;
- les HyperLogLog `meteo:distinct:*` sont idempotents (ajouter deux fois la même
  clé ne change rien) ; les compteurs `meteo:stats` ne le sont pas, car ils
  comptent des livraisons ;
- Redis peut être reconstruit à tout moment depuis PostgreSQL
  (`python -m meteo.rebuild_redis`), sans toucher aux compteurs ;
- la clé Kafka est `city_id` : toutes les mesures d'une ville passent par la même
  partition et sont lues dans l'ordre ;
- un message illisible ou invalide est publié dans `meteo.rejects` et enregistré
  dans `rejected_record` (pipeline `stream`), puis son offset est validé : le
  consommateur ne s'arrête jamais sur un mauvais message.

## Mode simulation

C'est le mode par défaut (`PRODUCER_MODE=simulation`). Le producteur rejoue la
couche brute `data/raw/`, ou l'échantillon `data/sample/` (7 jours réels, du 5 au
11 décembre 2026) s'il n'y a pas eu d'extraction, donc sans réseau. Les mesures
sont envoyées dans l'ordre chronologique avec `source = "replay"`, en boucle.

Réglages dans `.env` :

- `SIMULATION_RATE` : messages par seconde (20 par défaut) ;
- `SIMULATION_INVALID_RATIO` : proportion de messages invalides injectés (0.03).

Messages invalides injectés :

- valeur hors bornes (9999 sur la première variable) ;
- ville inconnue (`atlantis`) ;
- horodatage illisible (`"hier soir"`) ;
- valeur non numérique (`"beaucoup"`) ;
- JSON tronqué.

Les mesures rejouées ont les mêmes valeurs que celles chargées par le batch :
en base, elles ressortent donc `inchangées` et gardent la source `batch`. Après
le premier passage, les mesures rejouées sont plus anciennes que celles déjà dans
Redis : les dernières valeurs et les classements ne bougent plus, seuls les
compteurs continuent.

## Bonus réalisés

- deuxième API : la qualité de l'air (Open-Meteo Air Quality) en plus de la météo ;
- alertes (gel, canicule, vent violent, fortes pluies, air dégradé) calculées dans
  Redis et affichées dans le tableau de bord ;
- API FastAPI (`/health`, `/cities`, `/cities/{ville}/latest`,
  `/cities/{ville}/history`, `/rankings/{nom}`, `/alerts`, `/rejects`) ;
- tests unitaires pytest (validation, client HTTP, alertes, messages du producteur) ;
- orchestration par `depends_on` et healthchecks : le producteur attend la fin du
  batch, les services attendent que Kafka, PostgreSQL et Redis soient prêts.

## Répartition du travail

- Mirac : cadrage et modélisation (README, schéma SQL), compose de base,
  configuration, client HTTP, extraction vers la couche brute, nettoyage et
  validation, accès PostgreSQL, indicateurs Redis, mode simulation et
  échantillon, services producteur et consommateur.
- Yanis : chargement incrémental, Dockerfile et service batch, producteur Kafka,
  consommateur idempotent, topic de rejets, alertes, tableau de bord Streamlit,
  API FastAPI, tests, reconstruction de Redis, README final.

## Utilisation de l'IA

Nous avons utilisé Claude (Anthropic) comme assistant : aide à la conception,
génération d'une partie du code et des tests, relecture et rédaction de la
documentation. Tout le code a été relu, testé dans Docker, et nous sommes
capables de l'expliquer.
