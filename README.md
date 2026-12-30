# Cartolafc reports

<p>
<img alt="Docker" src="https://img.shields.io/badge/docker-%230db7ed.svg?&style=for-the-badge&logo=docker&logoColor=white"/>
<img alt="Apache Airflow" src="https://img.shields.io/badge/apacheairflow-%23017cee.svg?&style=for-the-badge&logo=apache-airflow&logoColor=white"/>
<img alt="Apache Hive" src="https://img.shields.io/badge/apachehive-%23FDEE21.svg?&style=for-the-badge&logo=apache-hive&logoColor=black"/>
<img alt="Apache Superset" src="https://img.shields.io/badge/apachesuperset-%23E21921.svg?&style=for-the-badge&logo=apache-superset&logoColor=white"/>
<img alt="DataHub" src="https://img.shields.io/badge/datahub-%2300A4BD.svg?&style=for-the-badge&logo=datahub&logoColor=white"/>
</p>

<p align="center">
<img alt="Architecture" src="./docs/architecture.jpg"/>
</p>

This project builds a data lake and data warehouse from [Cartola FC](https://cartola.globo.com/) data (a fantasy football game based on the Brazilian national football championship). The stack includes:

| Service | Version | Role |
| --- | --- | --- |
| **Airflow** | 3.4.1 | Schedules and orchestrates ingestion pipelines |
| **Hadoop (HDFS)** | 3.5.0 | Stores bronze, silver, and gold data layers |
| **Hive** | 4.2.1 | SQL engine and warehouse over HDFS |
| **PostgreSQL** | 18 | Airflow metadata database and Hive metastore |
| **DataHub** | 0.8.6 | Metadata catalog and data lineage |
| **Superset** | — | Dashboards and ad-hoc querying |

Data flows through three HDFS layers:

- `bronze/` — files extracted from external sources
- `silver/` — cleaned Parquet tables exposed as Hive external tables (`silver` schema)
- `gold/` — managed Hive tables built via ELT from the silver layer (`gold` schema)

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) v2 (`docker compose`)
- At least 8 GB of free RAM recommended (the DataHub stack is memory-intensive)
- Ports `8020`, `8080`, `8088`, `9002`, `9870`, `10000`, and `10002` available on the host

## How to start

Services are defined in compose files at the project root. Use `quickstart.sh` for convenience, or run `docker compose` directly.

### All services

Starts Airflow, Hadoop, Hive, DataHub, and Superset:

```shell
bash quickstart.sh
```

Equivalent manual command:

```shell
docker compose \
    --file docker-compose.airflow.yaml \
    --file docker-compose.hive.yaml \
    --file docker-compose.datahub.yaml \
    --file docker-compose.superset.yaml \
    up --detach
```

### Operational stack (pipelines only)

Starts Airflow, Hadoop, Hive, and DataHub — without Superset:

```shell
bash quickstart.sh airflow
```

```shell
docker compose \
    --file docker-compose.airflow.yaml \
    --file docker-compose.hive.yaml \
    --file docker-compose.datahub.yaml \
    up --detach
```

### Querying stack (visualization)

Starts Superset, Hadoop, Hive, and DataHub (DataHub is included so Superset metadata can be ingested on startup):

```shell
bash quickstart.sh superset
```

```shell
docker compose \
    --file docker-compose.superset.yaml \
    --file docker-compose.hive.yaml \
    --file docker-compose.datahub.yaml \
    up --detach
```

### Stop all services

```shell
bash quickstart.sh stop
```

On first boot, containers run health checks and one-time setup jobs (Hive table creation, Superset dashboard import, and so on). Allow a few minutes before the web UIs are ready.

### Web interfaces

| Service | URL | Default credentials |
| --- | --- | --- |
| Airflow API server | http://localhost:8080 | `admin` / `admin` |
| DataHub | http://localhost:9002 | — |
| Hadoop NameNode | http://localhost:9870 | — |
| HiveServer2 | http://localhost:10002 | — |
| Superset | http://localhost:8088 | `admin` / `admin` |

Hive can also be queried on port `10000` (JDBC/Beeline).

## Project layout

```
.
├── airflow/          # DAGs, extractors, transformers, requirements.txt, and Airflow image
├── config/           # Hadoop and Hive site configuration
├── datahub/          # MySQL initialization for DataHub
├── docs/             # Architecture diagrams, screenshots, and sample SQL
├── hadoop/           # HDFS namenode/datanode image and setup scripts
├── hive/             # Hive metastore/server image and DDL scripts
├── superset/         # Superset image, dashboards, and lineage ingestion
├── docker-compose.*.yaml
└── quickstart.sh     # Convenience wrapper for compose commands
```

## Airflow pipelines

Airflow 3 runs as an API server, scheduler, and DAG processor. Python packages are pinned in [`airflow/requirements.txt`](./airflow/requirements.txt).

Two DAGs orchestrate ingestion:

| DAG | Schedule | Source | Description |
| --- | --- | --- | --- |
| `cartolafc_history` | `@yearly` (2014–2020) | [caRtola GitHub repo](https://github.com/henriquepgomide/caRtola) | Backfills historical seasons from CSV files |
| `cartolafc_daily` | `@daily` | [Cartola FC REST API](https://api.cartolafc.globo.com) | Ingests current-round match and player data |

Each DAG extracts data to HDFS, transforms it into the silver layer, and loads gold Hive tables. Metadata is published to DataHub at the end of the history pipeline.

<p align="center">
<img alt="Airflow DAG" src="./docs/dag.png"/>
</p>

## Data warehouse schema

The Hive warehouse mirrors the gold HDFS layer. External tables in the `silver` schema point at Parquet files; managed tables in the `gold` schema are populated via ELT. Views in the `superset` schema join gold tables for dashboard consumption.

<p align="center">
<img alt="Database schema" src="./docs/schema.png"/>
</p>

## Dashboards

Two Superset dashboards consume data from the `superset` schema views — one focused on clubs and another on player performance:

<p align="center">
<img alt="Teams dashboard" src="./docs/dashboard-clubes.png"/>
</p>

<p align="center">
<img alt="Players dashboard" src="./docs/dashboard-atletas.png"/>
</p>

Dashboards are imported automatically by the `superset_setup` container on first start.

## Data catalog and lineage

DataHub ingests metadata from Airflow, Hive, and Superset:

<p align="center">
<img alt="Airflow metadata" src="./docs/task-catalog.png"/>
</p>

<p align="center">
<img alt="Data catalog" src="./docs/data-catalog.png"/>
</p>

<p align="center">
<img alt="Data lineage" src="./docs/data-lineage.png"/>
</p>

## Agent knowledge bundle

Warehouse meaning, joins, canonical SQL, and pipeline gotchas live in the OKF bundle at [`knowledge/`](./knowledge/). Start at [`knowledge/index.md`](./knowledge/index.md). Agents working in this repo should follow [`AGENTS.md`](./AGENTS.md).

## Query examples

Sample queries live in [`docs/sql`](./docs/sql/). Below are two common analyses.

**Best lineup by position** (from [`docs/sql/best_lineup.sql`](./docs/sql/best_lineup.sql)) — top-scoring players per position slot across all seasons since 2014:

```sql
SELECT temporada, rodada, clube, jogador, pontos, media, posicao
FROM (
    SELECT
        scouts.temporada, partidas.rodada, clubes.nome AS clube,
        atletas.apelido AS jogador, scouts.pontos, scouts.pontosmedia AS media,
        posicoes.abreviacao AS posicao,
        RANK() OVER (PARTITION BY scouts.posicaoid ORDER BY scouts.pontos DESC) AS scoutsrank
    FROM gold.scouts
    JOIN gold.clubes ON scouts.clubeid = clubes.clubeid
    JOIN gold.partidas ON scouts.partidaid = partidas.partidaid
    JOIN gold.atletas ON scouts.atletaid = atletas.atletaid
    JOIN gold.posicoes ON scouts.posicaoid = posicoes.posicaoid
) ranked_players
WHERE
    (posicao IN ('gol', 'tec') AND scoutsrank = 1) OR
    (posicao IN ('mei', 'ata') AND scoutsrank <= 3) OR
    (posicao IN ('zag', 'lat') AND scoutsrank <= 2);
```

**Best single-round performance per season** (from [`docs/sql/best_players.sql`](./docs/sql/best_players.sql)):

```sql
SELECT temporada, rodada, clube, jogador, pontos, media
FROM (
    SELECT
        scouts.temporada, partidas.rodada, clubes.nome AS clube,
        atletas.apelido AS jogador, scouts.pontos, scouts.pontosmedia AS media,
        RANK() OVER (PARTITION BY scouts.temporada ORDER BY scouts.pontos DESC) AS scoutrank
    FROM gold.scouts
    JOIN gold.clubes ON clubes.clubeid = scouts.clubeid
    JOIN gold.partidas ON partidas.partidaid = scouts.partidaid
    JOIN gold.atletas ON atletas.atletaid = scouts.atletaid
) ranked_scouts
WHERE scoutrank = 1
ORDER BY pontos DESC;
```

Other queries in `docs/sql` cover home/away victories, draws, top players, and row counts per table.
