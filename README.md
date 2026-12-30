# Cartolafc reports

<p>
<img alt="Docker" src="https://img.shields.io/badge/docker-%230db7ed.svg?&style=for-the-badge&logo=docker&logoColor=white"/>
<img alt="Apache Airflow" src="https://img.shields.io/badge/apacheairflow-%23017cee.svg?&style=for-the-badge&logo=apache-airflow&logoColor=white"/>
<img alt="Apache Hive" src="https://img.shields.io/badge/apachehive-%23FDEE21.svg?&style=for-the-badge&logo=apache-hive&logoColor=black"/>
<img alt="Apache Superset" src="https://img.shields.io/badge/apachesuperset-%23E21921.svg?&style=for-the-badge&logo=apache-superset&logoColor=white"/>
<img alt="DataHub" src="https://img.shields.io/badge/datahub-%2300A4BD.svg?&style=for-the-badge&logo=datahub&logoColor=white"/>
</p>

```mermaid
flowchart LR
    subgraph sources["Data sources"]
        direction TB
        api["Cartola FC REST API"]
        github["caRtola GitHub CSVs"]
    end

    airflow["Apache Airflow<br/>Orchestrator"]

    subgraph lake["Data lake — HDFS"]
        direction TB
        bronze["Bronze layer<br/>extracted files"]
        silverHdfs["Silver layer<br/>cleaned Parquet"]
        bronze --> silverHdfs
    end

    subgraph warehouse["Data warehouse — Hive"]
        direction TB
        silverHive["Silver schema<br/>external tables"]
        goldHive["Gold schema<br/>managed tables on HDFS"]
        supersetViews["Superset schema<br/>dashboard views"]
        silverHive --> goldHive --> supersetViews
    end

    superset["Apache Superset<br/>Visualization"]
    datahub["DataHub<br/>Metadata platform"]

    api --> airflow
    github --> airflow
    airflow --> bronze
    silverHdfs --> silverHive
    supersetViews --> superset
    airflow -.-> datahub
    goldHive -.-> datahub
    superset -.-> datahub
```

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
- GNU Make and `curl`
- At least 8 GB of free RAM recommended (the DataHub stack is memory-intensive)
- Ports `8020`, `8080`, `8088`, `9002`, `9870`, `10000`, and `10002` available on the host

## How to start

Services are defined in compose files at the project root. Use the Makefile for convenience: it downloads the Hadoop and Hive archives into `.dist/` once, then builds and starts the stack.

### All services

Starts Airflow, Hadoop, Hive, DataHub, and Superset:

```shell
make
```

`make help` lists the other targets, including `make download` and `make build`.

### Operational stack (pipelines only)

Starts Airflow, Hadoop, Hive, and DataHub — without Superset:

```shell
make airflow
```

### Querying stack (visualization)

Starts Superset, Hadoop, Hive, and DataHub (DataHub is included so Superset metadata can be ingested on startup):

```shell
make superset
```

### Stop all services

```shell
make stop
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
├── docs/             # Sample SQL queries
├── hadoop/           # HDFS namenode/datanode image and setup scripts
├── hive/             # Hive metastore/server image and DDL scripts
├── superset/         # Superset image, dashboards, and lineage ingestion
├── docker-compose.*.yaml
└── Makefile          # Download archives, build images, and start services
```

## Airflow pipelines

Airflow 3 runs as an API server, scheduler, and DAG processor. Python packages are pinned in [`airflow/requirements.txt`](./airflow/requirements.txt).

Two DAGs orchestrate ingestion:

| DAG | Schedule | Source | Description |
| --- | --- | --- | --- |
| `cartolafc_history` | `@yearly` (2014–2020) | [caRtola GitHub repo](https://github.com/henriquepgomide/caRtola) | Backfills historical seasons from CSV files |
| `cartolafc_daily` | `@daily` | [Cartola FC REST API](https://api.cartolafc.globo.com) | Ingests current-round match and player data |

Each DAG extracts data to HDFS and transforms it into the silver layer. The history DAG also loads gold Hive tables and publishes metadata to DataHub.

```mermaid
flowchart LR
    subgraph history["cartolafc_history"]
        subgraph extract["extract"]
            extractDynamic["extract_dynamic"]
            extractStatic["extract_static"]
        end

        subgraph transformAtletas["transform_atletas"]
            transformAtletasTask["transform_atletas"] --> upsertHiveAtletas["upsert_hive_atletas"]
        end

        subgraph transformClubes["transform_clubes"]
            transformClubesTask["transform_clubes"] --> updateHiveClubes["update_hive_clubes"]
        end

        subgraph transformPartidas["transform_partidas"]
            transformPartidasTask["transform_partidas"] --> updateHivePartidas["update_hive_partidas"]
        end

        subgraph transformPosicoes["transform_posicoes"]
            transformPosicoesTask["transform_posicoes"] --> updateHivePosicoes["update_hive_posicoes"]
        end

        subgraph transformScouts["transform_scouts"]
            transformScoutsTask["transform_scouts"] --> updateHiveScouts["update_hive_scouts"]
        end

        updateDatahub["update_datahub_schema"]

        extractDynamic --> transformAtletas
        extractStatic --> transformAtletas
        extractDynamic --> transformClubes
        extractStatic --> transformClubes
        extractDynamic --> transformPartidas
        extractStatic --> transformPartidas
        extractDynamic --> transformPosicoes
        extractStatic --> transformPosicoes
        extractDynamic --> transformScouts
        extractStatic --> transformScouts

        upsertHiveAtletas --> updateDatahub
        updateHiveClubes --> updateDatahub
        updateHivePartidas --> updateDatahub
        updateHivePosicoes --> updateDatahub
        updateHiveScouts --> updateDatahub
    end
```

```mermaid
flowchart LR
    subgraph daily["cartolafc_daily"]
        apiExtraction["api_extraction"]
        apiExtraction --> transformAtletasDaily["transform_atletas"]
        apiExtraction --> transformClubesDaily["transform_clubes"]
        apiExtraction --> transformPartidasDaily["transform_partidas"]
        apiExtraction --> transformPosicoesDaily["transform_posicoes"]
        apiExtraction --> transformScoutsDaily["transform_scouts"]
    end
```

## Data warehouse schema

The Hive warehouse mirrors the gold HDFS layer. External tables in the `silver` schema point at Parquet files; managed tables in the `gold` schema are populated via ELT. Views in the `superset` schema join gold tables for dashboard consumption.

```mermaid
erDiagram
    clubes ||--o{ partidas : clubeMandanteID
    clubes ||--o{ partidas : clubeVisitanteID
    clubes ||--o{ scouts : clubeID
    atletas ||--o{ scouts : atletaID
    posicoes ||--o{ scouts : posicaoID
    partidas ||--o{ scouts : partidaID

    atletas {
        int atletaID
        string apelido
        int temporada
    }

    clubes {
        int clubeID
        string nome
        string abreviacao
    }

    partidas {
        string partidaID
        int clubeMandanteID
        int clubeVisitanteID
        int mandantePlacar
        int visitantePlacar
        int rodada
        string resultado
        int temporada
    }

    posicoes {
        int posicaoID
        string nome
        string abreviacao
    }

    scouts {
        string partidaID
        int clubeID
        int atletaID
        int posicaoID
        float pontos
        float pontosMedia
        float preco
        float precoVariacao
        float FS
        float PE
        float A
        float FT
        float FD
        float FF
        float G
        float I
        float PP
        float RB
        float FC
        float GC
        float CA
        float CV
        float SG
        float DD
        float DP
        float GS
        int temporada
    }
```

```mermaid
flowchart LR
    goldPartidas["gold.partidas"] --> partidasFull["superset.partidas_full"]
    goldClubes["gold.clubes"] --> partidasFull
    goldScouts["gold.scouts"] --> scoutsFull["superset.scouts_full"]
    goldPartidas --> scoutsFull
    goldClubes --> scoutsFull
    goldAtletas["gold.atletas"] --> scoutsFull
    goldPosicoes["gold.posicoes"] --> scoutsFull
    partidasFull --> dashClubes["CartolaFC - Clubes"]
    scoutsFull --> dashAtletas["CartolaFC - Atletas"]
```

## Dashboards

Two Superset dashboards consume data from the `superset` schema views — one focused on clubs and another on player performance.

```mermaid
flowchart TB
    subgraph clubesDash["CartolaFC - Clubes"]
        filtroPartidaClubes["Filtrar por partida<br/>temporada, rodada"]
        filtroClube["Filtrar por clube<br/>mandante, visitante"]
        totalClubes["Total de clubes"]
        totalPartidas["Total de partidas"]
        desempenhoGeral["Desempenho geral<br/>Casa / Empate / Visitante"]
        campeonato["Campeonato Brasileiro Série A"]
        melhoresMandantes["Melhores mandantes<br/>vitórias / empates / derrotas"]
        melhoresVisitantes["Melhores visitantes<br/>vitórias / empates / derrotas"]
        filtroPartidaClubes ~~~ filtroClube
        filtroClube ~~~ totalClubes
        totalClubes ~~~ totalPartidas
        totalPartidas ~~~ desempenhoGeral
        desempenhoGeral ~~~ campeonato
        campeonato ~~~ melhoresMandantes
        melhoresMandantes ~~~ melhoresVisitantes
    end
```

```mermaid
flowchart TB
    subgraph atletasDash["CartolaFC - Atletas"]
        filtroPartidaAtletas["Filtrar por partida<br/>temporada, rodada"]
        filtroJogador["Filtrar por jogador<br/>clube, jogador"]
        totalScouts["Total de scouts"]
        totalJogadores["Total de jogadores"]
        melhorPontuacao["Melhor pontuação"]
        maiorValorizacao["Maior valorização"]
        desempenhoJogadores["Desempenho dos jogadores em cada partida"]
        filtroPartidaAtletas ~~~ filtroJogador
        filtroJogador ~~~ totalScouts
        totalScouts ~~~ totalJogadores
        totalJogadores ~~~ melhorPontuacao
        melhorPontuacao ~~~ maiorValorizacao
        maiorValorizacao ~~~ desempenhoJogadores
    end
```

Dashboards are imported automatically by the `superset_setup` container on first start.

## Data catalog and lineage

DataHub ingests metadata from Airflow, Hive, and Superset.

```mermaid
flowchart TB
    subgraph catalog["cartolafc_history · Data Pipeline · Airflow · Hive · HDFS · DataHub"]
        extractDynamicCat["extract.extract_dynamic"]
        extractStaticCat["extract.extract_static"]
        transformAtletasCat["transform_atletas.transform_atletas"]
        upsertAtletasCat["transform_atletas.upsert_hive_atletas"]
        transformClubesCat["transform_clubes.transform_clubes"]
        updateClubesCat["transform_clubes.update_hive_clubes"]
        transformPartidasCat["transform_partidas.transform_partidas"]
        updatePartidasCat["transform_partidas.update_hive_partidas"]
        transformPosicoesCat["transform_posicoes.transform_posicoes"]
        updatePosicoesCat["transform_posicoes.update_hive_posicoes"]
        transformScoutsCat["transform_scouts.transform_scouts"]
        updateScoutsCat["transform_scouts.update_hive_scouts"]
        updateDatahubCat["update_datahub_schema"]
        extractDynamicCat ~~~ extractStaticCat
        extractStaticCat ~~~ transformAtletasCat
        transformAtletasCat ~~~ upsertAtletasCat
        upsertAtletasCat ~~~ transformClubesCat
        transformClubesCat ~~~ updateClubesCat
        updateClubesCat ~~~ transformPartidasCat
        transformPartidasCat ~~~ updatePartidasCat
        updatePartidasCat ~~~ transformPosicoesCat
        transformPosicoesCat ~~~ updatePosicoesCat
        updatePosicoesCat ~~~ transformScoutsCat
        transformScoutsCat ~~~ updateScoutsCat
        updateScoutsCat ~~~ updateDatahubCat
    end
```

```mermaid
erDiagram
    gold_scouts {
        float A "Assistências"
        int atletaID "ID do atleta"
        float CA "Cartões Amarelos"
        int clubeID "ID do clube do atleta"
        float CV "Cartões Vermelhos"
        float DD "Defesas difíceis"
        float DP "Defesa de pênaltis"
        float FC "Faltas cometidas"
        float FD "Finalizações defendidas"
        float FF "Finalizações para fora"
        float FS "Faltas sofridas"
        float FT "Finalizações na trave"
        float G "Gols"
        float GC "Gols contras"
        float GS "Gols sofridos"
        float I "Impedimentos"
        string partidaID "UUID da partida"
        float PE "Passes errados"
        float pontos "Pontuação do atleta nesta rodada"
        float pontosMedia "Média de pontos até esta rodada"
        int posicaoID "ID da posição do atleta"
        float PP "Pênaltis perdidos"
        float preco "Preço do atleta nesta rodada"
        float precoVariacao "Variação do preço"
        float RB "Roubadas de bola"
        float SG "Jogo sem sofrer gols"
        int temporada "Temporada da partida"
    }
```

```mermaid
flowchart TB
    subgraph historyLineage["cartolafc_history"]
        githubSrc["caRtola GitHub"]
        extractDynamicLin["extract_dynamic"]
        extractStaticLin["extract_static"]
        bronzeHistory["hdfs bronze/history"]
        transformScoutsHist["transform_scouts"]
        githubSrc --> extractDynamicLin
        githubSrc --> extractStaticLin
        extractDynamicLin --> bronzeHistory
        extractStaticLin --> bronzeHistory
        bronzeHistory --> transformScoutsHist
    end

    subgraph dailyLineage["cartolafc_daily"]
        apiSrc["Cartola FC REST API"]
        apiExtractionLin["api_extraction"]
        bronzeDaily["hdfs bronze/daily"]
        transformScoutsDailyLin["transform_scouts"]
        apiSrc --> apiExtractionLin
        apiExtractionLin --> bronzeDaily
        bronzeDaily --> transformScoutsDailyLin
    end

    silverScouts["silver.scouts"]
    updateHiveScoutsLin["update_hive_scouts"]
    goldScouts["gold.scouts"]
    goldAtletas["gold.atletas"]
    goldClubes["gold.clubes"]
    goldPartidas["gold.partidas"]
    goldPosicoes["gold.posicoes"]
    scoutsFull["superset.scouts_full"]
    partidasFull["superset.partidas_full"]
    dashAtletas["CartolaFC - Atletas"]
    dashClubes["CartolaFC - Clubes"]

    transformScoutsHist --> silverScouts
    transformScoutsDailyLin --> silverScouts
    silverScouts --> updateHiveScoutsLin
    updateHiveScoutsLin --> goldScouts
    goldScouts --> scoutsFull
    goldAtletas --> scoutsFull
    goldClubes --> scoutsFull
    goldPartidas --> scoutsFull
    goldPosicoes --> scoutsFull
    goldClubes --> partidasFull
    goldPartidas --> partidasFull
    scoutsFull --> dashAtletas
    partidasFull --> dashClubes
```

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
