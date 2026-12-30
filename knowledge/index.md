---
okf_version: "0.3"
title: Cartola FC warehouse knowledge
description: Hive tables, views, metrics, and pipeline rules for Cartola FC. Use it before writing SQL or changing ingestion.
---

# Layers

* [Bronze](layers/bronze.md) - Raw files extracted from caRtola CSVs and the Cartola FC API.
* [Silver](layers/silver.md) - Cleaned Parquet tables exposed as Hive external tables.
* [Gold](layers/gold.md) - Managed Hive tables used for analytics.

# Tables

* [atletas](tables/atletas.md) - Player master data; gold keeps the latest season per player.
* [clubes](tables/clubes.md) - Club identifiers, names, and abbreviations.
* [partidas](tables/partidas.md) - One row per match, including score and resultado.
* [posicoes](tables/posicoes.md) - Position identifiers and abbreviations.
* [scouts](tables/scouts.md) - One row per player in one match, with points and scout stats.

# Views

* [partidas_full](views/partidas_full.md) - Match view with club names for dashboards.
* [scouts_full](views/scouts_full.md) - Player-round view with names, club, and position.

# Metrics

* [Best lineup by position](metrics/best-lineup.md) - Top scorers per Cartola lineup slot.
* [Best player per season](metrics/best-player-per-season.md) - Highest single-round score in each season.
* [Home victories](metrics/home-victories.md) - Count of matches won by the home club.
* [Visitor victories](metrics/visitor-victories.md) - Count of matches won by the away club.
* [Draws](metrics/draws.md) - Count of drawn matches.
* [Home teams](metrics/home-teams.md) - Count of distinct clubs that appear as the home side.
* [Season row counts](metrics/season-row-counts.md) - Scout, player, and match counts per season.

# Pipelines

* [cartolafc_history](pipelines/cartolafc-history.md) - Yearly backfill of 2014-2020 into bronze, silver, and gold.
* [cartolafc_daily](pipelines/cartolafc-daily.md) - Daily API ingest into bronze and silver.

# Playbooks

* [Query Hive](playbooks/query-hive.md) - How to connect and which schema to query.
* [Warehouse gotchas](playbooks/warehouse-gotchas.md) - Identifier casing, gold freshness, and daily-scout defaults.
