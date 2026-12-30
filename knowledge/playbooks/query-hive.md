---
type: Playbook
title: Query Hive
description: How to connect to Hive and which schema to use for Cartola FC questions.
tags: [playbook, hive, sql]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: readme
    resource: https://github.com/himewel/cartolafc/blob/main/README.md
    title: Project README
  - id: hive-compose
    resource: https://github.com/himewel/cartolafc/blob/main/docker-compose.hive.yaml
    title: Hive Compose services
  - id: sample-sql
    resource: https://github.com/himewel/cartolafc/tree/main/docs/sql
    title: Sample SQL
---

# Connection

- Inside Compose: `hive:10000`
- From the host: `localhost:10000` (JDBC / Beeline)
- HiveServer2 UI: `http://localhost:10002`

The stack must be up. See the project README for `quickstart.sh`.[^readme][^hive-compose]

# Which schema to query

- Analytics and metrics: [gold](../layers/gold.md)
- Dashboard-shaped names: [scouts_full](../views/scouts_full.md) and [partidas_full](../views/partidas_full.md)
- Freshly landed Parquet: [silver](../layers/silver.md)
- Raw extracts: [bronze](../layers/bronze.md) on HDFS, not Hive SQL

# Canonical SQL

Use the metric concepts rather than inventing a new ranking or result filter:

- [Best lineup by position](../metrics/best-lineup.md)
- [Best player per season](../metrics/best-player-per-season.md)
- [Home victories](../metrics/home-victories.md)
- [Visitor victories](../metrics/visitor-victories.md)
- [Draws](../metrics/draws.md)
- [Season row counts](../metrics/season-row-counts.md)

Sample files also live in [`docs/sql`](https://github.com/himewel/cartolafc/tree/main/docs/sql).[^sample-sql]

# Notes

Read [warehouse gotchas](warehouse-gotchas.md) before writing new SQL. Hive lowercases identifiers, gold `atletas` is not a full player history, and daily runs do not refresh gold.

[^readme]: Project README
[^hive-compose]: Hive Compose services
[^sample-sql]: Sample SQL
