---
type: Hive Table
title: partidas
description: One row per match, with clubs, score, round, and resultado.
resource: hive://hive:10000/gold/partidas
tags: [gold, partidas, matches]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
  - id: silver-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_external_tables.hql
    title: Silver external table DDL
  - id: schema-yaml
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/schema.yaml
    title: Silver Parquet schema
  - id: transformer
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/transformers/abstract_transformer.py
    title: Resultado derivation
---

# Schema

| Column | Type | Description |
| --- | --- | --- |
| `partidaid` | STRING | UUID da partida |
| `rodada` | INT | Rodada em que a partida ocorreu |
| `clubemandanteid` | INT | ID do clube mandante |
| `clubevisitanteid` | INT | ID do clube visitante |
| `mandanteplacar` | INT | Placar do clube mandante |
| `visitanteplacar` | INT | Placar do clube visitante |
| `resultado` | STRING | Resultado final: `Casa`, `Visitante`, or `Empate` |
| `temporada` | INT | Temporada da partida. Partition key. |

DDL uses camelCase. Hive returns lowercase names in queries.[^gold-ddl][^silver-ddl][^schema-yaml]

# Joins

- [scouts](scouts.md) joins on `partidaid`.
- [clubes](clubes.md) joins `clubemandanteid` and `clubevisitanteid`.
- [partidas_full](../views/partidas_full.md) adds club names for dashboards.

# Notes

- Grain: one match.
- `resultado` is derived from the score: home win `Casa`, away win `Visitante`, otherwise `Empate`.[^transformer]
- Canonical filters: [home victories](../metrics/home-victories.md), [visitor victories](../metrics/visitor-victories.md), [draws](../metrics/draws.md), [home teams](../metrics/home-teams.md).
- Daily transforms keep matches whose kickoff is before the Airflow data interval end.

[^gold-ddl]: Gold managed table DDL
[^silver-ddl]: Silver external table DDL
[^schema-yaml]: Silver Parquet schema
[^transformer]: Resultado derivation
