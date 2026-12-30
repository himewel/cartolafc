---
type: Hive Table
title: clubes
description: Club identifiers, names, and abbreviations. Not partitioned.
resource: hive://hive:10000/gold/clubes
tags: [gold, clubes, teams]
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
    title: Shared club transform
---

# Schema

| Column | Type | Description |
| --- | --- | --- |
| `clubeid` | INT | ID do clube |
| `nome` | STRING | Nome do clube |
| `abreviacao` | STRING | Abreviação do clube |

DDL uses camelCase (`clubeID`). Hive returns lowercase names in queries.[^gold-ddl][^silver-ddl][^schema-yaml]

# Joins

- [scouts](scouts.md) joins on `clubeid`.
- [partidas](partidas.md) joins `clubemandanteid` and `clubevisitanteid` to `clubeid`.
- [partidas_full](../views/partidas_full.md) exposes home and away club names.
- [scouts_full](../views/scouts_full.md) exposes the player club name as `clube`.

# Notes

- Not partitioned.
- History transforms read `times_ids.csv` and append Bragantino (`clubeID` 280) when building the club list.[^transformer]
- Storage: silver `hdfs:/silver/clubes`.

[^gold-ddl]: Gold managed table DDL
[^silver-ddl]: Silver external table DDL
[^schema-yaml]: Silver Parquet schema
[^transformer]: Shared club transform
