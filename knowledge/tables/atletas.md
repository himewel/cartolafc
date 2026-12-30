---
type: Hive Table
title: atletas
description: Player master data. Gold keeps one row per atletaID from the latest temporada.
resource: hive://hive:10000/gold/atletas
tags: [gold, atletas, players]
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
  - id: atletas-upsert
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/hql/upsert_atletas.hql
    title: Gold atletas upsert
---

# Schema

Gold and silver share these columns.[^gold-ddl][^silver-ddl][^schema-yaml]

| Column | Type | Description |
| --- | --- | --- |
| `atletaid` | INT | ID do atleta |
| `apelido` | STRING | Apelido do atleta |
| `temporada` | INT | Temporada de inclusão do registro. Partition key. |

DDL uses camelCase (`atletaID`). Hive returns lowercase names in queries.

# Joins

- [scouts](scouts.md) joins on `atletaid`.
- [scouts_full](../views/scouts_full.md) exposes `apelido` as `jogador`.

# Notes

- Silver `atletas` is partitioned by `temporada` and can hold one row per player per season.
- Gold `atletas` keeps one row per `atletaID`: the latest `temporada` from silver.[^atletas-upsert]
- Storage: silver `hdfs:/silver/atletas`, gold `hdfs:/gold`.
- Layer: [gold](../layers/gold.md) for analytics, [silver](../layers/silver.md) for the Parquet landing table.

[^gold-ddl]: Gold managed table DDL
[^silver-ddl]: Silver external table DDL
[^schema-yaml]: Silver Parquet schema
[^atletas-upsert]: Gold atletas upsert
