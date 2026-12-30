---
type: Hive Table
title: posicoes
description: Position identifiers, names, and abbreviations used by lineup queries.
resource: hive://hive:10000/gold/posicoes
tags: [gold, posicoes, positions]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T18:10:00Z" }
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
  - id: best-lineup
    resource: https://github.com/himewel/cartolafc/blob/main/knowledge/metrics/best-lineup.md
    title: Best lineup metric
---

# Schema

| Column | Type | Description |
| --- | --- | --- |
| `posicaoid` | INT | ID da posição |
| `nome` | STRING | Nome da posição |
| `abreviacao` | STRING | Abreviação da posição |

DDL uses camelCase (`posicaoID`). Hive returns lowercase names in queries.[^gold-ddl][^silver-ddl][^schema-yaml]

# Joins

- [scouts](scouts.md) joins on `posicaoid`.
- [scouts_full](../views/scouts_full.md) exposes `UPPER(abreviacao)` as `posicao`.

# Notes

- Not partitioned.
- The [best lineup](../metrics/best-lineup.md) query filters gold `posicoes.abreviacao` with lowercase values: `gol`, `tec`, `mei`, `ata`, `zag`, `lat`.[^best-lineup]
- `scouts_full.posicao` is uppercased, so dashboard filters should not assume the gold abbreviation casing.

[^gold-ddl]: Gold managed table DDL
[^silver-ddl]: Silver external table DDL
[^schema-yaml]: Silver Parquet schema
[^best-lineup]: Best lineup metric
