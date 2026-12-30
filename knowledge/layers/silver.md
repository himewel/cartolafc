---
type: Hive Schema
title: Silver
description: Cleaned Parquet tables exposed as Hive external tables in the silver schema.
resource: hive://hive:10000/silver
tags: [silver, hive, parquet]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: silver-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_external_tables.hql
    title: Silver external table DDL
  - id: schema-yaml
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/schema.yaml
    title: Silver Parquet schema
  - id: transformer
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/transformers/abstract_transformer.py
    title: Shared Parquet writer
---

# Contents

Silver is the cleaned Parquet layer. Hive exposes it as external tables pointing at `hdfs:/silver/<table>`.[^silver-ddl]

Tables:

- [atletas](../tables/atletas.md) — partitioned by `temporada`
- [clubes](../tables/clubes.md)
- [partidas](../tables/partidas.md) — partitioned by `temporada`
- [posicoes](../tables/posicoes.md)
- [scouts](../tables/scouts.md) — partitioned by `temporada`

# Notes

- Transformers cast columns from [`schema.yaml`](https://github.com/himewel/cartolafc/blob/main/airflow/include/schema.yaml), fill numeric nulls with `0`, fill string nulls with `INDEFINIDO`, and lowercase column names before writing Parquet.[^schema-yaml][^transformer]
- After silver writes, Hive needs `MSCK REPAIR TABLE` before new partitions are visible.
- Analytics should read [gold](gold.md). Silver can lag or contain every season of `atletas`; gold `atletas` keeps only the latest season per player.

[^silver-ddl]: Silver external table DDL
[^schema-yaml]: Silver Parquet schema
[^transformer]: Shared Parquet writer
