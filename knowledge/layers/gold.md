---
type: Hive Schema
title: Gold
description: Managed Hive warehouse tables used for analytics and dashboard views.
resource: hive://hive:10000/gold
tags: [gold, hive, warehouse]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: gold-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_managed_tables.hql
    title: Gold managed table DDL
  - id: history-dag
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_history.py
    title: cartolafc_history DAG
  - id: atletas-upsert
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/hql/upsert_atletas.hql
    title: Gold atletas upsert
---

# Contents

Gold is the analytics schema. Tables are managed Hive tables stored under `hdfs:/gold`.[^gold-ddl]

- [atletas](../tables/atletas.md)
- [clubes](../tables/clubes.md)
- [partidas](../tables/partidas.md)
- [posicoes](../tables/posicoes.md)
- [scouts](../tables/scouts.md)

Dashboard views live in the `superset` schema: [partidas_full](../views/partidas_full.md) and [scouts_full](../views/scouts_full.md).

# Load path

The [history pipeline](../pipelines/cartolafc-history.md) copies silver into gold after each season transform.[^history-dag] Most tables are truncated and reloaded with `INSERT INTO gold.<table> SELECT * FROM silver.<table>`. `atletas` is rebuilt from the latest silver season per player.[^atletas-upsert]

# Notes

- Prefer gold for SQL, metrics, and agent answers.
- The [daily pipeline](../pipelines/cartolafc-daily.md) writes silver only. Gold does not refresh from daily runs.
- Hive lowercases identifiers in query results. See [warehouse gotchas](../playbooks/warehouse-gotchas.md).

[^gold-ddl]: Gold managed table DDL
[^history-dag]: cartolafc_history DAG
[^atletas-upsert]: Gold atletas upsert
