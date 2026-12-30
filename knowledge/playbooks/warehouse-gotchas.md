---
type: Playbook
title: Warehouse gotchas
description: Facts that commonly produce wrong Cartola FC SQL or pipeline changes.
tags: [playbook, hive, pitfalls]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: transformer
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/transformers/abstract_transformer.py
    title: Shared Parquet writer
  - id: atletas-upsert
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/hql/upsert_atletas.hql
    title: Gold atletas upsert
  - id: daily-transformer
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/transformers/transformer_2021.py
    title: Daily scouts transformer
  - id: daily-dag
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_daily.py
    title: cartolafc_daily DAG
  - id: view-ddl
    resource: https://github.com/himewel/cartolafc/blob/main/hive/scripts/create_view_tables.hql
    title: Superset view DDL
---

# Identifier casing

Transformers lowercase Parquet columns before writing silver.[^transformer] Hive also returns lowercase names. Query `atletaid` and `pontosmedia`, even though DDL comments use `atletaID` and `pontosMedia`.

# Gold atletas is latest season only

[gold.atletas](../tables/atletas.md) keeps one row per `atletaID`, the latest `temporada` from silver.[^atletas-upsert] Do not treat it as a season-by-season player history. Silver `atletas` still has the partitioned history.

# Daily pipeline does not refresh gold

[cartolafc_daily](../pipelines/cartolafc-daily.md) writes bronze and silver only.[^daily-dag] After a daily run, gold and the Superset views still show the last gold load.

# Daily scout defaults

Daily scouts keep players with `entrou_em_campo`. `pontosMedia`, `preco`, `precoVariacao`, and `DD` are written as `0`. API `PI`/`DS` become `PE`/`RB`.[^daily-transformer] Do not interpret those zeros as measured prices or averages.

# Resultado and position values

- `partidas.resultado`: `Casa`, `Visitante`, `Empate`
- Gold lineup abbreviations: `gol`, `tec`, `mei`, `ata`, `zag`, `lat`
- [scouts_full](../views/scouts_full.md) uppercases position abbreviations[^view-ddl]

# Partition repair

Silver and partitioned gold tables need `MSCK REPAIR TABLE` after new Parquet partitions land. The history DAG does this as part of the gold load.

[^transformer]: Shared Parquet writer
[^atletas-upsert]: Gold atletas upsert
[^daily-transformer]: Daily scouts transformer
[^daily-dag]: cartolafc_daily DAG
[^view-ddl]: Superset view DDL
