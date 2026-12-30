---
type: Pipeline
title: cartolafc_history
description: Yearly backfill of Cartola FC seasons 2014-2020 from the caRtola GitHub archive into bronze, silver, and gold.
resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_history.py
tags: [pipeline, airflow, history]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: history-dag
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_history.py
    title: cartolafc_history DAG
  - id: github-extractor
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/extractors/github_extractor.py
    title: caRtola GitHub extractor
  - id: yearly-factory
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/yearly_factory.py
    title: Yearly transformer factory
  - id: datahub-update
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/datahub_update.py
    title: DataHub Hive ingestion
  - id: atletas-upsert
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/hql/upsert_atletas.hql
    title: Gold atletas upsert
---

# Schedule

`@yearly` from 2014-01-01 through 2020-01-01, with catchup and `max_active_runs=1`.[^history-dag]

# Source

CSV files from [henriquepgomide/caRtola](https://github.com/henriquepgomide/caRtola), listed through the GitHub contents API under `data/` and `data/<year>/`.[^github-extractor]

# Layers written

1. Extract CSVs to [bronze](../layers/bronze.md) `bronze/history`.
2. Transform each season into [silver](../layers/silver.md) Parquet for `scouts`, `partidas`, `atletas`, `clubes`, and `posicoes`.[^yearly-factory]
3. Repair silver partitions and load [gold](../layers/gold.md). Most tables truncate gold and insert from silver. `atletas` keeps the latest season per player.[^atletas-upsert]
4. Publish Hive and Superset lineage metadata to DataHub.[^datahub-update]

# Notes

- This is the pipeline that refreshes gold for 2014-2020.
- [cartolafc_daily](cartolafc-daily.md) does not replace this gold load.
- Year-specific transformers live in `airflow/include/transformers/transformer_YYYY.py`.

[^history-dag]: cartolafc_history DAG
[^github-extractor]: caRtola GitHub extractor
[^yearly-factory]: Yearly transformer factory
[^datahub-update]: DataHub Hive ingestion
[^atletas-upsert]: Gold atletas upsert
