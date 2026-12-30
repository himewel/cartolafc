---
type: Pipeline
title: cartolafc_daily
description: Daily Cartola FC API ingest into bronze and silver. Does not refresh gold.
resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_daily.py
tags: [pipeline, airflow, daily]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: daily-dag
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_daily.py
    title: cartolafc_daily DAG
  - id: cartola-extractor
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/extractors/cartola_extractor.py
    title: Cartola API extractor
  - id: daily-factory
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/daily_factory.py
    title: Daily transformer factory
  - id: daily-transformer
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/include/transformers/transformer_2021.py
    title: Daily transformer
---

# Schedule

`@daily`, with catchup, `depends_on_past`, and `max_active_runs=1`.[^daily-dag]

# Source

[Cartola FC REST API](https://api.cartolafc.globo.com): round endpoints `partidas` and `atletas/pontuados`, plus `posicoes`, `clubes`, `mercado/status`, and `atletas/mercado`.[^cartola-extractor]

# Layers written

1. Extract JSON to [bronze](../layers/bronze.md) `bronze/daily`.
2. Transform with `Transformer2021` into [silver](../layers/silver.md) Parquet.[^daily-factory][^daily-transformer]

# Notes

- This DAG does not load [gold](../layers/gold.md) and does not run the DataHub update task.
- Gold analytics after a daily run still reflect the last [history load](cartolafc-history.md), unless gold was refreshed some other way.
- Daily scouts keep only `entrou_em_campo` players and write `0` for `pontosMedia`, `preco`, `precoVariacao`, and `DD`.[^daily-transformer]
- Matches are kept when kickoff is before the Airflow data interval end.

[^daily-dag]: cartolafc_daily DAG
[^cartola-extractor]: Cartola API extractor
[^daily-factory]: Daily transformer factory
[^daily-transformer]: Daily transformer
