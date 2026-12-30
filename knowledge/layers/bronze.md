---
type: Hive Schema
title: Bronze
description: Raw Cartola FC files landed on HDFS before cleaning.
resource: hdfs://hadoop:8020/bronze
tags: [bronze, hdfs, raw]
status: stable
generated: { by: grok-build/okf, at: "2026-12-30T13:40:00Z" }
sources:
  - id: hdfs-folders
    resource: https://github.com/himewel/cartolafc/blob/main/hadoop/start-folders.sh
    title: HDFS folder bootstrap
  - id: history-dag
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_history.py
    title: cartolafc_history DAG
  - id: daily-dag
    resource: https://github.com/himewel/cartolafc/blob/main/airflow/dags/cartolafc_daily.py
    title: cartolafc_daily DAG
---

# Contents

Bronze stores extracted source files. It is not a Hive schema.

- `bronze/history` — CSV files from the [history pipeline](../pipelines/cartolafc-history.md).[^history-dag]
- `bronze/daily` — JSON files from the [daily pipeline](../pipelines/cartolafc-daily.md).[^daily-dag]

HDFS folders `/bronze`, `/silver`, and `/gold` are created at Hadoop startup.[^hdfs-folders]

# Notes

- Query [gold](gold.md) for analytics. Bronze is the extract landing zone.
- Transformers read bronze through `hdfs://hadoop:8020` and write [silver](silver.md) Parquet.

[^hdfs-folders]: HDFS folder bootstrap
[^history-dag]: cartolafc_history DAG
[^daily-dag]: cartolafc_daily DAG
