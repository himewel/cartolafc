# Agent instructions

For schema, SQL, metrics, pipelines, HDFS layers, Hive, or Superset work, read [`knowledge/index.md`](knowledge/index.md) first. Open only the linked concepts needed for the task.

Hive DDL under `hive/scripts/` and [`airflow/include/schema.yaml`](airflow/include/schema.yaml) are the schema sources. The OKF bundle is the meaning, join, and gotcha layer.

When a schema, DAG, or canonical query changes, update the matching concept under `knowledge/` and add an entry to [`knowledge/log.md`](knowledge/log.md).
