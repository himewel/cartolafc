import os
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset, TaskGroup

from include import YearlyFactory, datahub_update
from include.extractors import GithubExtractor
from include.hive_hql import run_hive_hql

_BRONZE_PATH = "bronze/history"
_SILVER_PATH = "silver"
_GOLD_PATH = "gold"
_HDFS_ASSET_PREFIX = "hdfs://hadoop:8020"
_HIVE_ASSET_PREFIX = "hive://hive:10000"

_AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", ".")
_INCLUDE_PATH = f"{_AIRFLOW_HOME}/include"
_SCHEMA_PATH = f"{_INCLUDE_PATH}/schema.yaml"
_UPSERT_ATLETAS_HQL = Path(f"{_INCLUDE_PATH}/hql/upsert_atletas.hql").read_text(encoding="utf-8")

default_args = {
    "depends_on_past": True,
    "retries": 5,
    "wait_for_downstream": True,
}

with DAG(
    dag_id="cartolafc_history",
    default_args=default_args,
    description="Run automated data ingestion of CartolaFC to HDFS and Hive from 2014 to 2020 seasons",
    max_active_runs=1,
    schedule="@yearly",
    start_date=datetime(2014, 1, 1),
    end_date=datetime(2020, 1, 1),
    catchup=True,
    tags=["Hive", "HDFS", "DataHub"],
) as dag:
    extractor = GithubExtractor(path=_BRONZE_PATH)
    transformer = YearlyFactory(
        input_path=_BRONZE_PATH,
        output_path=_SILVER_PATH,
        schema_path=_SCHEMA_PATH,
    )

    with TaskGroup(group_id="extract") as ext_tg:
        clean_url = extractor.base_url.replace("https://", "").replace("/", ".")
        extract_dynamic_task = PythonOperator(
            task_id="extract_dynamic",
            python_callable=extractor.extract,
            op_kwargs={"mode": "static"},
            inlets=[Asset(f"http://{clean_url}")],
            outlets=[Asset(f"{_HDFS_ASSET_PREFIX}/{_BRONZE_PATH}")],
        )

        extract_static_task = PythonOperator(
            task_id="extract_static",
            python_callable=extractor.extract,
            op_kwargs={"mode": "dynamic"},
            inlets=[Asset(f"http://{clean_url}")],
            outlets=[Asset(f"{_HDFS_ASSET_PREFIX}/{_BRONZE_PATH}")],
        )

        extraction_tasks_list = [extract_dynamic_task, extract_static_task]

    transform_groups = []
    for table_name, transform_method in transformer.dict_methods.items():
        with TaskGroup(group_id=f"transform_{table_name}") as transf_tg:
            transform_task = PythonOperator(
                task_id=f"transform_{table_name}",
                python_callable=transform_method,
                inlets=[Asset(f"{_HDFS_ASSET_PREFIX}/{_BRONZE_PATH}")],
                outlets=[
                    Asset(f"{_HDFS_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                    Asset(f"{_HIVE_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                ],
            )

            if table_name == "atletas":
                update_table_task = PythonOperator(
                    task_id=f"upsert_hive_{table_name}",
                    python_callable=run_hive_hql,
                    op_kwargs={"hql": _UPSERT_ATLETAS_HQL},
                    inlets=[
                        Asset(f"{_HDFS_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                        Asset(f"{_HIVE_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                    ],
                    outlets=[Asset(f"{_HIVE_ASSET_PREFIX}/{_GOLD_PATH}/{table_name}")],
                )
            else:
                update_table_task = PythonOperator(
                    task_id=f"update_hive_{table_name}",
                    python_callable=run_hive_hql,
                    op_kwargs={
                        "hql": f"""
                        MSCK REPAIR TABLE silver.{table_name};
                        TRUNCATE TABLE gold.{table_name};
                        INSERT INTO gold.{table_name}
                        SELECT * FROM silver.{table_name};
                        MSCK REPAIR TABLE gold.{table_name};
                    """
                    },
                    inlets=[
                        Asset(f"{_HDFS_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                        Asset(f"{_HIVE_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                    ],
                    outlets=[Asset(f"{_HIVE_ASSET_PREFIX}/{_GOLD_PATH}/{table_name}")],
                )

            transform_task >> update_table_task

        transform_groups.append(transf_tg)
        ext_tg >> transf_tg

    datahub_update = PythonOperator(
        task_id="update_datahub_schema",
        python_callable=datahub_update,
    )

    transform_groups >> datahub_update
