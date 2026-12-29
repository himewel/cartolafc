import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset

from include import DailyFactory
from include.extractors import CartolaExtractor

_BRONZE_PATH = "bronze/daily"
_SILVER_PATH = "silver"
_HDFS_ASSET_PREFIX = "hdfs://hadoop:8020"
_HIVE_ASSET_PREFIX = "hive://hive:10000"

_AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", ".")
_INCLUDE_PATH = f"{_AIRFLOW_HOME}/include"
_SCHEMA_PATH = f"{_INCLUDE_PATH}/schema.yaml"

default_args = {
    "depends_on_past": True,
    "retries": 5,
    "wait_for_downstream": True,
}

with DAG(
    dag_id="cartolafc_daily",
    default_args=default_args,
    description="Run daily ingestion of CartolaFC to HDFS and Hive from REST API",
    max_active_runs=1,
    schedule="@daily",
    start_date=datetime.now() - timedelta(days=1),
    catchup=True,
    tags=["Hive", "HDFS", "DataHub"],
) as dag:
    extractor = CartolaExtractor(path=_BRONZE_PATH)
    transformer = DailyFactory(
        input_path=_BRONZE_PATH,
        output_path=_SILVER_PATH,
        schema_path=_SCHEMA_PATH,
    )

    clean_url = extractor.base_url.replace("https://", "").replace("/", ".")
    extraction_task = PythonOperator(
        task_id="api_extraction",
        python_callable=extractor.extract,
        inlets=[Asset(f"http://{clean_url}")],
        outlets=[Asset(f"{_HDFS_ASSET_PREFIX}/{_BRONZE_PATH}")],
    )

    for table_name, transform_method in transformer.dict_methods.items():
        transform_task = PythonOperator(
            task_id=f"transform_{table_name}",
            python_callable=transform_method,
            inlets=[Asset(f"{_HDFS_ASSET_PREFIX}/{_BRONZE_PATH}")],
            outlets=[
                Asset(f"{_HDFS_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
                Asset(f"{_HIVE_ASSET_PREFIX}/{_SILVER_PATH}/{table_name}"),
            ],
        )

        extraction_task >> transform_task
