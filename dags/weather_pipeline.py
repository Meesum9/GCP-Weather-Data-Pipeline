from __future__ import annotations

import json
from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

def _extract_summary(ti, **_):
    raw = ti.xcom_pull(task_ids="get_weather")
    if raw is None:
        raise ValueError("No response payload found in XCom from get_weather")
    payload = json.loads(raw)
    summary = {
        "name": payload.get("name"),
        "dt": payload.get("dt"),
        "weather": (payload.get("weather") or [{}])[0].get("main"),
        "temp": (payload.get("main") or {}).get("temp"),
    }
    print(json.dumps(summary))

with DAG(
    dag_id="weather_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["weather"],
) as weather_pipeline_dag:
    get_weather = SimpleHttpOperator(
        task_id="get_weather",
        http_conn_id="weather_api",
        endpoint="data/2.5/weather",
        method="GET",
        data={
            "q": Variable.get("WEATHER_CITY", default_var="London"),
            "appid": Variable.get("OPENWEATHER_API_KEY"),
            "units": Variable.get("WEATHER_UNITS", default_var="metric"),
        },
        response_filter=lambda response: response.text,
        log_response=True,
    )

    extract_summary = PythonOperator(
        task_id="extract_summary",
        python_callable=_extract_summary,
    )

    get_weather >> extract_summary

with DAG(
    "weather_data_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as weather_data_pipeline_dag:

    upload_to_gcs = LocalFilesystemToGCSOperator(
        task_id="upload_weather_to_gcs",
        src="/opt/airflow/dags/sample_weather.json",  # Your local file path
        dst="raw_data/weather.json",  # Destination in bucket
        bucket="your-new-bucket-name",  # The bucket you created
        gcp_conn_id="google_cloud_default",
    )

    load_to_bq = GCSToBigQueryOperator(
        task_id="gcs_to_bigquery",
        bucket="your-new-bucket-name",
        source_objects=["raw_data/weather.json"],
        destination_project_dataset_table="formal-hybrid-488715-g5.airflow_test_dataset.weather_table",
        source_format="NEWLINE_DELIMITED_JSON",
        autodetect=True,
        write_disposition="WRITE_APPEND",
        gcp_conn_id="google_cloud_default",
    )

    get_weather >> upload_to_gcs >> load_to_bq