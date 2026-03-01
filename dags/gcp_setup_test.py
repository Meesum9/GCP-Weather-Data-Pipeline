from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'mesum',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    '01_gcp_connection_test',
    default_args=default_args,
    description='A simple test to create a BigQuery Dataset',
    schedule_interval=None,  # We will trigger this manually
    catchup=False,
) as dag:

    create_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id='create_airflow_test_dataset',
        dataset_id='airflow_test_dataset',
        project_id='formal-hybrid-488715-g5', # Your Project ID from the filename
        location='US',
        gcp_conn_id='google_cloud_default' # We will set this up in the UI next
    )

    create_dataset