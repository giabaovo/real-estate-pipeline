from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'nhatot_crawler_dag',
    default_args=default_args,
    description='Crawl dự án từ NhaTot API và trigger Silver Transform',
    schedule_interval='@daily',
    catchup=False,
    tags=['nhatot', 'api'],
) as dag:

    # Task 1: Chạy Scrapy NhaTot
    run_nhatot_spider = BashOperator(
        task_id='run_nhatot_spider',
        bash_command='cd /opt/airflow/real_estate_code && scrapy crawl nhatot'
    )

    # Task 2: Trigger DAG Silver và truyền tham số source_name
    trigger_silver = TriggerDagRunOperator(
        task_id='trigger_nhatot_silver',
        trigger_dag_id='silver_transform_dag', # Tên DAG Silver chung
        conf={"source_name": "nhatot"},
        wait_for_completion=False,
    )

    run_nhatot_spider >> trigger_silver