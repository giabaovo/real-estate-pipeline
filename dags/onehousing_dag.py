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
    'onehousing_crawler_dag',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['scrapy', 'onehousing'],
) as dag:

    # Task 1: Chạy Scrapy bình thường (Pipeline tự lo tên file)
    run_scrapy = BashOperator(
        task_id='run_onehousing_spider',
        bash_command='cd /opt/airflow/real_estate_code && scrapy crawl onehousing'
    )

    # Task 2: Trigger DAG Silver (Không cần gửi kèm conf filename nữa)
    trigger_silver = TriggerDagRunOperator(
        task_id='trigger_silver_transform',
        trigger_dag_id='silver_transform_dag', 
        wait_for_completion=False,
    )

    run_scrapy >> trigger_silver