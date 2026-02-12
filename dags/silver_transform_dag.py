from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys
import os

# Đảm bảo đường dẫn đúng để import được scripts
sys.path.append('/opt/airflow')
from scripts.transform_silver import run_silver_transformation

with DAG(
    dag_id='silver_transform_dag', 
    start_date=datetime(2026, 1, 1),
    schedule_interval=None, 
    catchup=False,
    tags=['silver', 'transform']
) as dag:

    transform_task = PythonOperator(
        task_id='transform_json_to_parquet',
        python_callable=run_silver_transformation,
        # Không truyền cứng source_name ở đây nữa 
        # vì hàm run_silver_transformation đã có logic lấy từ kwargs['dag_run'].conf
        provide_context=True 
    )