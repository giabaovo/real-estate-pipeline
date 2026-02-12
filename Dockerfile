FROM apache/airflow:2.7.1

USER root
# Cài đặt các công cụ build cần thiết cho python
RUN apt-get update && apt-get install -y gcc python3-dev

USER airflow
# Cài đặt scrapy và requests
RUN pip install --no-cache-dir scrapy requests pyarrow fastparquet