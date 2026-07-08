FROM apache/airflow:2.8.1

USER root

RUN apt-get update && \
    apt-get install -y curl && \
    apt-get clean

USER airflow

# Install provider Docker agar Airflow bisa trigger Docker container
RUN pip install \
    apache-airflow-providers-docker==3.8.0 \
    apache-airflow-providers-postgres==5.10.0