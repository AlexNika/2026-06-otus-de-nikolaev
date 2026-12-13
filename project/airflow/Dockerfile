FROM apache/airflow:3.3.2

USER airflow
RUN pip install --no-cache-dir \
    dbt-core==1.12.5 \
    dbt-postgres==1.11.0 \
    apache-airflow-providers-postgres==7.0.2 \
    apache-airflow-providers-amazon==9.36.0 \
    apache-airflow-providers-standard==1.19.0
