FROM apache/airflow:2.10.5-python3.11

USER airflow

# Mantem apache-airflow==2.10.5 fixado para evitar upgrade involuntario ao instalar providers.
RUN pip install --no-cache-dir \
    "apache-airflow==2.10.5" \
    "apache-airflow-providers-databricks>=6.10.0,<7.0.0" \
    "databricks-sdk>=0.32.0,<1.0.0" \
    "requests>=2.32.0,<3.0.0" \
    "tenacity>=8.5.0,<10.0.0"
