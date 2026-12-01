# Imagen de Airflow del curso (fundamentos_aws) + dbt-athena en un venv aparte.
FROM apache/airflow:3.3.2

# Provider de Amazon fijado junto a Airflow, para que pip no actualice Airflow por accidente.
RUN pip install --no-cache-dir "apache-airflow==3.3.2" "apache-airflow-providers-amazon==9.36.0"

# dbt en su propio venv, porque sus dependencias chocan con las de Airflow.
# Python 3.12: dbt-athena 1.11.2 fija mmh3 4.1.0, sin wheel para 3.13/3.14.
RUN uv venv --python 3.12 /home/airflow/dbtvenv \
 && uv pip install --python /home/airflow/dbtvenv/bin/python --no-cache \
      "dbt-core==1.12.7" "dbt-athena==1.11.2"
