# Airflow image that can also act as the Spark driver (spark-submit in client
# mode) and run dbt against SQL Server.
ARG AIRFLOW_IMAGE=apache/airflow:2.11.2-python3.11
FROM eclipse-temurin:17-jre AS jre
FROM ${AIRFLOW_IMAGE}

ARG SPARK_VERSION=3.5.10
ARG AIRFLOW_VERSION=2.11.2

# Java (for the Spark driver) from the official Temurin image
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk

# The official Airflow image already ships the Microsoft ODBC Driver 18
# for SQL Server, so dbt and pyodbc work without any apt step.
USER root
# dbt lives in its own virtualenv so its dependencies never clash with Airflow's.
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-sqlserver[pyodbc]==1.12.3" \
 && chown -R airflow: /opt/dbt-venv
ENV DBT_BIN=/opt/dbt-venv/bin/dbt \
    PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow
COPY airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt" \
      "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt \
 && pip install --no-cache-dir "pyspark==${SPARK_VERSION}"

COPY spark/download_jars.py /tmp/download_jars.py
RUN python /tmp/download_jars.py "${SPARK_VERSION}"

ENV PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/project
