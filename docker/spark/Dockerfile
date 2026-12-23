# One image for the Spark master and worker.
# Python 3.11 here and in the Airflow image, so the driver (Airflow)
# and the executors (workers) run the same Python version.
FROM eclipse-temurin:17-jre AS jre
FROM python:3.11-slim-bookworm

ARG SPARK_VERSION=3.5.10

# Java comes from the official Temurin image: no apt step, smaller and faster build
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "pyspark==${SPARK_VERSION}" -r /tmp/requirements.txt

COPY download_jars.py /tmp/download_jars.py
RUN python /tmp/download_jars.py "${SPARK_VERSION}"

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1
ENV PATH="${SPARK_HOME}/bin:${PATH}"

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

WORKDIR /opt/project
ENTRYPOINT ["/entrypoint.sh"]
