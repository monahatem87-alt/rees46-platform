"""Shared helpers for every Spark job: session, warehouse JDBC settings, logging."""
import json
import logging
import os
import sys
import time

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    """Spark session; master, memory and driver host come from spark-submit / env."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def jdbc_options(table: str) -> dict:
    """JDBC options for the SQL Server warehouse. Credentials only from env."""
    url = (
        f"jdbc:sqlserver://{os.environ['DW_HOST']}:{os.environ.get('DW_PORT', '1433')};"
        f"databaseName={os.environ['DW_DATABASE']};encrypt=true;trustServerCertificate=true"
    )
    return {
        "url": url,
        "dbtable": table,
        "user": os.environ["DW_USER"],
        "password": os.environ["DW_PASSWORD"],
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }


class JsonFormatter(logging.Formatter):
    """One JSON object per log line, so logs can be searched and parsed."""

    def format(self, record):
        payload = {
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created)),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        payload.update(getattr(record, "extra_fields", {}))
        return json.dumps(payload)


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger


def log_event(logger: logging.Logger, msg: str, **fields) -> None:
    logger.info(msg, extra={"extra_fields": fields})
