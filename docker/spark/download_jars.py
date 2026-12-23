"""Downloads the extra jars Spark needs (Kafka source + SQL Server JDBC) into
the pyspark jars folder, so no job needs --packages at run time."""
import os
import sys
import urllib.request

import pyspark

spark_version = sys.argv[1]
jars_dir = os.path.join(os.path.dirname(pyspark.__file__), "jars")
maven = "https://repo1.maven.org/maven2"

jars = [
    f"org/apache/spark/spark-sql-kafka-0-10_2.12/{spark_version}/spark-sql-kafka-0-10_2.12-{spark_version}.jar",
    f"org/apache/spark/spark-token-provider-kafka-0-10_2.12/{spark_version}/spark-token-provider-kafka-0-10_2.12-{spark_version}.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
    "com/microsoft/sqlserver/mssql-jdbc/12.8.1.jre11/mssql-jdbc-12.8.1.jre11.jar",
]

for path in jars:
    target = os.path.join(jars_dir, os.path.basename(path))
    print("Downloading", os.path.basename(path), flush=True)
    urllib.request.urlretrieve(f"{maven}/{path}", target)
