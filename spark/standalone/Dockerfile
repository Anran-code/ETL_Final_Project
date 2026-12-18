FROM apache/spark:3.5.5-python3 AS spark
FROM registry-1.docker.io/library/python:3.11-slim-bookworm
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYTHONDONTWRITEBYTECODE=1
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
RUN python -m pip install --disable-pip-version-check --no-cache-dir psycopg2-binary==2.9.9
WORKDIR /repo
