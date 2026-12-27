FROM apache/spark:3.5.10-java17-python3 AS spark
FROM apache/airflow:2.11.1-python3.10

COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
COPY --from=silver_dependencies /opt/silver-python /opt/silver-python
COPY --from=reporting_dependencies /opt/reporting-python /opt/reporting-python
COPY --from=model_dependencies /opt/model-python /opt/model-python

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark
