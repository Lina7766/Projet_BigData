FROM apache/spark:3.5.10-java17-python3

USER root
RUN python3 -m pip install --no-cache-dir --target /opt/reporting-python "psycopg[binary]==3.3.10"
ENV PYTHONPATH=/opt/reporting-python
USER spark
