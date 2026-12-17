FROM apache/spark:3.5.10-java17-python3

USER root
RUN python3 -m pip install --no-cache-dir --target /opt/silver-python great-expectations==1.25.0
ENV PYTHONPATH=/opt/silver-python \
    GX_ANALYTICS_ENABLED=false
USER spark
