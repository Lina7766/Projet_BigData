FROM apache/spark:3.5.10-java17-python3

USER root
RUN python3 -m pip install --no-cache-dir --target /opt/model-python \
    mlflow-skinny==3.5.1 numpy==1.26.4
ENV PYTHONPATH=/opt/model-python \
    PYTHONDONTWRITEBYTECODE=1
USER spark
