FROM reporting_runtime

USER root
RUN python3 -m pip install --no-cache-dir --target /opt/live-python \
    deltalake==1.6.6 pyarrow==18.1.0
ENV PYTHONPATH=/opt/live-python:/opt/reporting-python
USER spark
