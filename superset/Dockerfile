FROM apache/superset:6.0.0

USER root
RUN uv pip install psycopg2-binary==2.9.11
COPY superset_config.py provision.py /app/project/
USER superset
