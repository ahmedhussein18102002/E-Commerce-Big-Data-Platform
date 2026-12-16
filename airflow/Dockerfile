FROM eclipse-temurin:21.0.13.1_2-jre-jammy AS java
FROM apache/airflow:3.1.8-python3.12
USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC SPARK_LOCAL_IP=127.0.0.1
RUN mkdir -p /opt/project && chown airflow:root /opt/project
USER airflow
WORKDIR /opt/project
COPY --chown=airflow:root requirements.txt .
# Separate environment prevents the pipeline dependencies from changing Airflow's pinned distribution.
RUN python -m venv /home/airflow/pipeline-venv && \
    /home/airflow/pipeline-venv/bin/pip install --no-cache-dir -r requirements.txt && \
    /home/airflow/pipeline-venv/bin/pip check
COPY --chown=airflow:root pipeline pipeline
COPY --chown=airflow:root spark spark
COPY --chown=airflow:root warehouse warehouse
COPY --chown=airflow:root airflow airflow
CMD ["bash", "/opt/project/airflow/start.sh"]
