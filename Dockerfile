# Exact release tags: Java and Python base images, pip dependencies in requirements.txt.
FROM eclipse-temurin:21.0.13.1_2-jre-jammy AS java
FROM python:3.12.16-bookworm
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=UTC SPARK_LOCAL_IP=127.0.0.1
WORKDIR /opt/project
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && pip check
COPY pipeline pipeline
COPY spark spark
COPY warehouse warehouse
COPY generator generator
COPY scripts scripts
COPY dashboard dashboard
COPY tests tests
CMD ["python", "-m", "spark.batch", "all"]
