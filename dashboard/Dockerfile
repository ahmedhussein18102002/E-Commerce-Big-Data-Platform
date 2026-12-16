FROM apache/superset:6.0.0
USER root
RUN . /app/.venv/bin/activate && uv pip install psycopg2-binary==2.9.11 rich==14.3.3
COPY --chown=superset:superset dashboard /app/dashboard
ENV SUPERSET_CONFIG_PATH=/app/dashboard/superset_config.py
USER superset
CMD ["sh", "/app/dashboard/start.sh"]
