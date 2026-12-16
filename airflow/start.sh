#!/bin/sh
set -eu
python /opt/project/airflow/configure_auth.py
exec airflow standalone
