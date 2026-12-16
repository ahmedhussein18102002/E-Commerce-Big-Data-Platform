#!/bin/sh
set -eu
umask 077
superset db upgrade
superset init
python /app/dashboard/create_admin.py
bundle="$(mktemp -t ecommerce_dashboard.XXXXXX.zip)"
trap 'rm -f "$bundle"' EXIT
python /app/dashboard/bundle.py --output "$bundle" --use-env
superset import-dashboards --path "$bundle" --username admin
rm -f "$bundle"
exec superset run -h 0.0.0.0 -p 8088 --with-threads
