"""Generate a Superset v1 dashboard ZIP with stable UUIDs and no committed secrets."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
from urllib.parse import quote
from uuid import NAMESPACE_DNS, uuid5
from zipfile import ZipFile

VERSION = "1.0.0"


def uid(name):
    return str(uuid5(NAMESPACE_DNS, "ecommerce-data-platform/" + name))


DATASETS = {
    "daily_sales": [
        ("order_date", "DATE"), ("category", "TEXT"), ("region", "TEXT"),
        ("revenue", "NUMERIC"), ("orders", "BIGINT"), ("aov", "NUMERIC"),
    ],
    "sales_detail": [
        ("order_date", "DATE"), ("category", "TEXT"), ("region", "TEXT"),
        ("order_id", "TEXT"), ("revenue", "NUMERIC"),
    ],
    "live_funnel": [
        ("stage_order", "INTEGER"), ("stage", "TEXT"), ("sessions", "BIGINT"),
        ("drop_off", "BIGINT"), ("percent_of_view", "NUMERIC"),
    ],
    "recent_products": [
        ("product_id", "TEXT"), ("category", "TEXT"), ("views", "BIGINT"),
        ("carts", "BIGINT"), ("purchases", "BIGINT"),
    ],
    "repeat_customers": [
        ("customer_unique_id", "TEXT"), ("last_purchase", "DATE"), ("recency_days", "INTEGER"),
        ("frequency", "BIGINT"), ("monetary", "NUMERIC"), ("repeat_buyer", "BOOLEAN"),
    ],
}


def raw_table(columns, order, ascending=False, limit=500):
    return {
        "viz_type": "table", "query_mode": "raw", "all_columns": columns,
        "order_by_cols": [json.dumps([order, ascending])],
        "row_limit": limit, "adhoc_filters": [], "time_range": "No filter",
        "include_search": True, "page_length": 15, "show_cell_bars": False,
    }


def chart_specs():
    return [
        ("sales-trend", "Daily merchandise revenue (BRL)", "sales_detail", "echarts_timeseries_line", {
            "viz_type": "echarts_timeseries_line", "x_axis": "order_date", "granularity_sqla": "order_date",
            "time_grain_sqla": "P1D", "metrics": ["revenue_brl"], "groupby": [],
            "adhoc_filters": [], "time_range": "No filter", "row_limit": 10000,
            "show_legend": False, "rich_tooltip": True, "color_scheme": "supersetColors",
            "y_axis_format": ",.2f",
        }),
        ("sales-breakdown", "Revenue, distinct orders and AOV by date/category/region", "daily_sales", "table",
         raw_table(["order_date", "category", "region", "revenue", "orders", "aov"], "order_date", False, 10000)),
        ("funnel", "Last 24 hours — synthetic session funnel and drop-off", "live_funnel", "table",
         raw_table(["stage_order", "stage", "sessions", "drop_off", "percent_of_view"], "stage_order", True, 3)),
        ("top-products", "Last 5 minutes — popular products (synthetic events)", "recent_products", "table",
         raw_table(["product_id", "category", "purchases", "views", "carts"], "purchases", False, 20)),
        ("rfm", "Repeat customers — recency, frequency, monetary value (BRL)", "repeat_customers", "table",
         raw_table(["customer_unique_id", "last_purchase", "recency_days", "frequency", "monetary", "repeat_buyer"],
                   "frequency", False, 1000)),
    ]


def assets(database_uri):
    database_id = uid("warehouse")
    files = {
        "metadata.yaml": {"version": VERSION, "type": "Dashboard"},
        "databases/warehouse.yaml": {
            "database_name": "E-commerce warehouse", "sqlalchemy_uri": database_uri,
            "uuid": database_id, "version": VERSION, "expose_in_sqllab": False,
            "allow_ctas": False, "allow_cvas": False, "allow_dml": False,
            "allow_csv_upload": False, "extra": {},
        },
    }
    for name, columns in DATASETS.items():
        files[f"datasets/warehouse/{name}.yaml"] = {
            "table_name": name, "schema": "analytics", "uuid": uid("dataset/" + name),
            "database_uuid": database_id, "version": VERSION,
            "main_dttm_col": "order_date" if name in ("daily_sales", "sales_detail") else None,
            "columns": [{"column_name": c, "type": t, "is_dttm": t == "DATE",
                         "groupby": True, "filterable": True, "is_active": True} for c, t in columns],
            "metrics": (
                [{"metric_name": "revenue_brl", "expression": "SUM(revenue)", "verbose_name": "Revenue (BRL)"},
                 {"metric_name": "distinct_orders", "expression": "COUNT(DISTINCT order_id)"},
                 {"metric_name": "aov_brl", "expression": "SUM(revenue) / NULLIF(COUNT(DISTINCT order_id), 0)"}]
                if name == "sales_detail" else [{"metric_name": "count", "expression": "COUNT(*)"}]
            ),
        }
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": "E-commerce analytics"}},
    }
    specs = chart_specs()
    for row_num, indices in enumerate(((0,), (1,), (2, 3), (4,)), start=1):
        row_id = f"ROW-{row_num}"
        position["GRID_ID"]["children"].append(row_id)
        position[row_id] = {"id": row_id, "type": "ROW", "children": [],
                            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for index in indices:
            slug, name, dataset, viz, params = specs[index]
            chart_id = index + 1
            chart_uuid = uid("chart/" + slug)
            files[f"charts/{slug}.yaml"] = {
                "slice_name": name, "viz_type": viz, "params": {**params, "slice_id": chart_id},
                "uuid": chart_uuid, "dataset_uuid": uid("dataset/" + dataset),
                "version": VERSION, "cache_timeout": -1,
            }
            node = f"CHART-{chart_id}"
            position[row_id]["children"].append(node)
            position[node] = {"id": node, "type": "CHART", "children": [],
                              "parents": ["ROOT_ID", "GRID_ID", row_id],
                              "meta": {"chartId": chart_id, "uuid": chart_uuid, "sliceName": name,
                                       "width": 12 if len(indices) == 1 else 6, "height": 52}}
    files["dashboards/ecommerce.yaml"] = {
        "dashboard_title": "E-commerce analytics", "slug": "ecommerce-analytics", "published": True,
        "uuid": uid("dashboard"), "version": VERSION, "position": position,
        "metadata": {"refresh_frequency": 30, "timed_refresh_immune_slices": [1, 2, 5],
                     "native_filter_configuration": [], "chart_configuration": {}, "expanded_slices": {}},
        "description": "Historical Olist sales (delivered merchandise only) and synthetic live activity; BRL.",
    }
    return files


def make_bundle(path: Path, database_uri):
    path.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(path, "w") as archive:
        for name, value in assets(database_uri).items():
            archive.writestr(f"dashboard_export/{name}", json.dumps(value, indent=2))


def uri_from_env():
    password = quote(os.environ["WAREHOUSE_READER_PASSWORD"], safe="")
    database = quote(os.getenv("POSTGRES_DB", "ecommerce"), safe="")
    return f"postgresql+psycopg2://dashboard_reader:{password}@postgres:5432/{database}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("data/dashboard_export.zip"))
    parser.add_argument("--use-env", action="store_true", help="Insert private database credentials; do not commit the result")
    args = parser.parse_args()
    uri = uri_from_env() if args.use_env else "postgresql+psycopg2://dashboard_reader:REPLACE_ME@postgres:5432/ecommerce"
    make_bundle(args.output, uri)
    print(f"Dashboard bundle created: {args.output}")


if __name__ == "__main__":
    main()
