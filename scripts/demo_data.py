"""Create a tiny *synthetic* Olist-shaped fixture for testing without downloading data."""
import argparse
import csv
from pathlib import Path

from pipeline.catalog import SOURCES

ROWS = {
    "customers": [("c1", "u1", "SP"), ("c2", "u1", "SP"), ("c3", "u2", "RJ"), ("c4", "u3", "MG")],
    "orders": [
        ("o1", "c1", "delivered", "2018-01-01 08:00:00"),
        ("o2", "c2", "delivered", "2018-02-01 08:00:00"),
        ("o3", "c4", "canceled", "2018-02-03 08:00:00"),
        ("o4", "c3", "delivered", "2018-02-05 08:00:00"),
    ],
    "items": [
        ("o1", 1, "p1", "100.00", "10.00"), ("o1", 2, "p2", "50.00", "5.00"),
        ("o2", 1, "p1", "25.00", "3.00"), ("o3", 1, "p1", "999.00", "10.00"),
        ("o4", 1, "p2", "75.00", "7.00"),
    ],
    "products": [("p1", "beleza_saude"), ("p2", "livros"), ("p3", "")],
    "categories": [("beleza_saude", "health_beauty"), ("livros", "books")],
    "payments": [("o1", 1, "165.00"), ("o2", 1, "28.00"), ("o3", 1, "1009.00"), ("o4", 1, "82.00")],
    "reviews": [("r1", "o1", "Great, fast\nThank you"), ("r2", "o4", "Good")],
    "sellers": [("s1", "SP"), ("s2", "RJ")],
    "geolocation": [("01000", "-23.5505", "-46.6333"), ("20000", "-22.9068", "-43.1729")],
}


def create(root: Path, bad=False):
    root.mkdir(parents=True, exist_ok=True)
    for table, (name, cols) in SOURCES.items():
        rows = list(ROWS[table])
        if table == "reviews":
            cols += ("review_comment_message",)
        if table == "items" and bad:
            rows[0] = ("o1", 1, "p1", "-100.00", "10.00")
        with (root / name).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(cols)
            writer.writerows(rows)
    print(f"Synthetic fixture written to {root} (negative test={bad}).")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("data/demo"))
    parser.add_argument("--bad", action="store_true")
    args = parser.parse_args()
    create(args.output, args.bad)


if __name__ == "__main__":
    main()
