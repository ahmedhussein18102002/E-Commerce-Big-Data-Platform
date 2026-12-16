"""Spark data quality checks used before committing curated data."""
def assert_valid(frame, name, keys=(), required=(), nonnegative=()):
    from functools import reduce
    from pyspark.sql import functions as f
    columns = set(keys) | set(required) | set(nonnegative)
    if columns:
        invalid = reduce(lambda a, b: a | b, (f.col(c).isNull() for c in columns))
        for c in nonnegative:
            invalid = invalid | (f.col(c) < 0)
        if frame.where(invalid).limit(1).count():
            raise ValueError(f"{name}: null required field or negative amount")
    if keys and frame.groupBy(*keys).count().where(f.col("count") > 1).limit(1).count():
        raise ValueError(f"{name}: duplicate key {keys}")


def assert_no_orphans(child, parent, key, label):
    if child.select(key).distinct().join(parent.select(key).distinct(), key, "left_anti").limit(1).count():
        raise ValueError(f"{label}: orphan {key}")
