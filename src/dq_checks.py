from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count

# --------------------------------------------
# NULL CHECK → returns True if column has no nulls
# --------------------------------------------
def check_nulls(df: DataFrame, column: str):
    null_count = df.filter(col(column).isNull()).count()
    return null_count == 0, null_count


# --------------------------------------------
# SCHEMA CHECK → ensures all expected columns exist
# --------------------------------------------
def check_schema(df: DataFrame, expected_cols: list):
    actual_cols = df.columns
    missing = [col for col in expected_cols if col not in actual_cols]
    return len(missing) == 0, missing


# --------------------------------------------
# ROW COUNT CHECK → ensures no empty tables
# --------------------------------------------
def check_rowcount(df: DataFrame):
    cnt = df.count()
    return cnt > 0, cnt


# --------------------------------------------
# DUPLICATE CHECK → returns True if no duplicates
# --------------------------------------------
def check_duplicates(df: DataFrame, key_cols: list):
    dup_count = df.groupBy(key_cols).count().filter(col("count") > 1).count()
    return dup_count == 0, dup_count
