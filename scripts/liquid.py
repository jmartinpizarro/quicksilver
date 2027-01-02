"""
Join of liquid items in any month (>200M ISK/day median, >=50 trades in The Forge).
Usage: liquid.py DIR_HIST OUTPUT
"""

import sys

import polars as pl

h = pl.read_parquet(sys.argv[1] + "/*.parquet").with_columns(
    pl.col("date").str.to_date()
)

m = h.group_by("type_id", month=pl.col("date").dt.truncate("1mo")).agg(
    isk=(pl.col("average") * pl.col("volume")).median(),
    ops=pl.col("order_count").median(),
    days=pl.len(),
)

k = m.filter((pl.col("isk") > 2e8) & (pl.col("ops") >= 50) & (pl.col("days") >= 20))
print(k.group_by("month").len().sort("month"))
u = k.select("type_id").unique().sort("type_id")
print(u.height)
u.write_parquet(sys.argv[2])
