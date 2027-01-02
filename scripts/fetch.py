"""Download EVE Ref data, keeping only the Jita 4-4 order book and The Forge history as Parquet.
The book also keeps buy orders placed elsewhere whose range reaches Jita 4-4, since they compete there.
Usage: fetch.py orders DIR START END [EVERY_N_SNAPSHOTS] [TYPES.parquet] | fetch.py history DIR START END"""

import bz2
import datetime as dt
import io
import json
import sys
import time
import urllib.request
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import polars as pl

BASE = "https://data.everef.net"
JITA = 60003760
FORGE = 10000002
JITA_SYSTEM = 30000142
JUMPS_URL = "https://www.fuzzwork.co.uk/dump/latest/csv/mapSolarSystemJumps.csv"


def get(u):
    for i in range(4):
        try:
            return urllib.request.urlopen(
                urllib.request.Request(
                    u, headers={"User-Agent": "market-research-script"}
                ),
                timeout=90,
            ).read()
        except Exception:
            if i == 3:
                raise
            time.sleep(2**i)


def jumps_from_jita():
    """Return the number of jumps from Jita to every reachable system."""
    edges = pl.read_csv(io.BytesIO(get(JUMPS_URL)))
    neighbors = {}
    for a, b in edges.select("fromSolarSystemID", "toSolarSystemID").iter_rows():
        neighbors.setdefault(a, []).append(b)
    dist = {JITA_SYSTEM: 0}
    queue = deque([JITA_SYSTEM])
    while queue:
        system = queue.popleft()
        for other in neighbors.get(system, []):
            if other not in dist:
                dist[other] = dist[system] + 1
                queue.append(other)
    return pl.DataFrame(
        {"system_id": list(dist), "jumps": list(dist.values())},
        schema={"system_id": pl.Int64, "jumps": pl.Int64},
    )


def reaches_jita():
    """Orders at Jita 4-4, plus outside buy orders that can be filled from there."""
    rng = pl.col("range")
    in_range = (
        (rng == "region")
        | ((rng == "solarsystem") & (pl.col("system_id") == JITA_SYSTEM))
        | (rng.cast(pl.Int64, strict=False) >= pl.col("jumps")).fill_null(False)
    )
    return (pl.col("location_id") == JITA) | (pl.col("is_buy_order") & in_range)


def orders(a):
    url, t, out, types, jumps = a
    if out.exists():
        return
    raw = bz2.decompress(get(url))
    d = (
        pl.read_csv(
            io.BytesIO(raw),
            columns=[
                "order_id",
                "type_id",
                "is_buy_order",
                "price",
                "volume_remain",
                "volume_total",
                "min_volume",
                "duration",
                "issued",
                "location_id",
                "system_id",
                "region_id",
                "range",
            ],
            schema_overrides={"price": pl.Float64, "range": pl.String},
            infer_schema_length=10000,
        )
        .filter(pl.col("region_id") == FORGE)
        .join(jumps, on="system_id", how="left")
        .filter(reaches_jita())
        .drop("system_id", "region_id", "jumps")
        .with_columns(ts=pl.lit(t).str.to_datetime(time_zone="UTC"))
    )
    if types:
        d = d.filter(
            pl.col("type_id").is_in(pl.read_parquet(types)["type_id"].to_list())
        ).sort("type_id", "is_buy_order", "price")
    d.write_parquet(out.with_suffix(".tmp"), compression="zstd")
    out.with_suffix(".tmp").rename(out)


def hist(a):
    day, out = a
    if out.exists():
        return
    d = pl.read_csv(
        io.BytesIO(
            bz2.decompress(
                get(f"{BASE}/market-history/{day:%Y}/market-history-{day}.csv.bz2")
            )
        ),
        infer_schema_length=10000,
    ).filter(pl.col("region_id") == FORGE)
    d.write_parquet(out)


def safe(x):
    f, a = x
    try:
        f(a)
    except Exception as e:  # noqa: BLE001 - one failed file must not stop the run
        print("failed", a[0], repr(e)[:150], flush=True)


def run(f, jobs):
    with ProcessPoolExecutor(4) as ex:
        for i, _ in enumerate(ex.map(safe, [(f, j) for j in jobs]), 1):
            if i % 20 == 0:
                print(i, len(jobs), flush=True)


if __name__ == "__main__":
    mode, d, a, b = sys.argv[1:5]
    d = Path(d)
    a, b = map(dt.date.fromisoformat, (a, b))
    step = int(sys.argv[5]) if len(sys.argv) > 5 else 1
    days = [a + dt.timedelta(i) for i in range((b - a).days + 1)]
    if mode == "history":
        run(hist, [(x, d / f"{x}.parquet") for x in days])
    else:
        jobs = []
        jumps = jumps_from_jita()
        types = sys.argv[6] if len(sys.argv) > 6 else None
        for x in days:
            try:
                fs = json.loads(
                    get(f"{BASE}/market-orders/history/{x:%Y}/{x}/index.json")
                )["files"]
            except Exception as e:  # noqa: BLE001 - skip the day and keep going
                print("no index", x, e, flush=True)
                continue
            fs = sorted(
                (f for f in fs if f["name"].endswith(".v3.csv.bz2")),
                key=lambda f: f["file_time"],
            )[::step]
            jobs += [
                (
                    f["url"],
                    f["file_time"],
                    d / (f["name"].split(".")[0] + ".parquet"),
                    types,
                    jumps,
                )
                for f in fs
            ]
        run(orders, jobs)
