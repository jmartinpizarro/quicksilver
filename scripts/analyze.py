"""
Analysis of the sample week 2026-12-07..13 (hard-coded dates).
Usage: analyze.py DIR (containing DIR/jita and DIR/hist)
"""

import glob
import sys

import polars as pl

D = (sys.argv[1] if len(sys.argv) > 1 else "data").rstrip("/") + "/"
JITA = 60003760
pl.Config.set_tbl_rows(40)
pl.Config.set_tbl_cols(20)
pl.Config.set_fmt_str_lengths(30)
h = pl.read_parquet(glob.glob(D + "hist/*.parquet")).with_columns(
    pl.col("date").str.to_date()
)
pre = h.filter(pl.col("date").is_between(pl.date(2026, 11, 6), pl.date(2026, 12, 5)))
pre = pre.group_by("type_id").agg(
    pl.col("average").median().alias("med"),
    pl.col("volume").median().alias("vol"),
    pl.col("order_count").median().alias("ops"),
    pl.len().alias("days"),
)
top = pre.filter(
    (pl.col("vol") * pl.col("med") > 2e8)
    & (pl.col("ops") >= 100)
    & (pl.col("days") >= 25)
)
keep = top["type_id"].to_list()
o = pl.concat(
    [
        pl.scan_parquet(p)
        .filter(pl.col("type_id").is_in(keep))
        .select(
            "order_id",
            "type_id",
            "is_buy_order",
            "price",
            "volume_remain",
            "location_id",
            "ts",
        )
        .collect()
        for p in sorted(glob.glob(D + "jita/*.parquet"))
    ]
)
ts = sorted(o["ts"].unique())
print(
    "snapshots",
    len(ts),
    "rows",
    o.height,
    "types",
    o["type_id"].n_unique(),
    "orders/snapshot",
    o.height // len(ts),
)
idx = {t: i for i, t in enumerate(ts)}
o = o.with_columns(
    pl.col("ts").replace_strict(idx, return_dtype=pl.Int32).alias("k")
).sort("order_id", "k")
# visible partial fills: same order, less volume
o = o.with_columns(
    prev=pl.col("volume_remain").shift(1).over("order_id"),
    pk=pl.col("k").shift(1).over("order_id"),
    pp=pl.col("price").shift(1).over("order_id"),
    nk=pl.col("k").shift(-1).over("order_id"),
)
f = o.filter(pl.col("prev") > pl.col("volume_remain")).with_columns(
    q=pl.col("prev") - pl.col("volume_remain")
)
vis = f.group_by("type_id").agg(pl.col("q").sum().alias("visible"))
last = len(ts) - 1
vanished = (
    o.filter(pl.col("nk").is_null() & (pl.col("k") < last))
    .group_by("type_id")
    .agg(pl.col("volume_remain").sum().alias("vanished"))
)
wk = (
    h.filter(pl.col("date").is_between(pl.date(2026, 12, 7), pl.date(2026, 12, 13)))
    .group_by("type_id")
    .agg(pl.col("volume").sum().alias("real"))
)
c = (
    top.join(wk, on="type_id")
    .join(vis, on="type_id", how="left")
    .join(vanished, on="type_id", how="left")
    .fill_null(0)
    .with_columns(
        r=pl.col("visible") / pl.col("real"),
        r2=(pl.col("visible") + pl.col("vanished")) / pl.col("real"),
    )
)
print(
    "liquid",
    c.height,
    "visible/real median",
    c["r"].median(),
    "including vanished",
    c["r2"].median(),
)
# order book per snapshot; bids include outside orders that reach Jita 4-4
b = o.group_by("type_id", "k").agg(
    bid=pl.col("price").filter(pl.col("is_buy_order")).max(),
    ask=pl.col("price").filter(~pl.col("is_buy_order")).min(),
)
best = b.join(top, on="type_id")


def net(ask, bid, t, br):
    return ask * (1 - t - br) / (bid * (1 + br)) - 1


for lab, t, br in [
    ("no skills", 0.075, 0.03),
    ("skills V, no standings", 0.03375, 0.015),
]:
    m = (
        best.with_columns(n=net(pl.col("ask"), pl.col("bid"), t, br))
        .group_by("type_id")
        .agg(pl.col("n").median())
    )
    print(lab, {x: m.filter(pl.col("n") > x).height for x in (0, 0.05, 0.1, 0.2)})
# how often the best price changes between snapshots
ch = (
    best.sort("k")
    .with_columns(
        x=(pl.col("bid") != pl.col("bid").shift(1).over("type_id")),
        y=(pl.col("ask") != pl.col("ask").shift(1).over("type_id")),
    )
    .group_by("type_id")
    .agg(pl.col("x").mean(), pl.col("y").mean())
)
print(
    "fraction of snapshots with a best bid/ask change",
    ch["x"].median(),
    ch["y"].median(),
)


# simulation: passive buy on Monday, passive sell midweek, prices never updated
def sim(
    t, br, cap=37.5e6, mid=84, minm=0.05, share=1.0, n=20, v=True, f=f, liq=0, maxm=9
):
    s = (
        best.filter(pl.col("k") == 0)
        .with_columns(n=net(pl.col("ask"), pl.col("bid"), t, br))
        .filter(
            (pl.col("n") > minm)
            & (pl.col("n") < maxm)
            & (pl.col("vol") * pl.col("med") > liq)
            & (pl.col("ask") < pl.col("med") * 1.15)
            & (pl.col("bid") > pl.col("med") * 0.6)
        )
    )
    s = s.with_columns(
        qty=pl.min_horizontal(cap / pl.col("bid"), pl.col("vol") * 0.1 * 3.5).floor()
    ).filter(pl.col("qty") >= 1)
    s = (
        s.with_columns(score=pl.col("n") * pl.col("qty") * pl.col("bid"))
        .sort("score", descending=True)
        .head(n)
        .rename({"bid": "P"})
        .select("type_id", "P", "qty", "n", "vol", "med")
    )
    e = f.join(s, on="type_id")
    bu = (
        e.filter(
            pl.col("is_buy_order")
            & (pl.col("k") <= mid)
            & (pl.col("pp") <= pl.col("P"))
        )
        .group_by("type_id")
        .agg(pl.col("q").sum().alias("bf"))
    )
    s = (
        s.join(bu, on="type_id", how="left")
        .fill_null(0)
        .with_columns(
            got=pl.min_horizontal(pl.col("bf") * share, pl.col("qty")).floor()
        )
    )
    s = s.join(
        best.filter(pl.col("k") == mid).select("type_id", S="ask"),
        on="type_id",
        how="left",
    )
    se = (
        f.join(s, on="type_id")
        .filter(
            ~pl.col("is_buy_order")
            & (pl.col("k") > mid)
            & (pl.col("pp") >= pl.col("S"))
        )
        .group_by("type_id")
        .agg(pl.col("q").sum().alias("sf"))
    )
    s = (
        s.join(se, on="type_id", how="left")
        .fill_null(0)
        .with_columns(
            sold=pl.min_horizontal(pl.col("sf") * share, pl.col("got")).floor()
        )
    )
    s = s.join(
        best.filter(pl.col("k") == last).select("type_id", B="bid"),
        on="type_id",
        how="left",
    )
    s = s.with_columns(
        inv=pl.col("P") * pl.col("qty"),
        cost=pl.col("P") * pl.col("got"),
        real=pl.col("sold") * (pl.col("S") * (1 - t - br) - pl.col("P") * (1 + br)),
    )
    # broker fee is paid on the full order; unfilled sells still pay it; leftovers are valued at the best bid minus tax
    s = s.with_columns(
        tot=pl.col("sold") * pl.col("S") * (1 - t)
        - pl.col("got") * pl.col("S") * br
        - pl.col("got") * pl.col("P")
        - pl.col("inv") * br
        + (pl.col("got") - pl.col("sold")) * pl.col("B") * (1 - t)
    )
    if v:
        print(s.select("type_id", "P", "S", "qty", "got", "sold", "n", "real", "tot"))
    a = s.sum()
    print(
        f"  items {s.height} ordered {a['inv'][0] / 1e6:.0f}M bought {a['cost'][0] / 1e6:.0f}M sold(cost) {(s['sold'] * s['P']).sum() / 1e6:.0f}M realized profit {a['real'][0] / 1e6:.1f}M total mark-to-bid {a['tot'][0] / 1e6:.1f}M"
    )


# lower bound: only fills of orders placed at Jita 4-4 itself
local = f.filter(pl.col("location_id") == JITA)
# upper bound: adds fills of outside orders and every order that vanishes at the best price
g = (
    o.filter(pl.col("nk").is_null() & (pl.col("k") < last))
    .join(b, on=["type_id", "k"])
    .filter(
        pl.when(pl.col("is_buy_order"))
        .then(pl.col("price") == pl.col("bid"))
        .otherwise(pl.col("price") == pl.col("ask"))
    )
    .with_columns(q=pl.col("volume_remain"), pp=pl.col("price"), k=pl.col("k") + 1)
    .select("type_id", "is_buy_order", "k", "pp", "q")
)
fu = pl.concat(
    [
        f.select("type_id", "is_buy_order", pl.col("k"), "pp", "q"),
        g.with_columns(pl.col("k").cast(f["k"].dtype)),
    ],
    how="vertical_relaxed",
)
if __name__ == "__main__":
    for lab, t, br in [("skills V", 0.03375, 0.015), ("no skills", 0.075, 0.03)]:
        for sel, liq, maxm in [
            ("highest margin", 0, 9),
            ("liquid >2,000M/day, margin 5-20%", 2e9, 0.2),
        ]:
            for bound, ff in [("min", local), ("max", fu)]:
                print(lab, "|", sel, "| flow", bound, "| capturing 50%")
                sim(t, br, share=0.5, mid=last // 2, v=False, f=ff, liq=liq, maxm=maxm)
