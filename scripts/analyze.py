"""Analyze the sample week and simulate one week of passive trading in Jita 4-4.

Usage: analyze.py [DIR]   (DIR contains hist/ and jita/, default: data)
If DIR/character.json exists (see character.py), your own fees are added.
"""

import glob
import json
import sys
from datetime import date
from pathlib import Path

import polars as pl

JITA = 60003760
WEEK = (date(2026, 12, 7), date(2026, 12, 13))
# Items are chosen only with data from before the week, to avoid look-ahead bias.
BEFORE = (date(2026, 11, 6), date(2026, 12, 5))

MIN_ISK_PER_DAY = 200e6
MIN_TRADES_PER_DAY = 100
MIN_DAYS = 25

ITEMS_TO_BUY = 20
MAX_ISK_PER_ITEM = 37.5e6
MAX_SHARE_OF_VOLUME = 0.1  # of half a week of regional volume
CAPTURE = 0.5  # assumed share of the visible fills that would be ours
MIN_MARGIN = 0.05

# name: (sales tax, broker fee)
SKILLS = {"Skills at V": (0.03375, 0.015), "No skills": (0.075, 0.03)}
# name: (minimum ISK/day, maximum margin)
STRATEGIES = {
    "Any margin above 5%": (0, 9),
    "Busiest items, margin 5-20%": (2e9, 0.2),
}


def net_margin(buy, sell, tax, broker):
    """Return per ISK spent, after sales tax and both broker fees."""
    return sell * (1 - tax - broker) / (buy * (1 + broker)) - 1


def load_fees(folder):
    """Fee scenarios to compare, starting with your character if it is known."""
    path = Path(folder) / "character.json"
    if not path.exists():
        return SKILLS
    character = json.loads(path.read_text())
    return {"You": (character["sales_tax"], character["broker_fee"]), **SKILLS}


def load_history(folder):
    files = glob.glob(f"{folder}/hist/*.parquet")
    return pl.read_parquet(files).with_columns(pl.col("date").str.to_date())


def choose_liquid(history):
    """Items traded often enough before the sample week."""
    return (
        history.filter(pl.col("date").is_between(*BEFORE))
        .group_by("type_id")
        .agg(
            usual_price=pl.col("average").median(),
            daily_volume=pl.col("volume").median(),
            daily_trades=pl.col("order_count").median(),
            days=pl.len(),
        )
        .with_columns(daily_isk=pl.col("usual_price") * pl.col("daily_volume"))
        .filter(
            (pl.col("daily_isk") > MIN_ISK_PER_DAY)
            & (pl.col("daily_trades") >= MIN_TRADES_PER_DAY)
            & (pl.col("days") >= MIN_DAYS)
        )
    )


def load_orders(folder, liquid):
    """Every order of every snapshot, numbering snapshots from 0 in `snap`."""
    columns = ["order_id", "type_id", "is_buy_order", "price", "volume_remain"]
    wanted = liquid["type_id"].to_list()
    # Filter while reading: a full week does not fit in memory.
    orders = pl.concat(
        pl.scan_parquet(path)
        .filter(pl.col("type_id").is_in(wanted))
        .select(*columns, "location_id", "ts")
        .collect()
        for path in sorted(glob.glob(f"{folder}/jita/*.parquet"))
    )
    number = {ts: i for i, ts in enumerate(sorted(orders["ts"].unique()))}
    return orders.with_columns(
        snap=pl.col("ts").replace_strict(number, return_dtype=pl.Int64)
    ).sort("order_id", "snap")


def best_prices(orders, liquid):
    """Best buy and sell price of each item in each snapshot."""
    is_buy = pl.col("is_buy_order")
    return (
        orders.group_by("type_id", "snap")
        .agg(
            best_buy=pl.col("price").filter(is_buy).max(),
            best_sell=pl.col("price").filter(~is_buy).min(),
        )
        .join(liquid, on="type_id")
    )


def find_fills(orders):
    """Orders that lost volume since the previous snapshot: that part was traded."""
    return (
        orders.with_columns(
            filled=pl.col("volume_remain").shift(1).over("order_id")
            - pl.col("volume_remain"),
            fill_price=pl.col("price").shift(1).over("order_id"),
        )
        .filter(pl.col("filled") > 0)
        .select(
            "type_id", "is_buy_order", "snap", "fill_price", "filled", "location_id"
        )
    )


def find_vanished(orders):
    """Orders missing from the next snapshot: filled, cancelled or expired."""
    return orders.filter(
        pl.col("snap").shift(-1).over("order_id").is_null()
        & (pl.col("snap") < orders["snap"].max())
    )


def vanished_as_fills(vanished, prices):
    """Count vanished orders as filled if they had the best price."""
    return (
        vanished.join(prices, on=["type_id", "snap"])
        .filter(
            pl.when(pl.col("is_buy_order"))
            .then(pl.col("price") == pl.col("best_buy"))
            .otherwise(pl.col("price") == pl.col("best_sell"))
        )
        .select(
            "type_id",
            "is_buy_order",
            snap=pl.col("snap") + 1,
            fill_price="price",
            filled="volume_remain",
            location_id="location_id",
        )
    )


def choose_purchases(prices, tax, broker, min_isk, max_margin):
    """Pick what to buy on Monday, by expected profit in ISK."""
    buy, sell, usual = pl.col("best_buy"), pl.col("best_sell"), pl.col("usual_price")
    quantity = pl.min_horizontal(
        MAX_ISK_PER_ITEM / buy, pl.col("daily_volume") * MAX_SHARE_OF_VOLUME * 3.5
    ).floor()
    return (
        prices.filter(pl.col("snap") == 0)
        .with_columns(margin=net_margin(buy, sell, tax, broker), quantity=quantity)
        .filter(
            (pl.col("margin") > MIN_MARGIN)
            & (pl.col("margin") < max_margin)
            & (pl.col("daily_isk") > min_isk)
            # Skip items whose price is far from normal.
            & (sell < usual * 1.15)
            & (buy > usual * 0.6)
            & (pl.col("quantity") >= 1)
        )
        .sort(pl.col("margin") * pl.col("quantity") * buy, descending=True)
        .head(ITEMS_TO_BUY)
        .select("type_id", "quantity", buy_price="best_buy")
    )


def units_captured(fills, condition, limit):
    """Units we would trade per item: our share of the matching fills, up to a limit."""
    return (
        fills.filter(condition)
        .group_by("type_id")
        .agg(flow=pl.col("filled").sum(), limit=pl.col(limit).first())
        .select(
            "type_id",
            units=pl.min_horizontal(pl.col("flow") * CAPTURE, "limit").floor(),
        )
    )


def simulate(prices, fills, tax, broker, min_isk, max_margin):
    """Buy from Monday, resell from midweek, and never update a price."""
    last = prices["snap"].max()
    midweek = last // 2
    is_buy, snap = pl.col("is_buy_order"), pl.col("snap")
    buy_price, sell_price = pl.col("buy_price"), pl.col("sell_price")

    def price_at(moment, column, name):
        return prices.filter(snap == moment).select(
            "type_id", pl.col(column).alias(name)
        )

    plan = (
        choose_purchases(prices, tax, broker, min_isk, max_margin)
        .join(price_at(midweek, "best_sell", "sell_price"), on="type_id", how="left")
        .join(price_at(last, "best_buy", "final_buy"), on="type_id", how="left")
    )
    bought = units_captured(
        fills.join(plan, on="type_id"),
        is_buy & (snap <= midweek) & (pl.col("fill_price") <= buy_price),
        "quantity",
    ).rename({"units": "bought"})
    plan = plan.join(bought, on="type_id", how="left").fill_null(0)
    sold = units_captured(
        fills.join(plan, on="type_id"),
        ~is_buy & (snap > midweek) & (pl.col("fill_price") >= sell_price),
        "bought",
    ).rename({"units": "sold"})
    plan = plan.join(sold, on="type_id", how="left").fill_null(0)

    ordered = pl.col("quantity") * buy_price
    spent = pl.col("bought") * buy_price
    # Broker fees are paid on every order placed, even if it is never filled.
    fees = ordered * broker + pl.col("bought") * sell_price * broker
    sales = pl.col("sold") * sell_price * (1 - tax)
    leftovers = (pl.col("bought") - pl.col("sold")) * pl.col("final_buy") * (1 - tax)
    return plan.select(
        items=pl.len(),
        ordered=ordered.sum(),
        bought=spent.sum(),
        resold=(pl.col("sold") * buy_price).sum(),
        result=(sales + leftovers - spent - fees).sum(),
    ).row(0, named=True)


def report_market(fees, history, liquid, orders, prices, fills, vanished):
    def units(frame, column, name):
        return frame.group_by("type_id").agg(pl.col(column).sum().alias(name))

    week = history.filter(pl.col("date").is_between(*WEEK))
    seen = (
        liquid.join(units(week, "volume", "real"), on="type_id")
        .join(units(fills, "filled", "filled"), on="type_id", how="left")
        .join(units(vanished, "volume_remain", "gone"), on="type_id", how="left")
        .fill_null(0)
        .select(
            fills=pl.col("filled") / pl.col("real"),
            all=(pl.col("filled") + pl.col("gone")) / pl.col("real"),
        )
        .median()
        .row(0, named=True)
    )
    changes = (
        prices.sort("snap")
        .with_columns(
            buy=pl.col("best_buy") != pl.col("best_buy").shift(1).over("type_id"),
            sell=pl.col("best_sell") != pl.col("best_sell").shift(1).over("type_id"),
        )
        .group_by("type_id")
        .agg(pl.col("buy", "sell").mean())
        .select("buy", "sell")
        .median()
        .row(0, named=True)
    )
    print(f"SAMPLE WEEK: {WEEK[0]} to {WEEK[1]}")
    print(
        f"{liquid.height} liquid items, {orders['snap'].max() + 1} snapshots, "
        f"{orders.height / 1e6:.1f}M order rows\n"
    )
    print("1. THE MARKET (typical item)")
    print(f"   Real volume we can see being traded    {seen['fills']:>5.0%}")
    print(f"   ...adding orders that disappeared      {seen['all']:>5.0%}")
    print(
        f"   Best buy price changes in              {changes['buy']:>5.0%} of snapshots"
    )
    print(
        f"   Best sell price changes in             {changes['sell']:>5.0%} of snapshots"
    )

    levels = (0, 0.05, 0.1, 0.2)
    print("\n   Items whose margin after fees is above:")
    print(" " * 18 + "".join(f"{level:>7.0%}" for level in levels))
    for name, (tax, broker) in fees.items():
        margins = (
            prices.with_columns(
                margin=net_margin(pl.col("best_buy"), pl.col("best_sell"), tax, broker)
            )
            .group_by("type_id")
            .agg(pl.col("margin").median())["margin"]
        )
        counts = "".join(f"{(margins > level).sum():>7}" for level in levels)
        print(f"   {name:<15}{counts}")


def report_simulation(fees, prices, cautious, optimistic):
    print("\n2. ONE WEEK OF TRADING (simulated, million ISK)")
    print(
        f"   Monday: place buy orders for up to {ITEMS_TO_BUY} items, at most "
        f"{MAX_ISK_PER_ITEM / 1e6:g}M each.\n"
        "   Midweek: put what was bought up for sale. Prices are never updated.\n"
        f"   Assumes we get {CAPTURE:.0%} of the trades seen at our price or worse."
    )
    for skills, (tax, broker) in fees.items():
        print(f"\n   {skills.upper()} (sales tax {tax:.2%}, broker fee {broker:.2%})")
        print(
            f"   {'How items are chosen':<29}{'Case':<12}{'Items':>5}{'Ordered':>9}"
            f"{'Bought':>8}{'Resold':>8}{'RESULT':>9}"
        )
        for strategy, limits in STRATEGIES.items():
            label = strategy
            for case, fills in (("cautious", cautious), ("optimistic", optimistic)):
                r = simulate(prices, fills, tax, broker, *limits)
                print(
                    f"   {label:<29}{case:<12}{r['items']:>5}{r['ordered'] / 1e6:>9.0f}"
                    f"{r['bought'] / 1e6:>8.0f}{r['resold'] / 1e6:>8.0f}"
                    f"{r['result'] / 1e6:>+9.1f}"
                )
                label = ""
    print(
        "\n   Ordered     value of the buy orders placed\n"
        "   Bought      part of those orders that was filled\n"
        "   Resold      part of what was bought that was sold again, at cost\n"
        "   RESULT      profit or loss after all fees; unsold items are valued at\n"
        "               the best buy price at the end of the week\n"
        "   cautious    counts only fills of orders placed at Jita 4-4\n"
        "   optimistic  adds outside orders that reach Jita and best-priced orders\n"
        "               that disappeared, which may have been cancelled"
    )


def main():
    folder = (sys.argv[1] if len(sys.argv) > 1 else "data").rstrip("/")
    history = load_history(folder)
    liquid = choose_liquid(history)
    orders = load_orders(folder, liquid)
    prices = best_prices(orders, liquid)
    fills = find_fills(orders)
    vanished = find_vanished(orders)
    cautious = fills.filter(pl.col("location_id") == JITA)
    optimistic = pl.concat([fills, vanished_as_fills(vanished, prices)])
    fees = load_fees(folder)
    report_market(fees, history, liquid, orders, prices, fills, vanished)
    report_simulation(fees, prices, cautious, optimistic)


if __name__ == "__main__":
    main()
