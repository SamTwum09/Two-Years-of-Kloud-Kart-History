"""Did flash sales only move sales from the following week? The figures behind the memo and ADR-003.

For each flash sale (code FS*): sales of its category from the end of the window to the end of that day, plus the next
7 days, against what matching ordinary days sell (same weekday and hours, 2 to 4 weeks before and after, no promotion;
taking both sides cancels steady growth). dip = expected - actual (positive = sales below normal).
Noise: the same calculation on fake sale dates (same weekday, 2 to 8 weeks away, no sale that day or the week before),
2,000 random sets with a fixed seed. moved = actual dip - average fake dip.
Margin needed = discount given / (extra sales + discount given), both on delivered orders.
"delivered" is the memo's measure; "kept" (not cancelled or returned) is a robustness check. The last lines show how
much of the 40 % result rests on its largest sales.

Reads lake.kk and writes nothing. Run inside the spark container:
    docker compose exec spark spark-submit /home/jovyan/work/experiments/moved_sales.py
"""

import datetime as dt
import random
from collections import defaultdict

from pyspark.sql import SparkSession

EXCLUDED = {"2025-07-12", "2025-07-13"}  # storefront migration: no orders
AFTER_DAYS, SETS, SEED = 7, 2000, 20261220
LEVELS = (10, 15, 20, 25, 30, 40, "all")


def day(n):
    return dt.timedelta(days=n)


class Sales:
    """Flash sales, their results and hourly category sales, read once from the curated tables."""

    def __init__(self, spark):
        self.hours = spark.sql(
            "SELECT category, to_date(order_ts_utc) d, hour(order_ts_utc) h, "
            "sum(CASE WHEN status = 'delivered' THEN net_ghs ELSE 0 END) delivered, "
            "sum(CASE WHEN status NOT IN ('cancelled', 'returned') THEN net_ghs ELSE 0 END) kept "
            "FROM lake.kk.order_lines GROUP BY 1, 2, 3"
        ).collect()
        promotions = spark.sql(
            "SELECT promo_code, scope, scope_category, discount_pct, starts_at_utc, ends_at_utc FROM lake.kk.promotions"
        ).collect()
        self.extra = {
            r.promo_code: float(r.lift_net_delivered_ghs or 0)
            for r in spark.sql(
                "SELECT promo_code, lift_net_delivered_ghs FROM lake.kk.promotion_performance"
            ).collect()
        }
        # The promotion table's discount counts every order; the margin needs delivered orders only.
        self.discount = {
            r.promo_code: float(r.d)
            for r in spark.sql(
                "SELECT promo_code, sum(CASE WHEN status = 'delivered' THEN discount_ghs ELSE 0 END) d "
                "FROM lake.kk.order_lines WHERE promo_code IS NOT NULL GROUP BY 1"
            ).collect()
        }
        self.first, self.last = min(r.d for r in self.hours), max(r.d for r in self.hours)
        self.flash = sorted((p for p in promotions if p.promo_code.startswith("FS")), key=lambda p: p.promo_code)
        assert all(p.scope == "category" and p.ends_at_utc.minute == 0 for p in self.flash), "unexpected flash sale"
        categories = {r.category for r in self.hours}
        self.promo_days = defaultdict(set)  # category -> dates with any promotion that covers it
        for p in promotions:
            for c in categories if p.scope == "all" else [p.scope_category]:
                d = p.starts_at_utc.date()
                while d <= (p.ends_at_utc - dt.timedelta(microseconds=1)).date():
                    self.promo_days[c].add(d)
                    d += day(1)

    def ordinary(self, category, date):
        in_data = self.first <= date <= self.last
        return in_data and date not in self.promo_days[category] and str(date) not in EXCLUDED


def dip(sales, table, category, sale_day, end_hour):
    """(dip, expected) over the rest of the sale day and the next AFTER_DAYS days; promotion days are skipped."""

    def sold(date, from_hour):
        return sum(table.get((category, date, h), 0.0) for h in range(from_hour, 24))

    total = expected_total = 0.0
    for k in range(AFTER_DAYS + 1):
        date, from_hour = sale_day + day(k), end_hour if k == 0 else 0
        if (k > 0 and not sales.ordinary(category, date)) or date > sales.last:
            continue
        base = [date + day(7 * w) for w in (-4, -3, -2, 2, 3, 4)]
        base = [b for b in base if sales.ordinary(category, b)]
        if not base:
            continue
        expected = sum(sold(b, from_hour) for b in base) / len(base)
        total += expected - sold(date, from_hour)
        expected_total += expected
    return total, expected_total


def margin_needed(discount, extra, moved):
    left = extra - max(0.0, moved)
    return f"{discount / (left + discount):.0%}" if left > 0 else "never"


def run(sales, measure):
    table = defaultdict(float)
    for r in sales.hours:
        table[(r.category, r.d, r.h)] = float(getattr(r, measure))

    rows, fakes = [], []
    for p in sales.flash:
        category, date, end = p.scope_category, p.starts_at_utc.date(), p.ends_at_utc.hour or 24
        value, expected = dip(sales, table, category, date, end)
        rows.append((p.promo_code, int(p.discount_pct), value, expected))
        options = [date + day(7 * w) for w in range(-8, 9) if abs(w) >= 2]
        options = [o for o in options if all(sales.ordinary(category, o - day(j)) for j in range(AFTER_DAYS + 1))]
        assert options, f"no fake date for {p.promo_code}"
        fakes.append([dip(sales, table, category, o, end)[0] for o in options])

    rng = random.Random(SEED)
    draws = [[rng.choice(f) for f in fakes] for _ in range(SETS)]
    print(f"\n== measure: {measure} sales")
    print("RESULT discount sales extra_ghs after_expected_ghs moved_ghs low95 high95 moved_share_of_extra "
          "breakeven_before breakeven_if_moved breakeven_high")
    for level in LEVELS:
        idx = [i for i, r in enumerate(rows) if level == "all" or r[1] == level]
        actual, expected = sum(rows[i][2] for i in idx), sum(rows[i][3] for i in idx)
        fake = [sum(s[i] for i in idx) for s in draws]
        mean = sum(fake) / len(fake)
        sd = (sum((x - mean) ** 2 for x in fake) / (len(fake) - 1)) ** 0.5
        moved, low, high = actual - mean, actual - mean - 1.96 * sd, actual - mean + 1.96 * sd
        extra = sum(sales.extra[rows[i][0]] for i in idx)
        discount = sum(sales.discount[rows[i][0]] for i in idx)
        print(f"RESULT {level} {len(idx)} {extra:,.0f} {expected:,.0f} {moved:,.0f} {low:,.0f} {high:,.0f} "
              f"{moved / extra:.1%} {margin_needed(discount, extra, 0)} {margin_needed(discount, extra, moved)} "
              f"{margin_needed(discount, extra, high)}")
    print(f"RESULT fake-date average dip (method bias), all sales: {sum(sum(s) for s in draws) / SETS:,.0f}")
    print(f"RESULT sales with sales below normal afterwards: {sum(r[2] > 0 for r in rows)} of {len(rows)}")

    # How much of the 40 % result rests on the largest sales.
    hit = [i for i, r in enumerate(rows) if r[1] == 40]
    each = sorted(rows[i][2] - sum(fakes[i]) / len(fakes[i]) for i in hit)
    total, extra = sum(each), sum(sales.extra[rows[i][0]] for i in hit)
    print(f"RESULT 40 % off: moved above zero in {sum(x > 0 for x in each)} of {len(each)} sales; share "
          f"{total / extra:.0%}; without the largest {(total - each[-1]) / extra:.0%}; "
          f"without the largest two {(total - each[-1] - each[-2]) / extra:.0%}")


def main():
    spark = SparkSession.builder.appName("kk-moved-sales").config("spark.eventLog.enabled", "false").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sales = Sales(spark)
    print(f"data {sales.first}..{sales.last}; flash sales {len(sales.flash)}")
    for measure in ("delivered", "kept"):
        run(sales, measure)
    spark.stop()


if __name__ == "__main__":
    main()
