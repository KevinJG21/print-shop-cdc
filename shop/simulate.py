"""Stand-in for the shop's real traffic: writes a day of orders, status changes and edits.

Each simulated day:
  1. launches or discontinues products, and now and then changes a price
  2. a few customers move or change their email; a few accounts with no orders get deleted
  3. open orders move along: placed -> printing -> shipped -> delivered (or get cancelled),
     and sometimes an item is removed from an order that hasn't started printing
  4. new orders come in, from new and returning customers

Nothing here knows about CDC or the warehouse. It just writes to the shop database the way
the shop's own app would, and the pipeline has to notice.
"""

from __future__ import annotations

import csv
import math
import random
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal

from faker import Faker

from .db import ROOT

SEED_DIR = ROOT / "data" / "seed"

BASE_ORDERS_PER_DAY = 6.0
GROWTH_PER_YEAR = 0.5          # order volume grows 50% a year
WEEKDAY_FACTOR = [0.9, 0.9, 0.95, 1.0, 1.05, 1.2, 1.15]   # Mon..Sun
HOLIDAY_FACTOR = {11: 1.4, 12: 1.8}                       # November, December
CHANNELS = {"Etsy": 0.55, "Website": 0.2, "Instagram": 0.15, "Local": 0.1}
ITEMS_PER_ORDER = {1: 0.65, 2: 0.25, 3: 0.1}
RETURNING_SHARE = 0.3           # orders placed by an existing customer
SIGNUP_ONLY_SHARE = 0.15        # new accounts created without buying anything (yet)
SALE_CHANCE = 0.08              # a line sold at 10% off
FREE_SHIPPING_OVER = Decimal("35.00")

MOVE_RATE = 0.0006              # share of customers who move on a given day
EMAIL_CHANGE_RATE = 0.0003
ACCOUNT_DELETE_RATE = 0.004     # share of never-ordered accounts deleted per day
PRICE_CHANGE_RATE = 0.002       # per product per day
DISCONTINUE_RATE = 0.01         # chance per day that one product is retired
CANCEL_RATE = 0.04              # placed orders cancelled before printing
REMOVE_ITEM_RATE = 0.10         # placed multi-item orders that drop an item, per day


@dataclass
class DayStats:
    day: date
    new_orders: int = 0
    new_customers: int = 0
    status_changes: int = 0
    cancelled: int = 0
    items_removed: int = 0
    customers_moved: int = 0
    emails_changed: int = 0
    accounts_deleted: int = 0
    price_changes: int = 0
    products_launched: int = 0
    products_retired: int = 0


# ---------------------------------------------------------------------------
# Pure helpers (unit tested)
# ---------------------------------------------------------------------------

def expected_orders(day: date, start: date) -> float:
    years = max((day - start).days, 0) / 365
    return (BASE_ORDERS_PER_DAY * (1 + GROWTH_PER_YEAR * years)
            * WEEKDAY_FACTOR[day.weekday()] * HOLIDAY_FACTOR.get(day.month, 1.0))


def poisson(rng: random.Random, lam: float) -> int:
    # Knuth's method; fine for the small rates used here
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def weighted_choice(rng: random.Random, weights: dict):
    return rng.choices(list(weights), weights=list(weights.values()))[0]


def round_price(value: Decimal) -> Decimal:
    """Shop prices end in .00 or .50."""
    return (value * 2).quantize(Decimal("1"), rounding=ROUND_HALF_UP) / 2


def new_price(old: Decimal, rng: random.Random) -> Decimal:
    """Mostly increases (filament got pricier), sometimes a cut to move stock. Never the same price."""
    change = rng.uniform(0.03, 0.10) * (1 if rng.random() < 0.75 else -1)
    price = round_price(old * Decimal(str(1 + change)))
    if price == old:
        price = old + Decimal("0.50")
    return max(price, Decimal("3.00"))


def shipping_fee(channel: str, subtotal: Decimal) -> Decimal:
    if channel == "Local" or subtotal >= FREE_SHIPPING_OVER:
        return Decimal("0.00")
    return Decimal("4.99") if subtotal < 15 else Decimal("6.99")


def next_status(status: str, days_in_status: int, rng: random.Random, item_count: int = 1) -> str | None:
    """Where an open order goes today, or None if it stays put."""
    if status == "placed":
        if days_in_status >= 1 and rng.random() < CANCEL_RATE:
            return "cancelled"
        if days_in_status >= 3 or (days_in_status >= 1 and rng.random() < 0.6):
            return "printing"
    elif status == "printing":
        # big orders take longer on the printer
        needed = 1 + (item_count > 2)
        if days_in_status >= needed + 2 or (days_in_status >= needed and rng.random() < 0.7):
            return "shipped"
    elif status == "shipped":
        if days_in_status >= 7 or (days_in_status >= 2 and rng.random() < 0.4):
            return "delivered"
    return None


def at_random_time(day: date, rng: random.Random, start_hour: int = 7, end_hour: int = 23) -> datetime:
    seconds = rng.randint(start_hour * 3600, end_hour * 3600 - 1)
    return datetime.combine(day, time()) + timedelta(seconds=seconds)


def load_seed_csv(name: str) -> list[dict]:
    with open(SEED_DIR / name, newline="") as f:
        return list(csv.DictReader(f))


# ---------------------------------------------------------------------------
# The simulator
# ---------------------------------------------------------------------------

class ShopSimulator:
    def __init__(self, conn, seed: int = 7):
        self.conn = conn
        self.cur = conn.cursor()
        self.seed = seed
        self.rng = random.Random(seed)
        self.fake = Faker("en_US")
        self.catalog = load_seed_csv("products.csv")
        cities = load_seed_csv("cities.csv")
        self.cities = [(c["city"], c["state"]) for c in cities]
        self.city_weights = [int(c["weight"]) for c in cities]

    # -- calendar -----------------------------------------------------------
    def start_date(self) -> date | None:
        self.cur.execute("SELECT MIN(created_at) FROM dbo.products")
        first = self.cur.fetchone()[0]
        return first.date() if first else None

    def last_day(self) -> date | None:
        self.cur.execute("SELECT last_day FROM sim.clock WHERE id = 1")
        row = self.cur.fetchone()
        return row[0] if row else None

    def run(self, days: int, start: date | None = None) -> list[DayStats]:
        last = self.last_day()
        day = last + timedelta(days=1) if last else (start or date(2025, 1, 1))
        stats = []
        for _ in range(days):
            stats.append(self.simulate_day(day))
            day += timedelta(days=1)
        return stats

    def simulate_day(self, day: date) -> DayStats:
        # Seeded per day: the same seed and starting database always give the same day,
        # and separate `simulate` calls don't replay the same random numbers.
        self.rng.seed(f"{self.seed}:{day.isoformat()}")
        self.fake.seed_instance(f"{self.seed}:{day.isoformat()}")
        stats = DayStats(day)
        start = self.start_date() or day
        try:
            self._products(day, start, stats)
            self._customers(day, stats)
            self._progress_orders(day, stats)
            self._new_orders(day, start, stats)
            self.cur.execute(
                "MERGE sim.clock AS t USING (SELECT 1 AS id) s ON t.id = s.id "
                "WHEN MATCHED THEN UPDATE SET last_day = %s WHEN NOT MATCHED THEN INSERT VALUES (1, %s);",
                (day, day),
            )
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        return stats

    # -- products -------------------------------------------------------------
    def _products(self, day: date, start: date, stats: DayStats) -> None:
        self.cur.execute("SELECT sku FROM dbo.products")
        existing = {row[0] for row in self.cur.fetchall()}
        offset = (day - start).days
        for p in self.catalog:
            if p["sku"] not in existing and int(p["launch_day"]) <= offset:
                ts = at_random_time(day, self.rng, 8, 10)
                self.cur.execute(
                    "INSERT dbo.products (sku, product_name, category, material, list_price, filament_grams, "
                    "print_minutes, is_active, created_at, updated_at) VALUES (%s, %s, %s, %s, %s, %s, %s, 1, %s, %s)",
                    (p["sku"], p["product_name"], p["category"], p["material"], Decimal(p["list_price"]),
                     Decimal(p["filament_grams"]), int(p["print_minutes"]), ts, ts),
                )
                stats.products_launched += 1

        self.cur.execute("SELECT product_id, list_price FROM dbo.products WHERE is_active = 1 ORDER BY product_id")
        active = self.cur.fetchall()
        for product_id, price in active:
            if self.rng.random() < PRICE_CHANGE_RATE:
                self.cur.execute(
                    "UPDATE dbo.products SET list_price = %s, updated_at = %s WHERE product_id = %d",
                    (new_price(price, self.rng), at_random_time(day, self.rng, 8, 10), product_id),
                )
                stats.price_changes += 1

        if len(active) > 25 and self.rng.random() < DISCONTINUE_RATE:
            product_id = self.rng.choice(active)[0]
            self.cur.execute(
                "UPDATE dbo.products SET is_active = 0, updated_at = %s WHERE product_id = %d",
                (at_random_time(day, self.rng, 8, 10), product_id),
            )
            stats.products_retired += 1

    # -- customers ------------------------------------------------------------
    def _random_customer_ids(self, rate: float) -> list[int]:
        self.cur.execute("SELECT ISNULL(MAX(customer_id), 0) FROM dbo.customers")
        max_id = self.cur.fetchone()[0]
        k = poisson(self.rng, max_id * rate) if max_id else 0
        return self.rng.sample(range(1, max_id + 1), min(k, max_id))

    def _customers(self, day: date, stats: DayStats) -> None:
        for customer_id in self._random_customer_ids(MOVE_RATE):
            city, state = self.rng.choices(self.cities, weights=self.city_weights)[0]
            self.cur.execute(
                "UPDATE dbo.customers SET city = %s, state = %s, updated_at = %s "
                "WHERE customer_id = %d AND NOT (city = %s AND state = %s)",
                (city, state, at_random_time(day, self.rng), customer_id, city, state),
            )
            stats.customers_moved += self.cur.rowcount

        for customer_id in self._random_customer_ids(EMAIL_CHANGE_RATE):
            self.cur.execute("SELECT first_name, last_name FROM dbo.customers WHERE customer_id = %d", (customer_id,))
            row = self.cur.fetchone()
            if row:
                self.cur.execute(
                    "UPDATE dbo.customers SET email = %s, updated_at = %s WHERE customer_id = %d",
                    (self._email(*row), at_random_time(day, self.rng), customer_id),
                )
                stats.emails_changed += 1

        # privacy requests: only accounts that never ordered, so no order history is lost
        self.cur.execute(
            "SELECT c.customer_id FROM dbo.customers c "
            "WHERE NOT EXISTS (SELECT 1 FROM dbo.orders o WHERE o.customer_id = c.customer_id) ORDER BY c.customer_id"
        )
        never_ordered = [row[0] for row in self.cur.fetchall()]
        k = min(poisson(self.rng, len(never_ordered) * ACCOUNT_DELETE_RATE), len(never_ordered))
        for customer_id in self.rng.sample(never_ordered, k):
            self.cur.execute("DELETE dbo.customers WHERE customer_id = %d", (customer_id,))
            stats.accounts_deleted += 1

    def _email(self, first: str, last: str) -> str:
        domain = self.rng.choice(["example.com", "example.net", "example.org"])
        return f"{first}.{last}{self.rng.randint(1, 99999)}@{domain}".lower().replace(" ", "").replace("'", "")

    def _new_customer(self, ts: datetime) -> int:
        first, last = self.fake.first_name(), self.fake.last_name()
        city, state = self.rng.choices(self.cities, weights=self.city_weights)[0]
        while True:
            email = self._email(first, last)
            self.cur.execute("SELECT 1 FROM dbo.customers WHERE email = %s", (email,))
            if not self.cur.fetchone():
                break
        self.cur.execute(
            "INSERT dbo.customers (first_name, last_name, email, city, state, created_at, updated_at) "
            "OUTPUT inserted.customer_id VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (first, last, email, city, state, ts, ts),
        )
        return self.cur.fetchone()[0]

    def _returning_customer(self) -> int | None:
        self.cur.execute("SELECT ISNULL(MAX(customer_id), 0) FROM dbo.customers")
        max_id = self.cur.fetchone()[0]
        if not max_id:
            return None
        self.cur.execute(
            "SELECT TOP (1) customer_id FROM dbo.customers WHERE customer_id >= %d ORDER BY customer_id",
            (self.rng.randint(1, max_id),),
        )
        row = self.cur.fetchone()
        return row[0] if row else None

    # -- order lifecycle ----------------------------------------------------
    def _progress_orders(self, day: date, stats: DayStats) -> None:
        self.cur.execute(
            "SELECT o.order_id, o.status, "
            "       COALESCE(o.shipped_at, o.print_started_at, o.ordered_at) AS status_since, "
            "       (SELECT COUNT(*) FROM dbo.order_items i WHERE i.order_id = o.order_id) AS item_count "
            "FROM dbo.orders o WHERE o.status IN ('placed', 'printing', 'shipped') ORDER BY o.order_id"
        )
        moves: dict[str, list[int]] = {"printing": [], "shipped": [], "delivered": [], "cancelled": []}
        shrink: list[int] = []
        for order_id, status, since, item_count in self.cur.fetchall():
            target = next_status(status, (day - since.date()).days, self.rng, item_count)
            if target:
                moves[target].append(order_id)
            elif status == "placed" and item_count > 1 and self.rng.random() < REMOVE_ITEM_RATE:
                shrink.append(order_id)

        column = {"printing": "print_started_at", "shipped": "shipped_at",
                  "delivered": "delivered_at", "cancelled": "cancelled_at"}
        for target, order_ids in moves.items():
            for order_id in order_ids:
                ts = at_random_time(day, self.rng, 9, 21)
                self.cur.execute(
                    f"UPDATE dbo.orders SET status = %s, {column[target]} = %s, updated_at = %s WHERE order_id = %d",
                    (target, ts, ts, order_id),
                )
            stats.status_changes += len(order_ids)
        stats.cancelled = len(moves["cancelled"])

        for order_id in shrink:
            ts = at_random_time(day, self.rng)
            self.cur.execute(
                "DELETE dbo.order_items WHERE order_item_id = "
                "(SELECT MAX(order_item_id) FROM dbo.order_items WHERE order_id = %d)",
                (order_id,),
            )
            self._refresh_shipping(order_id, ts)
            stats.items_removed += 1

    def _refresh_shipping(self, order_id: int, ts: datetime) -> None:
        self.cur.execute(
            "SELECT o.channel, SUM(i.quantity * i.unit_price) FROM dbo.orders o "
            "JOIN dbo.order_items i ON i.order_id = o.order_id WHERE o.order_id = %d GROUP BY o.channel",
            (order_id,),
        )
        channel, subtotal = self.cur.fetchone()
        self.cur.execute(
            "UPDATE dbo.orders SET shipping_fee = %s, updated_at = %s WHERE order_id = %d",
            (shipping_fee(channel, subtotal), ts, order_id),
        )

    # -- new orders -----------------------------------------------------------
    def _new_orders(self, day: date, start: date, stats: DayStats) -> None:
        self.cur.execute(
            "SELECT product_id, list_price FROM dbo.products WHERE is_active = 1 ORDER BY product_id"
        )
        products = self.cur.fetchall()
        if not products:
            return
        # cheaper items sell more often
        weights = [1 / math.sqrt(float(price)) for _, price in products]

        n = poisson(self.rng, expected_orders(day, start))
        for ts in sorted(at_random_time(day, self.rng) for _ in range(n)):
            customer_id = self._returning_customer() if self.rng.random() < RETURNING_SHARE else None
            if customer_id is None:
                customer_id = self._new_customer(ts)
                stats.new_customers += 1

            channel = weighted_choice(self.rng, CHANNELS)
            lines = []
            picks = self.rng.choices(products, weights=weights, k=weighted_choice(self.rng, ITEMS_PER_ORDER))
            for product_id, price in picks:
                quantity = 1 if self.rng.random() < 0.8 else self.rng.randint(2, 4)
                unit_price = round_price(price * Decimal("0.9")) if self.rng.random() < SALE_CHANCE else price
                lines.append((product_id, quantity, unit_price))
            subtotal = sum(q * p for _, q, p in lines)

            self.cur.execute(
                "INSERT dbo.orders (customer_id, channel, status, shipping_fee, ordered_at, updated_at) "
                "OUTPUT inserted.order_id VALUES (%d, %s, 'placed', %s, %s, %s)",
                (customer_id, channel, shipping_fee(channel, subtotal), ts, ts),
            )
            order_id = self.cur.fetchone()[0]
            self.cur.executemany(
                "INSERT dbo.order_items (order_id, product_id, quantity, unit_price, updated_at) "
                "VALUES (%d, %d, %d, %s, %s)",
                [(order_id, product_id, quantity, unit_price, ts) for product_id, quantity, unit_price in lines],
            )
            stats.new_orders += 1

        # people who make an account (newsletter, wishlist) without buying
        for _ in range(poisson(self.rng, stats.new_customers * SIGNUP_ONLY_SHARE)):
            self._new_customer(at_random_time(day, self.rng))
            stats.new_customers += 1
