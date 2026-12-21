import random
from datetime import date
from decimal import Decimal

import pytest

from shop.simulate import expected_orders, new_price, next_status, poisson, round_price, shipping_fee


class FixedRandom(random.Random):
    """random() always returns the same value, so status rules can be tested exactly."""

    def __init__(self, value):
        super().__init__(0)
        self.value = value

    def random(self):
        return self.value


def test_order_volume_grows_and_peaks_in_december():
    start = date(2025, 1, 1)
    # same weekday, one year apart
    assert expected_orders(date(2026, 3, 4), start) > expected_orders(date(2025, 3, 5), start)
    # a December Wednesday beats a March Wednesday of the same year
    assert expected_orders(date(2025, 12, 3), start) > expected_orders(date(2025, 3, 5), start) * 1.5


@pytest.mark.parametrize("value, expected", [("9.24", "9.00"), ("9.25", "9.50"), ("9.74", "9.50"), ("9.76", "10.00")])
def test_prices_round_to_half_dollars(value, expected):
    assert round_price(Decimal(value)) == Decimal(expected)


def test_new_price_always_changes_and_stays_reasonable():
    rng = random.Random(1)
    for _ in range(500):
        old = Decimal("14.00")
        price = new_price(old, rng)
        assert price != old
        assert Decimal("12.00") <= price <= Decimal("16.00")
        assert price * 2 == (price * 2).to_integral_value()


def test_shipping_is_free_for_local_pickup_and_big_orders():
    assert shipping_fee("Local", Decimal("10")) == 0
    assert shipping_fee("Etsy", Decimal("35.00")) == 0
    assert shipping_fee("Etsy", Decimal("12.00")) == Decimal("4.99")
    assert shipping_fee("Website", Decimal("20.00")) == Decimal("6.99")


def test_placed_orders_wait_at_least_a_day():
    assert next_status("placed", 0, FixedRandom(0.0)) is None


def test_placed_orders_can_be_cancelled_before_printing():
    assert next_status("placed", 1, FixedRandom(0.01)) == "cancelled"


def test_placed_orders_always_start_printing_by_day_three():
    assert next_status("placed", 3, FixedRandom(0.99)) == "printing"


def test_big_orders_spend_longer_on_the_printer():
    lucky = FixedRandom(0.0)
    assert next_status("printing", 1, lucky, item_count=1) == "shipped"
    assert next_status("printing", 1, lucky, item_count=3) is None
    assert next_status("printing", 2, lucky, item_count=3) == "shipped"


def test_shipped_orders_are_delivered_within_a_week():
    assert next_status("shipped", 1, FixedRandom(0.0)) is None
    assert next_status("shipped", 7, FixedRandom(0.99)) == "delivered"


def test_finished_orders_stay_put():
    assert next_status("delivered", 30, FixedRandom(0.0)) is None
    assert next_status("cancelled", 30, FixedRandom(0.0)) is None


def test_poisson_mean_is_close_to_lambda():
    rng = random.Random(3)
    draws = [poisson(rng, 8.0) for _ in range(5000)]
    assert abs(sum(draws) / len(draws) - 8.0) < 0.2
