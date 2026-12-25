"""Member 1: generate two realistic input batches with deliberate defects."""

import csv
import os
import random
from datetime import date, timedelta

from common import COLUMNS, RAW

random.seed(42)

CITIES = ["Bengaluru", "Mumbai", "Delhi", "Chennai", "Hyderabad", "Pune"]
CITY_WEIGHTS = [45, 15, 12, 10, 10, 8]
CATEGORIES = ["Electronics", "Fashion", "Grocery", "Home", "Beauty", "Sports"]


def rand_date(start, end):
    return start + timedelta(days=random.randint(0, (end - start).days))


def write(batch, name, rows, broken_lines=0):
    folder = f"{RAW}/{batch}"
    os.makedirs(folder, exist_ok=True)
    with open(f"{folder}/{name}.csv", "w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(COLUMNS[name])
        writer.writerows(rows)
        for index in range(broken_lines):
            writer.writerow(
                [f"BROKEN{index}"] + ["x"] * (len(COLUMNS[name]) + 2)
            )


def make_orders(first, n_orders, start, end):
    rows = []
    for order_number in range(first, first + n_orders):
        order_id = f"O{order_number:07d}"
        order_day = rand_date(start, end)
        customer_id = f"C{random.randint(1, 5000):05d}"
        city = random.choices(CITIES, CITY_WEIGHTS)[0]
        channel = random.choice(["web", "mobile_app"])
        product_ids = random.sample(range(1, 501), random.randint(1, 4))
        for product_number in product_ids:
            quantity = random.randint(1, 5)
            unit_price = round(random.uniform(50, 5000), 2)
            discount = round(
                quantity * unit_price * random.choice([0, 0, 0.05, 0.1]), 2
            )
            rows.append(
                [
                    order_id,
                    order_day.isoformat(),
                    customer_id,
                    f"P{product_number:04d}",
                    quantity,
                    unit_price,
                    discount,
                    channel,
                    city,
                ]
            )
    return rows


def dirty(rows):
    for row in random.sample(rows, int(len(rows) * 0.03)):
        kind = random.randint(1, 8)
        if kind == 1:
            row[0] = ""
        elif kind == 2:
            row[4] = random.choice(["-1", "0", "two", "1.5"])
        elif kind == 3:
            row[5] = random.choice(["0", "-10", "abc"])
        elif kind == 4:
            row[6] = "99999999"
        elif kind == 5:
            row[1] = random.choice(["2025-13-45", "not_a_date", ""])
        elif kind == 6:
            row[7] = "fax"
        elif kind == 7:
            row[2] = "C99999"
        elif row[1]:
            row[1] = "/".join(reversed(row[1].split("-")))

    rows += [list(row) for row in random.sample(rows, 500)]
    for row in random.sample(rows, 100):
        conflict = list(row)
        conflict[4] = 9
        rows.append(conflict)
    return rows


def payments_deliveries(orders, prefix):
    totals = {}
    dates = {}
    for row in orders:
        try:
            totals[row[0]] = (
                totals.get(row[0], 0) + int(row[4]) * float(row[5]) - float(row[6])
            )
            dates[row[0]] = date.fromisoformat(row[1])
        except (TypeError, ValueError):
            continue

    payments = []
    deliveries = []
    sequence = 0
    for order_id, order_day in dates.items():
        if not order_id:
            continue
        sequence += 1
        amount = round(max(totals.get(order_id, 0), 1), 2)
        if random.random() > 0.03:
            parts = [amount / 2, amount / 2] if random.random() < 0.05 else [amount]
            for part_number, part_amount in enumerate(parts):
                payments.append(
                    [
                        f"{prefix}PAY{sequence}-{part_number}",
                        order_id,
                        order_day.isoformat(),
                        random.choice(["upi", "card", "cod", "netbanking"]),
                        round(part_amount, 2),
                        random.choices(
                            ["success", "failed", "pending"], [94, 3, 3]
                        )[0],
                    ]
                )
        if random.random() > 0.04:
            dispatch_day = order_day + timedelta(days=random.randint(0, 2))
            status = random.choices(
                ["delivered", "in_transit", "returned"], [90, 7, 3]
            )[0]
            delivery_day = dispatch_day + timedelta(days=random.randint(1, 7))
            if random.random() < 0.005:
                delivery_day = dispatch_day - timedelta(days=2)
            deliveries.append(
                [
                    f"{prefix}DEL{sequence}",
                    order_id,
                    dispatch_day.isoformat(),
                    "" if status == "in_transit" else delivery_day.isoformat(),
                    status,
                    random.choice(["Delhivery", "BlueDart", "Ekart"]),
                ]
            )

    payments += [list(payment) for payment in random.sample(payments, 30)]
    payments.append(
        [f"{prefix}PAY-ORPHAN", "O9999999", "2025-01-01", "upi", 100, "success"]
    )
    return payments, deliveries


def main():
    customers = [
        [
            f"C{customer_number:05d}",
            f"Customer {customer_number}",
            f"c{customer_number}@mail.com",
            random.choices(CITIES, CITY_WEIGHTS)[0],
            random.choice(["regular", "premium", "new"]),
            rand_date(date(2022, 1, 1), date(2024, 12, 31)).isoformat(),
        ]
        for customer_number in range(1, 5001)
    ]
    products = [
        [
            f"P{product_number:04d}",
            f"Product {product_number}",
            random.choice(CATEGORIES),
            f"Brand{random.randint(1, 30)}",
            round(random.uniform(50, 5000), 2),
            random.choice(["Y", "Y", "Y", "N"]),
        ]
        for product_number in range(1, 501)
    ]

    batches = [
        ("batch_1", 1, 45000, date(2025, 1, 1), date(2025, 12, 31)),
        ("batch_2", 45001, 2000, date(2026, 1, 1), date(2026, 1, 7)),
    ]
    for batch, first, order_count, start, end in batches:
        orders = dirty(make_orders(first, order_count, start, end))
        payments, deliveries = payments_deliveries(orders, batch[-1])
        write(batch, "orders", orders, broken_lines=5)
        write(batch, "customers", customers)
        write(batch, "products", products)
        write(batch, "payments", payments)
        write(batch, "deliveries", deliveries)
        print(f"{batch} order lines: {len(orders)}")


if __name__ == "__main__":
    main()
