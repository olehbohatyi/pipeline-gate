"""Generate the synthetic ERP-style datasets under data/synthetic/.

Deterministic: a fixed seed and no clock or locale input, so rerunning the script
reproduces the committed files byte for byte. All values are made up: names are
"Test Customer NNN", emails use example.com and phones use the fictional
+1-555-01xx range.

Usage: uv run python scripts/generate_synthetic_data.py [OUT_DIR]
"""

from __future__ import annotations

import csv
import json
import random
import sys
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

SEED = 20261215
N_CUSTOMERS = 40
N_ORDERS = 150
DEFAULT_OUT = Path(__file__).resolve().parent.parent / "data" / "synthetic"

COUNTRIES = ["DE", "FR", "NL", "PL", "IT", "ES"]
SEGMENTS = ["retail", "wholesale", "online"]
ORDER_STATUSES = ["open", "shipped", "invoiced"]
CHANNELS = ["web", "edi", "sales_rep"]
PRODUCTS = [
    (f"P{n:03d}", Decimal(price))
    for n, price in enumerate(
        ["4.99", "12.50", "19.90", "7.25", "99.00", "45.10", "3.35", "250.00", "15.75", "61.20"],
        start=1,
    )
]
CENT = Decimal("0.01")


def customers(rng: random.Random) -> list[dict[str, str]]:
    rows = []
    for n in range(1, N_CUSTOMERS + 1):
        created = date(2025, 1, 1) + timedelta(days=rng.randrange(0, 365))
        rows.append(
            {
                "customer_id": f"C{n:04d}",
                "customer_name": f"Test Customer {n:03d}",
                "email": f"customer{n:03d}@example.com",
                "phone": f"+1-555-01{n % 100:02d}",
                "country": rng.choice(COUNTRIES),
                "segment": rng.choice(SEGMENTS),
                "created_date": created.isoformat(),
            }
        )
    return rows


def sales_orders(rng: random.Random, customer_ids: list[str]) -> list[dict[str, str]]:
    # The last three customers never order, so joins have customers without orders.
    ordering = customer_ids[:-3]
    rows = []
    for n in range(1, N_ORDERS + 1):
        order_date = date(2026, 1, 1) + timedelta(days=rng.randrange(0, 181))
        rows.append(
            {
                "order_id": f"SO{n:05d}",
                "customer_id": rng.choice(ordering),
                "order_date": order_date.isoformat(),
                "status": rng.choice(ORDER_STATUSES),
                "sales_channel": rng.choice(CHANNELS),
            }
        )
    return rows


def order_items(rng: random.Random, order_ids: list[str]) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for order_id in order_ids:
        for line_no in range(1, rng.randint(1, 4) + 1):
            product_id, unit_price = rng.choice(PRODUCTS)
            quantity = rng.randint(1, 12)
            discount_pct = rng.choice([0, 0, 0, 5, 10])
            net = (unit_price * quantity * (100 - discount_pct) / 100).quantize(CENT)
            rows.append(
                {
                    "order_id": order_id,
                    "line_no": line_no,
                    "product_id": product_id,
                    "quantity": quantity,
                    "unit_price_eur": str(unit_price),
                    "discount_pct": discount_pct,
                    "net_value_eur": str(net),
                }
            )
    return rows


def write_csv(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_json_lines(path: Path, rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")


def generate(out_dir: Path) -> list[Path]:
    """Write all datasets into out_dir and return the written paths."""
    rng = random.Random(SEED)
    out_dir.mkdir(parents=True, exist_ok=True)
    cust = customers(rng)
    orders = sales_orders(rng, [c["customer_id"] for c in cust])
    items = order_items(rng, [o["order_id"] for o in orders])
    paths = [
        out_dir / "customers.csv",
        out_dir / "sales_orders.csv",
        out_dir / "order_items.json",
    ]
    write_csv(paths[0], cust)
    write_csv(paths[1], orders)
    write_json_lines(paths[2], items)
    return paths


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_OUT
    for p in generate(target):
        print(p)
