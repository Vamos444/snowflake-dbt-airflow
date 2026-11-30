"""
PySpark Practice Dataset Generator
====================================
Generates 3 related CSV files totalling ~100M rows for PySpark optimization exercises:

  1. transactions.csv    (~80M rows)  — fact table, main large file
  2. customers.csv       (~10M rows)  — dimension table (broadcast join candidate)
  3. products.csv        (~500K rows) — small dimension (classic broadcast join)

Realistic e-commerce domain. Each file is written in chunks to keep memory low.

Optimization scenarios students can practice:
  - Broadcast join         : join transactions with products (small table)
  - Data skew              : a handful of "mega-sellers" have millions of rows
  - Shuffle / partitioning : repartition by customer_country before aggregation
  - Reading large CSV       : inferSchema=False + explicit schema + chunked reads
  - Predicate pushdown     : filter early before joins
"""

import csv
import random
import os
import sys
from datetime import date, timedelta

# ── reproducibility ──────────────────────────────────────────────────────────
SEED = 42
random.seed(SEED)

# ── output directory ─────────────────────────────────────────────────────────
OUT_DIR = os.path.join(os.path.dirname(__file__), "data")
os.makedirs(OUT_DIR, exist_ok=True)

# ── scale constants ──────────────────────────────────────────────────────────
NUM_CUSTOMERS    = 10_000_000   # 10M   -> customers.csv
NUM_PRODUCTS     = 500_000      # 500K  -> products.csv
NUM_TRANSACTIONS = 80_000_000  # 80M   -> transactions.csv
CHUNK_SIZE       = 500_000     # rows flushed per write cycle

# ── domain data ──────────────────────────────────────────────────────────────
COUNTRIES = [
    # intentionally skewed: US gets ~40 % of traffic (data-skew demo)
    "US", "US", "US", "US",
    "IN", "IN", "IN",
    "GB", "DE", "FR", "BR", "CA", "AU", "JP", "MX",
    "NG", "ZA", "SG", "ID", "KR",
]

CATEGORIES = [
    "Electronics", "Clothing", "Home & Kitchen", "Sports", "Books",
    "Toys", "Beauty", "Automotive", "Grocery", "Jewelry",
]

PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "upi", "bank_transfer", "crypto"]

STATUS_WEIGHTS = {
    "completed":  70,
    "pending":    15,
    "cancelled":   8,
    "refunded":    5,
    "failed":      2,
}
STATUS_POOL = [s for s, w in STATUS_WEIGHTS.items() for _ in range(w)]

DEVICE_TYPES = ["mobile", "desktop", "tablet"]

START_DATE = date(2022, 1, 1)
DATE_RANGE  = (date(2025, 12, 31) - START_DATE).days


# ── skew setup ───────────────────────────────────────────────────────────────
# 50 "mega-seller" products that together account for ~30 % of all transactions.
# This creates the data-skew problem students need to handle (salting, AQE, etc.)
MEGA_SELLER_COUNT  = 50
MEGA_SELLER_WEIGHT = 30          # % of transactions that land on mega-sellers
NORMAL_WEIGHT      = 100 - MEGA_SELLER_WEIGHT


def _random_date() -> str:
    return (START_DATE + timedelta(days=random.randint(0, DATE_RANGE))).isoformat()


def _progress(label: str, current: int, total: int) -> None:
    pct = current / total * 100
    bar = "#" * int(pct // 2)
    sys.stdout.write(f"\r  {label}: [{bar:<50}] {pct:5.1f}%  ({current:,}/{total:,})")
    sys.stdout.flush()


# ─────────────────────────────────────────────────────────────────────────────
# 1. products.csv
# ─────────────────────────────────────────────────────────────────────────────
def generate_products():
    path = os.path.join(OUT_DIR, "products.csv")
    print(f"\n[1/3] Generating products.csv  ({NUM_PRODUCTS:,} rows) ...")

    # First 50 products are the mega-sellers (skewed product_ids)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "product_id", "product_name", "category", "subcategory",
            "brand", "unit_price", "cost_price", "stock_quantity",
            "is_mega_seller", "launch_date", "rating", "review_count",
        ])
        for i in range(1, NUM_PRODUCTS + 1):
            is_mega = i <= MEGA_SELLER_COUNT
            category = CATEGORIES[i % len(CATEGORIES)]
            unit_price = round(random.uniform(5, 2000), 2)
            cost_price = round(unit_price * random.uniform(0.3, 0.75), 2)
            writer.writerow([
                i,
                f"Product_{i}",
                category,
                f"{category}_Sub_{(i % 5) + 1}",
                f"Brand_{random.randint(1, 2000)}",
                unit_price,
                cost_price,
                random.randint(0, 50_000),
                int(is_mega),
                _random_date(),
                round(random.uniform(1.0, 5.0), 1),
                random.randint(0, 100_000),
            ])
            if i % 100_000 == 0:
                _progress("products", i, NUM_PRODUCTS)
    _progress("products", NUM_PRODUCTS, NUM_PRODUCTS)
    print(f"\n  -> {path}")


# ─────────────────────────────────────────────────────────────────────────────
# 2. customers.csv
# ─────────────────────────────────────────────────────────────────────────────
def generate_customers():
    path = os.path.join(OUT_DIR, "customers.csv")
    print(f"\n[2/3] Generating customers.csv ({NUM_CUSTOMERS:,} rows) ...")

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "customer_id", "first_name", "last_name", "email",
            "country", "city", "age", "gender",
            "signup_date", "is_premium", "loyalty_points", "preferred_payment",
        ])
        chunk = []
        for i in range(1, NUM_CUSTOMERS + 1):
            country = random.choice(COUNTRIES)
            chunk.append([
                i,
                f"First_{i}",
                f"Last_{random.randint(1, 500_000)}",
                f"user_{i}@mail.com",
                country,
                f"City_{random.randint(1, 5000)}",
                random.randint(18, 75),
                random.choice(["M", "F", "O"]),
                _random_date(),
                random.randint(0, 1),
                random.randint(0, 100_000),
                random.choice(PAYMENT_METHODS),
            ])
            if len(chunk) >= CHUNK_SIZE:
                writer.writerows(chunk)
                chunk.clear()
                _progress("customers", i, NUM_CUSTOMERS)
        if chunk:
            writer.writerows(chunk)
    _progress("customers", NUM_CUSTOMERS, NUM_CUSTOMERS)
    print(f"\n  -> {path}")


# ─────────────────────────────────────────────────────────────────────────────
# 3. transactions.csv
# ─────────────────────────────────────────────────────────────────────────────
def generate_transactions():
    path = os.path.join(OUT_DIR, "transactions.csv")
    print(f"\n[3/3] Generating transactions.csv ({NUM_TRANSACTIONS:,} rows) ...")

    # Pre-build skewed product id pool:
    #   MEGA_SELLER_WEIGHT% chance -> one of the 50 mega-sellers
    #   rest                       -> any product
    mega_ids = list(range(1, MEGA_SELLER_COUNT + 1))

    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "transaction_id", "customer_id", "product_id", "transaction_date",
            "quantity", "unit_price", "discount_pct", "total_amount",
            "payment_method", "status", "device_type",
            "shipping_country", "warehouse_id",
        ])
        chunk = []
        for i in range(1, NUM_TRANSACTIONS + 1):
            # skewed product selection
            if random.randint(1, 100) <= MEGA_SELLER_WEIGHT:
                product_id = random.choice(mega_ids)
            else:
                product_id = random.randint(MEGA_SELLER_COUNT + 1, NUM_PRODUCTS)

            customer_id  = random.randint(1, NUM_CUSTOMERS)
            unit_price   = round(random.uniform(5, 2000), 2)
            quantity     = random.randint(1, 10)
            discount_pct = random.choice([0, 0, 0, 5, 10, 15, 20, 25])
            total_amount = round(unit_price * quantity * (1 - discount_pct / 100), 2)

            chunk.append([
                i,
                customer_id,
                product_id,
                _random_date(),
                quantity,
                unit_price,
                discount_pct,
                total_amount,
                random.choice(PAYMENT_METHODS),
                random.choice(STATUS_POOL),
                random.choice(DEVICE_TYPES),
                random.choice(COUNTRIES),
                random.randint(1, 200),
            ])
            if len(chunk) >= CHUNK_SIZE:
                writer.writerows(chunk)
                chunk.clear()
                _progress("transactions", i, NUM_TRANSACTIONS)
        if chunk:
            writer.writerows(chunk)
    _progress("transactions", NUM_TRANSACTIONS, NUM_TRANSACTIONS)
    print(f"\n  -> {path}")


# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 60)
    print(" PySpark Practice Dataset Generator")
    print("=" * 60)
    print(f" Output dir : {OUT_DIR}")
    print(f" Rows total : ~{NUM_CUSTOMERS + NUM_PRODUCTS + NUM_TRANSACTIONS:,}")
    print("=" * 60)

    generate_products()
    generate_customers()
    generate_transactions()

    print("\n" + "=" * 60)
    print(" Done! Files written to ./data/")
    print("=" * 60)
