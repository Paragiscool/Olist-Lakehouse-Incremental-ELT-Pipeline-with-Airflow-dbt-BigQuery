#!/usr/bin/env python3
"""
Simulate Day-N Incremental Data Drops from Olist Brazilian E-Commerce Dataset.

This script partitions operational data into dated drops (e.g., Day-1, Day-2, Day-3)
and deliberately introduces attribute mutations to seller and product dimensions.
These mutations provide real state changes for downstream dbt SCD Type 2 snapshots
to track and validate valid_from / valid_to history.

Features:
- Partitions orders and items into incremental temporal windows.
- Injects realistic dimension mutations (e.g., seller city relocation, product recategorization).
- Provides self-contained mock data generation if raw Kaggle CSVs are not yet downloaded.
- Exports dated partitions with pipeline metadata columns (_extracted_at, _batch_id).
"""

import os
import sys
import argparse
import random
import datetime
import pandas as pd
import numpy as np
from pathlib import Path

# Seed for deterministic simulation
RANDOM_SEED = 42
random.seed(RANDOM_SEED)
np.random.seed(RANDOM_SEED)

MOCK_CITIES = [
    ("sao paulo", "SP", "01001"),
    ("rio de janeiro", "RJ", "20000"),
    ("belo horizonte", "MG", "30000"),
    ("curitiba", "PR", "80000"),
    ("porto alegre", "RS", "90000"),
    ("salvador", "BA", "40000"),
    ("brasilia", "DF", "70000"),
    ("campinas", "SP", "13000")
]

MOCK_CATEGORIES = [
    "beleza_saude",
    "informatica_acessorios",
    "cama_mesa_banho",
    "esporte_lazer",
    "moveis_decoracao",
    "utilidades_domesticas",
    "relogios_presentes",
    "telefonia",
    "automotivo",
    "brinquedos"
]

ORDER_STATUSES = ["delivered", "shipped", "invoiced", "processing", "canceled"]

def generate_mock_dataset(num_orders=500, num_sellers=50, num_products=80, num_customers=300):
    """Generates synthetic baseline Olist dataset for standalone execution and testing."""
    print(f"[+] Generating synthetic baseline Olist dataset ({num_orders} orders)...")
    
    # Sellers
    sellers = []
    for i in range(num_sellers):
        city, state, zip_prefix = random.choice(MOCK_CITIES)
        sellers.append({
            "seller_id": f"seller_{i:04d}",
            "seller_zip_code_prefix": zip_prefix,
            "seller_city": city,
            "seller_state": state
        })
    df_sellers = pd.DataFrame(sellers)

    # Products
    products = []
    for i in range(num_products):
        cat = random.choice(MOCK_CATEGORIES)
        products.append({
            "product_id": f"prod_{i:04d}",
            "product_category_name": cat,
            "product_name_lenght": random.randint(20, 60),
            "product_description_lenght": random.randint(100, 1000),
            "product_photos_qty": random.randint(1, 6),
            "product_weight_g": round(random.uniform(200, 8000), 2),
            "product_length_cm": random.randint(10, 80),
            "product_height_cm": random.randint(5, 50),
            "product_width_cm": random.randint(10, 60)
        })
    df_products = pd.DataFrame(products)

    # Customers
    customers = []
    for i in range(num_customers):
        city, state, zip_prefix = random.choice(MOCK_CITIES)
        customers.append({
            "customer_id": f"cust_{i:05d}",
            "customer_unique_id": f"uid_{random.randint(1, int(num_customers * 0.8)):05d}",
            "customer_zip_code_prefix": zip_prefix,
            "customer_city": city,
            "customer_state": state
        })
    df_customers = pd.DataFrame(customers)

    # Orders & Order Items
    base_date = datetime.datetime(2023, 1, 1, 10, 0, 0)
    orders = []
    order_items = []
    payments = []
    reviews = []

    for i in range(num_orders):
        order_id = f"order_{i:05d}"
        cust = random.choice(customers)
        order_date = base_date + datetime.timedelta(
            days=random.randint(0, 14),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59)
        )
        approved_at = order_date + datetime.timedelta(minutes=random.randint(5, 120))
        delivered_carrier = approved_at + datetime.timedelta(days=random.randint(1, 3))
        delivered_cust = delivered_carrier + datetime.timedelta(days=random.randint(2, 7))
        estimated_delivery = order_date + datetime.timedelta(days=12)

        status = random.choices(ORDER_STATUSES, weights=[0.85, 0.05, 0.04, 0.03, 0.03])[0]
        
        orders.append({
            "order_id": order_id,
            "customer_id": cust["customer_id"],
            "order_status": status,
            "order_purchase_timestamp": order_date.strftime("%Y-%m-%d %H:%M:%S"),
            "order_approved_at": approved_at.strftime("%Y-%m-%d %H:%M:%S") if status != "canceled" else None,
            "order_delivered_carrier_date": delivered_carrier.strftime("%Y-%m-%d %H:%M:%S") if status in ["shipped", "delivered"] else None,
            "order_delivered_customer_date": delivered_cust.strftime("%Y-%m-%d %H:%M:%S") if status == "delivered" else None,
            "order_estimated_delivery_date": estimated_delivery.strftime("%Y-%m-%d %H:%M:%S")
        })

        # Items per order (1 to 3 items)
        num_items = random.choices([1, 2, 3], weights=[0.75, 0.20, 0.05])[0]
        total_payment = 0.0

        for item_seq in range(1, num_items + 1):
            prod = random.choice(products)
            seller = random.choice(sellers)
            price = round(random.uniform(15.0, 350.0), 2)
            freight = round(random.uniform(10.0, 45.0), 2)
            total_payment += (price + freight)

            order_items.append({
                "order_id": order_id,
                "order_item_id": item_seq,
                "product_id": prod["product_id"],
                "seller_id": seller["seller_id"],
                "shipping_limit_date": (order_date + datetime.timedelta(days=5)).strftime("%Y-%m-%d %H:%M:%S"),
                "price": price,
                "freight_value": freight
            })

        # Payment
        pay_type = random.choices(["credit_card", "boleto", "voucher", "debit_card"], weights=[0.7, 0.2, 0.05, 0.05])[0]
        payments.append({
            "order_id": order_id,
            "payment_sequential": 1,
            "payment_type": pay_type,
            "payment_installments": random.randint(1, 10) if pay_type == "credit_card" else 1,
            "payment_value": round(total_payment, 2)
        })

        # Reviews
        if status == "delivered":
            reviews.append({
                "review_id": f"rev_{i:05d}",
                "order_id": order_id,
                "review_score": random.choices([1, 2, 3, 4, 5], weights=[0.1, 0.05, 0.1, 0.25, 0.5])[0],
                "review_comment_title": "Good purchase" if random.random() > 0.5 else None,
                "review_comment_message": "Delivered in good condition." if random.random() > 0.6 else None,
                "review_creation_date": (delivered_cust + datetime.timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S"),
                "review_answer_timestamp": (delivered_cust + datetime.timedelta(days=2)).strftime("%Y-%m-%d %H:%M:%S")
            })

    return {
        "sellers": df_sellers,
        "products": df_products,
        "customers": df_customers,
        "orders": pd.DataFrame(orders),
        "order_items": pd.DataFrame(order_items),
        "order_payments": pd.DataFrame(payments),
        "order_reviews": pd.DataFrame(reviews)
    }

def simulate_drops(dataset, output_dir: Path, days: int = 3, mutate_rate: float = 0.15):
    """
    Generates Day-1 to Day-N drops, with intentional dimension mutations
    applied in Day-2+ drops to test SCD Type 2 capture.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    df_orders = dataset["orders"].copy()
    df_orders["order_purchase_timestamp"] = pd.to_datetime(df_orders["order_purchase_timestamp"])
    df_orders = df_orders.sort_values("order_purchase_timestamp").reset_index(drop=True)

    # Split orders into N equal temporal chunks
    chunk_size = int(np.ceil(len(df_orders) / days))
    order_chunks = [df_orders.iloc[i * chunk_size : (i + 1) * chunk_size].copy() for i in range(days)]

    current_sellers = dataset["sellers"].copy()
    current_products = dataset["products"].copy()
    current_customers = dataset["customers"].copy()

    mutations_log = []

    for day_idx in range(1, days + 1):
        day_str = f"day_{day_idx:02d}"
        day_date = (datetime.date(2023, 1, 1) + datetime.timedelta(days=day_idx * 3)).strftime("%Y-%m-%d")
        day_dir = output_dir / day_str
        day_dir.mkdir(parents=True, exist_ok=True)

        batch_id = f"batch_{day_date.replace('-', '')}"
        extracted_at = f"{day_date} 06:00:00"

        # Apply mutations starting from Day 2
        if day_idx > 1:
            # Mutate Sellers (SCD2 trigger: city / state relocation)
            num_sellers_to_mutate = max(1, int(len(current_sellers) * mutate_rate))
            seller_indices = random.sample(range(len(current_sellers)), num_sellers_to_mutate)
            for s_idx in seller_indices:
                old_city = current_sellers.loc[s_idx, "seller_city"]
                old_state = current_sellers.loc[s_idx, "seller_state"]
                new_city, new_state, new_zip = random.choice([c for c in MOCK_CITIES if c[0] != old_city])
                
                current_sellers.loc[s_idx, "seller_city"] = new_city
                current_sellers.loc[s_idx, "seller_state"] = new_state
                current_sellers.loc[s_idx, "seller_zip_code_prefix"] = new_zip

                mutations_log.append({
                    "day": day_idx,
                    "dimension": "sellers",
                    "entity_id": current_sellers.loc[s_idx, "seller_id"],
                    "attribute": "seller_city",
                    "old_value": f"{old_city}, {old_state}",
                    "new_value": f"{new_city}, {new_state}"
                })

            # Mutate Products (SCD2 trigger: category reassignment or dimensions)
            num_prods_to_mutate = max(1, int(len(current_products) * mutate_rate))
            prod_indices = random.sample(range(len(current_products)), num_prods_to_mutate)
            for p_idx in prod_indices:
                old_cat = current_products.loc[p_idx, "product_category_name"]
                new_cat = random.choice([c for c in MOCK_CATEGORIES if c != old_cat])
                
                current_products.loc[p_idx, "product_category_name"] = new_cat
                current_products.loc[p_idx, "product_weight_g"] = round(current_products.loc[p_idx, "product_weight_g"] * 1.1, 2)

                mutations_log.append({
                    "day": day_idx,
                    "dimension": "products",
                    "entity_id": current_products.loc[p_idx, "product_id"],
                    "attribute": "product_category_name",
                    "old_value": old_cat,
                    "new_value": new_cat
                })

        # Orders for this drop
        day_orders = order_chunks[day_idx - 1].copy()
        order_ids_set = set(day_orders["order_id"])

        # Filter relational items
        day_items = dataset["order_items"][dataset["order_items"]["order_id"].isin(order_ids_set)].copy()
        day_payments = dataset["order_payments"][dataset["order_payments"]["order_id"].isin(order_ids_set)].copy()
        day_reviews = dataset["order_reviews"][dataset["order_reviews"]["order_id"].isin(order_ids_set)].copy()

        # Add technical metadata
        for df in [day_orders, day_items, day_payments, day_reviews, current_sellers, current_products, current_customers]:
            df["_extracted_at"] = extracted_at
            df["_batch_id"] = batch_id
            df["_drop_day"] = day_idx

        # Export CSVs
        day_orders.to_csv(day_dir / "olist_orders_dataset.csv", index=False)
        day_items.to_csv(day_dir / "olist_order_items_dataset.csv", index=False)
        day_payments.to_csv(day_dir / "olist_order_payments_dataset.csv", index=False)
        day_reviews.to_csv(day_dir / "olist_order_reviews_dataset.csv", index=False)
        current_sellers.to_csv(day_dir / "olist_sellers_dataset.csv", index=False)
        current_products.to_csv(day_dir / "olist_products_dataset.csv", index=False)
        current_customers.to_csv(day_dir / "olist_customers_dataset.csv", index=False)

        print(f"[OK] Generated {day_str} ({day_date}): {len(day_orders)} orders, {len(day_items)} items, "
              f"{len(current_sellers)} sellers, {len(current_products)} products.")

    # Save mutation audit summary
    if mutations_log:
        df_mutations = pd.DataFrame(mutations_log)
        mutations_path = output_dir / "scd2_mutation_audit.csv"
        df_mutations.to_csv(mutations_path, index=False)
        print(f"\n[*] Logged {len(mutations_log)} dimension mutations to {mutations_path}")
        print(df_mutations.head(10).to_string())

def main():
    parser = argparse.ArgumentParser(description="Generate simulated incremental drops from Olist dataset.")
    parser.add_argument("--days", type=int, default=3, help="Number of daily drops to simulate (default: 3).")
    parser.add_argument("--output-dir", type=str, default="data/drops", help="Output directory for generated drops.")
    parser.add_argument("--raw-dir", type=str, default=None, help="Directory containing original Kaggle CSVs (optional).")
    parser.add_argument("--sample-orders", type=int, default=1000, help="Number of sample orders if mocking.")
    parser.add_argument("--mutate-rate", type=float, default=0.15, help="Percentage of sellers/products to mutate per drop.")

    args = parser.parse_args()
    output_path = Path(args.output_dir)

    if args.raw_dir and Path(args.raw_dir).exists():
        print(f"[+] Loading raw Olist CSVs from {args.raw_dir}...")
        raw_p = Path(args.raw_dir)
        dataset = {
            "sellers": pd.read_csv(raw_p / "olist_sellers_dataset.csv"),
            "products": pd.read_csv(raw_p / "olist_products_dataset.csv"),
            "customers": pd.read_csv(raw_p / "olist_customers_dataset.csv"),
            "orders": pd.read_csv(raw_p / "olist_orders_dataset.csv"),
            "order_items": pd.read_csv(raw_p / "olist_order_items_dataset.csv"),
            "order_payments": pd.read_csv(raw_p / "olist_order_payments_dataset.csv"),
            "order_reviews": pd.read_csv(raw_p / "olist_order_reviews_dataset.csv"),
        }
    else:
        print("[!] No raw Kaggle CSV directory provided or found. Using built-in synthetic generator.")
        dataset = generate_mock_dataset(num_orders=args.sample_orders)

    simulate_drops(dataset, output_path, days=args.days, mutate_rate=args.mutate_rate)
    print("\n[SUCCESS] Incremental drops generated successfully.")

if __name__ == "__main__":
    main()
