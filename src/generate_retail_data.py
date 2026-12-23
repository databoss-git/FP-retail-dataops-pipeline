import argparse
import os
import random
from datetime import datetime, timedelta
import psycopg2
from psycopg2.extras import execute_values

DB_CONFIG = {
    "host": os.getenv("OLTP_DB_HOST", "localhost"),
    "port": os.getenv("OLTP_DB_PORT", "5433"),
    "dbname": os.getenv("OLTP_DB_NAME", "retail_oltp"),
    "user": os.getenv("OLTP_DB_USER", "retail_user"),
    "password": os.getenv("OLTP_DB_PASSWORD", "retail_pass"),
}

PRODUCTS_CATALOG = [
    ("PRD-001", "Kopi Arabika Gayo 250g", "Beverages", 85000),
    ("PRD-002", "Teh Hijau Melati Premium", "Beverages", 45000),
    ("PRD-003", "Tumbler Stainless 500ml", "Accessories", 125000),
    ("PRD-004", "French Press Coffee Maker", "Equipment", 210000),
    ("PRD-005", "Gula Aren Organik 500g", "Ingredients", 35000),
    ("PRD-006", "Drip Bag Coffee Box (10s)", "Beverages", 65000),
]

CITIES = ["Jakarta Selatan", "Jakarta Pusat", "Bandung", "Surabaya", "Tangerang", "Bekasi"]
PAYMENT_METHODS = ["QRIS", "VIRTUAL_ACCOUNT", "CREDIT_CARD", "EWALLET"]


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS customers (
                customer_id VARCHAR(20) PRIMARY KEY,
                full_name VARCHAR(100) NOT NULL,
                email VARCHAR(100) NOT NULL,
                city VARCHAR(50),
                created_at TIMESTAMP NOT NULL
            );

            CREATE TABLE IF NOT EXISTS products (
                product_id VARCHAR(20) PRIMARY KEY,
                product_name VARCHAR(100) NOT NULL,
                category VARCHAR(50) NOT NULL,
                unit_price NUMERIC(12, 2) NOT NULL,
                stock_qty INT NOT NULL,
                updated_at TIMESTAMP NOT NULL
            );

            CREATE TABLE IF NOT EXISTS orders (
                order_id VARCHAR(30) PRIMARY KEY,
                customer_id VARCHAR(20) REFERENCES customers(customer_id),
                order_status VARCHAR(20) NOT NULL,
                payment_method VARCHAR(30) NOT NULL,
                discount_amount NUMERIC(12, 2) DEFAULT 0,
                total_amount NUMERIC(12, 2) NOT NULL,
                created_at TIMESTAMP NOT NULL,
                updated_at TIMESTAMP NOT NULL
            );

            CREATE TABLE IF NOT EXISTS order_items (
                order_item_id VARCHAR(35) PRIMARY KEY,
                order_id VARCHAR(30) REFERENCES orders(order_id),
                product_id VARCHAR(20) REFERENCES products(product_id),
                quantity INT NOT NULL,
                unit_price NUMERIC(12, 2) NOT NULL
            );
        """)

        # Seed katalog produk jika belum ada
        now = datetime.now()
        product_rows = [
            (pid, name, cat, price, random.randint(5, 100), now)
            for pid, name, cat, price in PRODUCTS_CATALOG
        ]
        execute_values(
            cur,
            """
            INSERT INTO products (product_id, product_name, category, unit_price, stock_qty, updated_at)
            VALUES %s
            ON CONFLICT (product_id) DO NOTHING;
            """,
            product_rows,
        )

        # Seed 50 pelanggan awal jika belum ada
        customer_rows = [
            (
                f"CUST-{i:04d}",
                f"Pelanggan {i}",
                f"customer{i}@example.com",
                random.choice(CITIES),
                now - timedelta(days=random.randint(10, 90)),
            )
            for i in range(1, 51)
        ]
        execute_values(
            cur,
            """
            INSERT INTO customers (customer_id, full_name, email, city, created_at)
            VALUES %s
            ON CONFLICT (customer_id) DO NOTHING;
            """,
            customer_rows,
        )
    conn.commit()


def generate_daily_transactions(conn, target_date_str: str, num_orders: int = 25):
    target_dt = datetime.strptime(target_date_str, "%Y-%m-%d")
    date_prefix = target_dt.strftime("%Y%m%d")

    orders_data = []
    items_data = []

    for i in range(1, num_orders + 1):
        order_id = f"ORD-{date_prefix}-{i:04d}"
        customer_id = f"CUST-{random.randint(1, 50):04d}"
        status = random.choices(
            ["PAID", "PENDING", "CANCELLED", "REFUNDED"],
            weights=[0.78, 0.12, 0.06, 0.04],
        )[0]
        payment_method = random.choice(PAYMENT_METHODS)

        # Pilih 1-3 item per transaksi
        selected_products = random.sample(PRODUCTS_CATALOG, k=random.randint(1, 3))
        subtotal = 0
        for idx, (pid, _, _, price) in enumerate(selected_products, start=1):
            qty = random.randint(1, 4)
            subtotal += price * qty
            items_data.append(
                (f"{order_id}-ITM-{idx}", order_id, pid, qty, price)
            )

        discount = random.choice([0, 0, 5000, 10000, 15000])
        total_amount = max(subtotal - discount, 0)
        order_ts = target_dt + timedelta(
            hours=random.randint(8, 22), minutes=random.randint(0, 59)
        )

        orders_data.append(
            (
                order_id,
                customer_id,
                status,
                payment_method,
                discount,
                total_amount,
                order_ts,
                order_ts,
            )
        )

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO orders (
                order_id, customer_id, order_status, payment_method,
                discount_amount, total_amount, created_at, updated_at
            )
            VALUES %s
            ON CONFLICT (order_id) DO UPDATE SET
                order_status = EXCLUDED.order_status,
                updated_at = EXCLUDED.updated_at;
            """,
            orders_data,
        )

        execute_values(
            cur,
            """
            INSERT INTO order_items (order_item_id, order_id, product_id, quantity, unit_price)
            VALUES %s
            ON CONFLICT (order_item_id) DO NOTHING;
            """,
            items_data,
        )

        # Simulasi update status transaksi H-1 yang tadinya PENDING menjadi PAID/CANCELLED
        prev_date = (target_dt - timedelta(days=1)).strftime("%Y-%m-%d")
        cur.execute(
            """
            UPDATE orders
            SET order_status = 'PAID',
                updated_at = %s
            WHERE DATE(created_at) = %s
              AND order_status = 'PENDING';
            """,
            (target_dt + timedelta(hours=2), prev_date),
        )

        # Simulasi pengurangan stok acak untuk memicu tiket stockout alert tim Operasional
        cur.execute(
            """
            UPDATE products
            SET stock_qty = GREATEST(stock_qty - %s, 0),
                updated_at = %s
            WHERE product_id = %s;
            """,
            (random.randint(1, 5), target_dt, random.choice(PRODUCTS_CATALOG)[0]),
        )

    conn.commit()
    print(f"[SUCCESS] Generated {len(orders_data)} orders for {target_date_str}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate Retail OLTP Data")
    parser.add_argument(
        "--date",
        type=str,
        default=datetime.now().strftime("%Y-%m-%d"),
        help="Target date in YYYY-MM-DD format",
    )
    parser.add_argument("--orders", type=int, default=25, help="Number of orders to generate")
    args = parser.parse_args()

    connection = psycopg2.connect(**DB_CONFIG)
    try:
        init_schema(connection)
        generate_daily_transactions(connection, args.date, args.orders)
    finally:
        connection.close()
