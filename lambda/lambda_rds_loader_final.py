import json
import boto3
import csv
import io
import pg8000

def lambda_handler(event, context):
    # ── CONFIG ──────────────────────────────────────────────────────
    secret_name = "ecommerce-rds-secret"
    bucket      = "ecommerce-data-lake-ry"
    region      = "ap-southeast-2"

    # ── GET RDS CREDENTIALS FROM SECRETS MANAGER ────────────────────
    sm_client = boto3.client("secretsmanager", region_name=region)
    secret    = sm_client.get_secret_value(SecretId=secret_name)
    creds     = json.loads(secret["SecretString"])

    host     = creds["host"]
    port     = int(creds["port"])
    dbname   = creds["dbname"]
    user     = creds["username"]
    password = creds["password"]

    # ── CONNECT TO RDS ───────────────────────────────────────────────
    conn = pg8000.connect(
        host=host, port=port, database=dbname,
        user=user, password=password
    )
    conn.autocommit = True
    cursor = conn.cursor()
    print("✅ Connected to RDS")

    # ── CREATE TABLES ────────────────────────────────────────────────
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS products (
            product_id   INT PRIMARY KEY,
            product_name VARCHAR(200),
            category     VARCHAR(100),
            price        NUMERIC(10,2),
            created_at   DATE
        )
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS customers (
            customer_id  INT PRIMARY KEY,
            first_name   VARCHAR(100),
            last_name    VARCHAR(100),
            email        VARCHAR(200),
            phone        VARCHAR(20),
            city         VARCHAR(100),
            signup_date  DATE,
            created_at   TIMESTAMP
        )
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id    INT PRIMARY KEY,
            customer_id INT,
            order_date  DATE,
            status      VARCHAR(50),
            created_at  TIMESTAMP
        )
    """)

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS order_items (
            item_id     INT PRIMARY KEY,
            order_id    INT,
            product_id  INT,
            quantity    INT,
            unit_price  NUMERIC(10,2),
            discount    NUMERIC(4,2),
            total_price NUMERIC(10,2)
        )
    """)
    print("✅ Tables created")

    # ── HELPER: LOAD CSV FROM S3 ─────────────────────────────────────
    s3 = boto3.client("s3", region_name=region)

    def load_csv(key):
        obj  = s3.get_object(Bucket=bucket, Key=key)
        body = obj["Body"].read().decode("utf-8")
        return list(csv.DictReader(io.StringIO(body)))

    # ── TRUNCATE EXISTING DATA ───────────────────────────────────────
    cursor.execute("TRUNCATE TABLE order_items")
    cursor.execute("TRUNCATE TABLE orders")
    cursor.execute("TRUNCATE TABLE customers")
    cursor.execute("TRUNCATE TABLE products")

    # ── LOAD PRODUCTS ────────────────────────────────────────────────
    products = load_csv("raw/products.csv")
    for r in products:
        cursor.execute(
            "INSERT INTO products VALUES (%s,%s,%s,%s,%s)",
            (int(r["product_id"]), r["product_name"], r["category"],
             float(r["price"]), r["created_at"])
        )
    print(f"✅ Loaded {len(products)} products")

    # ── LOAD CUSTOMERS ───────────────────────────────────────────────
    customers = load_csv("raw/customers.csv")
    for r in customers:
        cursor.execute(
            "INSERT INTO customers VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",
            (int(r["customer_id"]), r["first_name"], r["last_name"],
             r["email"], r["phone"], r["city"],
             r["signup_date"], r["created_at"])
        )
    print(f"✅ Loaded {len(customers)} customers")

    # ── LOAD ORDERS ──────────────────────────────────────────────────
    orders = load_csv("raw/orders.csv")
    for r in orders:
        cursor.execute(
            "INSERT INTO orders VALUES (%s,%s,%s,%s,%s)",
            (int(r["order_id"]), int(r["customer_id"]),
             r["order_date"], r["status"], r["created_at"])
        )
    print(f"✅ Loaded {len(orders)} orders")

    # ── LOAD ORDER ITEMS ─────────────────────────────────────────────
    order_items = load_csv("raw/order_items.csv")
    for r in order_items:
        cursor.execute(
            "INSERT INTO order_items VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (int(r["item_id"]), int(r["order_id"]), int(r["product_id"]),
             int(r["quantity"]), float(r["unit_price"]),
             float(r["discount"]), float(r["total_price"]))
        )
    print(f"✅ Loaded {len(order_items)} order items")

    cursor.close()
    conn.close()

    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "All data loaded successfully!",
            "products": len(products),
            "customers": len(customers),
            "orders": len(orders),
            "order_items": len(order_items)
        })
    }
