import csv
import random
from datetime import datetime, timedelta


OUTPUT_FILE = "data/raw/sales_data.csv"
NUM_ROWS = 1000
START_DATE = datetime(2023, 1, 1)
END_DATE = datetime(2023, 12, 31)


REGIONS = ["North", "South", "East", "West"]
CATEGORIES = {
    "Electronics": [("Laptop", 800, 1200), ("Smartphone", 400, 800), ("Headphones", 50, 200)],
    "Clothing": [("T-Shirt", 15, 30), ("Jeans", 30, 60), ("Jacket", 50, 100)],
    "Home": [("Table", 100, 300), ("Chair", 50, 150), ("Lamp", 20, 50)],
    "Books": [("Fiction", 10, 20), ("Non-Fiction", 15, 30), ("Comics", 5, 15)]
}

def generate_date(start, end):
    delta = end - start
    random_days = random.randint(0, delta.days)
    return start + timedelta(days=random_days)

def generate_data():
    header = ["OrderID", "OrderDate", "CustomerID", "Product", "Category", "Region", "Quantity", "UnitPrice", "Cost", "Discount"]
    data = []

    for i in range(NUM_ROWS):
        order_id = f"ORD-{10000 + i}"
        order_date = generate_date(START_DATE, END_DATE).strftime("%Y-%m-%d")
        customer_id = f"CUST-{random.randint(100, 200)}"
        
        category = random.choice(list(CATEGORIES.keys()))
        product_info = random.choice(CATEGORIES[category])
        product_name = product_info[0]
        base_price = random.uniform(product_info[1], product_info[2])
        
        unit_price = round(base_price, 2)
        cost = round(base_price * random.uniform(0.5, 0.8), 2) 
        
        region = random.choice(REGIONS)
        quantity = random.randint(1, 5)
        discount = round(random.choice([0, 0, 0, 0.05, 0.1, 0.15]), 2)

        if i > 0 and random.random() < 0.05:
            data.append(data[-1])
            continue

        if random.random() < 0.01:
            region = ""

        data.append([order_id, order_date, customer_id, product_name, category, region, quantity, unit_price, cost, discount])

    with open(OUTPUT_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(data)
    
    print(f"Generated {len(data)} rows in {OUTPUT_FILE}")

if __name__ == "__main__":
    generate_data()
