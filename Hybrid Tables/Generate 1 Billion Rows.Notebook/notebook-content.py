# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6bff0765-0ffd-4c03-be0e-eb908c63053d",
# META       "default_lakehouse_name": "AdventureWorksDB",
# META       "default_lakehouse_workspace_id": "5bb7e532-b8dc-4144-986f-8d0e5112c4ee",
# META       "known_lakehouses": [
# META         {
# META           "id": "6bff0765-0ffd-4c03-be0e-eb908c63053d"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql.functions import rand, col, randn, lit, concat_ws, expr, monotonically_increasing_id
from pyspark.sql.types import *
import random
from datetime import datetime, timedelta


# Field/Type definitions
schema = StructType([
    StructField("product_name", StringType()),
    StructField("product_category", StringType()),
    StructField("product_price", DoubleType()),
    StructField("quantity_sold", IntegerType()),
    StructField("customer_name", StringType()),
    StructField("customer_email", StringType()),
    StructField("purchase_date", DateType()),
    StructField("payment_method", StringType()),
    StructField("shipping_address", StringType()),
    StructField("profit_margin", DoubleType())
])

product_names = ["Laptop", "Smartphone", "Desk", "Chair", "Headphones", "Monitor", "Pen", "Notebook", "Tablet", "Printer"]
product_categories = ["Electronics", "Office Supplies", "Furniture", "Stationery"]
payment_methods = ["Credit Card", "PayPal", "Cash"]

start_date = datetime.strptime("01/01/2010", "%m/%d/%Y")
end_date = datetime.strptime("10/19/2025", "%m/%d/%Y")
date_range = (end_date - start_date).days

def random_date():
    return start_date + timedelta(days=random.randint(0, date_range))

def random_email(name):
    return f"{name.lower().replace(' ','.')}{random.randint(1,1000)}@example.com"

def random_address():
    return f"{random.randint(100,9999)} Main St, City, State, {random.randint(10000,99999)}"

def generate_row():
    pname = random.choice(product_names)
    pcat = random.choice(product_categories)
    price = round(random.uniform(0.99, 999.99), 2)
    qty = random.randint(1, 1000)
    cname = f"Customer {random.randint(100,99999)}"
    email = random_email(cname)
    pdate = random_date()
    paym = random.choice(payment_methods)
    saddr = random_address()
    purchase_price = round(random.uniform(0.5*price, 0.99*price), 2)
    margin = round((price - purchase_price) / price, 4)
    return (pname, pcat, price, qty, cname, email, pdate, paym, saddr, margin)

def gen_batch(batch_size):
    return [generate_row() for _ in range(batch_size)]

batch_size = 10**6
total_rows = 1000 * batch_size  # e.g., 1 Billion total


for offset in range(0, total_rows, batch_size):
    data = gen_batch(batch_size)
    df = spark.createDataFrame(data, schema)
    df.write.format("delta").mode("append").saveAsTable("sales_rawTransactions")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
