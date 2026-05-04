# producer_ex2.py
import boto3
import json
import random
import time
import os
from datetime import datetime, timezone
from faker import Faker

# Configurar boto3 para que use el archivo local de credenciales (desde la raíz del proyecto)
os.environ['AWS_SHARED_CREDENTIALS_FILE'] = './aws_credentials'

fake = Faker("es_CO")

STREAM_NAME = "orders-stream"
REGION      = "us-east-1"

kinesis = boto3.client("kinesis", region_name=REGION)

PRODUCTS = [
    ("Laptop Pro", "Electronica", 1450.00),
    ("Monitor 4K", "Electronica", 520.00),
    ("Silla Ergonomica", "Muebles", 380.00),
    ("Escritorio Pie", "Muebles", 620.00),
    ("Camiseta Algodon", "Ropa", 35.00),
    ("Jean Clasico", "Ropa", 85.00),
    ("Python Avanzado", "Libros", 55.00),
    ("Arroz Premium 5kg", "Alimentos", 18.00),
    ("Auriculares BT", "Electronica", 120.00),
    ("Aceite de Oliva", "Alimentos", 22.00),
]

CITIES = ["Bogota", "Medellin", "Cali", "Barranquilla", "Bucaramanga",
          "Pereira", "Manizales", "Cartagena"]


def make_order(order_num: int) -> dict:
    product, category, price = random.choice(PRODUCTS)
    qty = random.randint(1, 5)
    customer_id = f"C{random.randint(1, 50):03d}"
    return {
        "order_id":    f"ORD-{order_num:05d}",
        "customer_id": customer_id,
        "product":     product,
        "category":    category,
        "quantity":    qty,
        "unit_price":  price,
        "total":       round(price * qty, 2),
        "city":        random.choice(CITIES),
        "event_ts":    datetime.now(timezone.utc).isoformat(),
    }


def produce_with_duplicates():
    print(f"Sending 180 original records + 20 duplicates to '{STREAM_NAME}'...")
    
    # 1. Enviar registros del 1 al 180
    for i in range(1, 181):
        record = make_order(i)
        try:
            kinesis.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(record),
                PartitionKey=record["customer_id"],
            )
            if i % 50 == 0:
                print(f"  [{i:>4}] Sent unique record")
        except Exception as e:
            print(f"  ERROR on record {i}: {e}")
        time.sleep(0.05)

    # 2. Enviar 20 duplicados (reutilizando order_id del 1 al 20)
    print("\nSending 20 duplicates (reusing ORD-00001 to ORD-00020)...")
    for i in range(1, 21):
        record = make_order(i) # Esto genera el mismo order_id pero contenido aleatorio
        try:
            kinesis.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(record),
                PartitionKey=record["customer_id"],
            )
            if i % 10 == 0:
                print(f"  [{i:>4}] Sent duplicate record")
        except Exception as e:
            print(f"  ERROR on duplicate {i}: {e}")
        time.sleep(0.05)

    print("\nDone. Sent 200 records in total (180 unique IDs).")


if __name__ == "__main__":
    produce_with_duplicates()
