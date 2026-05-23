from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
import pandas as pd
import numpy as np
import uuid
from datetime import datetime, timedelta, date
import os
import random
from sqlalchemy import create_engine
from uuid import uuid4
from io import StringIO
import psycopg2
from psycopg2 import sql
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


# Конфигурация генерации
NUM_TRANSACTIONS = 1000  # Количество транзакций
START_DATE = datetime(2026, 5, 1)
END_DATE = date.today()

#константы
schema = 'raw'
table = 'transactions'
TABLE_NAME = "raw.transactions"

# Словари данных
PRODUCTS = {
    101: ("Ноутбук", 850.00, "Электроника"),
    102: ("Смартфон", 650.00, "Электроника"),
    103: ("Наушники", 120.00, "Аксессуары"),
    104: ("Клавиатура", 85.00, "Аксессуары"),
    105: ("Монитор", 320.00, "Электроника"),
    106: ("Мышь", 45.00, "Аксессуары"),
    107: ("Чехол для телефона", 25.00, "Аксессуары"),
    108: ("Зарядное устройство", 35.00, "Аксессуары"),
    109: ("Настольная лампа", 55.00, "Дом"),
    110: ("Книга Python", 45.00, "Книги"),
}

PAYMENT_METHODS = ["card", "paypal", "google_pay", "apple_pay", "cash_on_delivery"]
DELIVERY_STATUSES = ["delivered", "shipped", "processing", "cancelled", "returned"]
COUNTRIES = ["Россия", "Казахстан", "Беларусь", "Узбекистан", "Армения"]
CITIES = {
    "Россия": ["Москва", "СПб", "Новосибирск", "Екатеринбург", "Казань"],
    "Казахстан": ["Алматы", "Нур-Султан", "Шымкент", "Караганда"],
    "Беларусь": ["Минск", "Гомель", "Могилёв"],
    "Узбекистан": ["Ташкент", "Самарканд", "Бухара"],
    "Армения": ["Ереван", "Гюмри"],
}

CUSTOMER_IDS = list(range(1001, 5001))  # 4000 постоянных клиентов

def random_date(start, end):
    """Генерация случайной даты между start и end"""
    return start + timedelta(seconds=random.randint(0, int((end - start).total_seconds())))


def generate_transactions(n):
    """Генерация данных транзакций"""
    transactions = []

    for i in range(n):
        transaction_id = str(uuid4())  # или просто i+1, но UUID более реалистичен
        customer_id = random.choice(CUSTOMER_IDS)
        print(random.choice(list(PRODUCTS.items())))
        product_id, (product_name, base_price, category) = random.choice(list(PRODUCTS.items()))
        quantity = random.randint(1, 3)

        # Дисконт (0-30% с шагом 5, только для некоторых транзакций)
        discount = random.choice([0, 0, 0, 0, 0.05, 0.10, 0.15, 0.20])  # 5 из 8 без скидки
        price = base_price * (1 - discount)
        total_amount = price * quantity

        # Случайная дата заказа
        order_date = datetime.now()
        #order_date = random_date(START_DATE, END_DATE)

        # Статус доставки коррелирует с датой: старые заказы чаще 'delivered'
        days_ago = (datetime.now() - order_date).days
        if days_ago > 30:
            status = random.choices(
                DELIVERY_STATUSES,
                weights=[0.85, 0.05, 0.05, 0.03, 0.02]
            )[0]
        elif days_ago > 7:
            status = random.choices(
                DELIVERY_STATUSES,
                weights=[0.60, 0.20, 0.15, 0.03, 0.02]
            )[0]
        else:
            status = random.choices(
                DELIVERY_STATUSES,
                weights=[0.20, 0.30, 0.40, 0.05, 0.05]
            )[0]

        # Платёж и страна
        payment_method = random.choice(PAYMENT_METHODS)
        country = random.choice(COUNTRIES)
        city = random.choice(CITIES[country])

        # Браузер/устройство (для аналитики)
        device = random.choices(
            ["Desktop", "Mobile", "Tablet"],
            weights=[0.45, 0.50, 0.05]
        )[0]

        transactions.append({
            "transaction_id": transaction_id,
            "customer_id": customer_id,
            "product_id": product_id,
            "product_name": PRODUCTS[product_id][0],
            "category": category,
            "quantity": quantity,
            "unit_price": round(price, 2),
            "total_amount": round(total_amount, 2),
            "discount_applied": discount,
            "order_date": order_date,
            "payment_method": payment_method,
            "delivery_status": status,
            "country": country,
            "city": city,
            "device_type": device
        })

    return pd.DataFrame(transactions)


def generate_and_save(**kwargs):
    ti = kwargs['ti']
    print(f"Генерация {NUM_TRANSACTIONS:,} транзакций...")
    df = generate_transactions(NUM_TRANSACTIONS)


    df["load_timestamp"] = datetime.now()
    df["source_system"] = "web_shop"
    batch_id = f"RAW_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    df["batch_id"] = batch_id


    df = df.sort_values("order_date").reset_index(drop=True)

    # Сохранение в CSV

    output_file = f"/tmp/output/raw_transactions_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    df.to_csv(output_file, index=False, encoding='utf-8')
    print("Сохранено в CSV")
    ti.xcom_push(key='output_file', value=output_file)
    print('Сохранено в XCOM')



def _copy_csv_to_pg(**kwargs):
    ti=kwargs['ti']

    file = ti.xcom_pull(key='output_file', task_ids='generate_task')
    print(file)
    df = pd.read_csv(file).to_dict(orient='records')
    pg_hook = PostgresHook(postgres_conn_id='pg_conn')
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    columns = df[0].keys()
    values = [[row[col] for col in columns] for row in df]

    execute_values(
        cursor,
        f"INSERT INTO {schema+'.'+table} ({', '.join(columns)}) VALUES %s",
        values
    )

    conn.commit()
    cursor.close()
    conn.close()



default_args = {
    'owner': 'Online_Store',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 18),
}

with DAG (
    dag_id='generate_csv_and_insert_pg',
    default_args=default_args,
    schedule_interval='30 * * * *',
    catchup=False
) as dag:

    generate_task = PythonOperator(
        task_id='generate_task',
        python_callable=generate_and_save,
        dag=dag,
    )

    copy_csv_to_pg = PythonOperator(
        task_id='copy_csv_to_pg',
        python_callable=_copy_csv_to_pg,
        dag=dag,
    )

    trigger_spark_to_minio = TriggerDagRunOperator(
        task_id='trigger_spark_to_minio',
        trigger_dag_id='pg_to_minio_dag',
        dag=dag,

    )


generate_task >> copy_csv_to_pg >> trigger_spark_to_minio
