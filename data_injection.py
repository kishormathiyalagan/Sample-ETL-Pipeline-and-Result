from faker import Faker
import pandas as pd
import random, os

fake = Faker()
os.makedirs('C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw',exist_ok=True)
#os.makedirs('C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw',exist_ok=True)
#os.makedirs('C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw',exist_ok=True)

products = [{
        "product_id" : f'P{i:04d}',
        "product_name": fake.word().capitalize() + " " + random.choice(["Pro", "Lite", "Max", "Plus"]),
        "category": random.choice(["Electronics", "Clothing", "Books", "Home", "Sports"]),
        "unit_price": round(random.uniform(5.0, 500.0), 2)
        
    } for i in range(1,201)]

pd.DataFrame(products).to_csv("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw/products.csv",index=False)

customers = [{
        "customer_id":f'C{i:05d}',
        "name" : fake.name(),
        "email" : fake.email() if random.random() > 0.05 else None,
        "city": fake.city(),
        "signup_date" : str(fake.date_between(start_date="-3y", end_date="today"))
    } for i in range(1,5001)]

pd.DataFrame(customers).to_json('C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw/customers.json',orient="records",lines=True)

orders=[]

for i in range(1,100001):
    order = {
        "order_id":f'ORD{i:07d}',
        "customer_id":f'C{random.randint(1,5000):05d}',
        "product_id":f'P{random.randint(1,200):04d}',
        "quantity":random.randint(1,10) if random.random() > 0.5 else None,
        "order_date": str(fake.date_between(start_date="-1y",end_date="today")),
        "status":random.choice(['Completed','Pending','Cancelled',"COMPLETED",'completed'])
        }
    orders.append(order)

orders += random.sample(orders,500)
random.shuffle(orders)
pd.DataFrame(orders).to_csv("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw/orders.csv",index=False)
print("Data generated Successfully")