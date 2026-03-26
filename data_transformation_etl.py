#!/usr/bin/env python
# coding: utf-8

# In[1]:


from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, DataType


# In[2]:


import os
os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += ";C:\\hadoop\\bin"


# In[3]:


spark = SparkSession.builder.appName('MyFirstSparkApp').config("spark.sql.shuffle.partitions","8").getOrCreate()


# In[4]:


spark.sparkContext.setLogLevel("WARN")


# In[5]:


orders_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True)
])

orders_raw = spark.read.csv("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw/orders.csv", header=True, schema=orders_schema)

orders_raw.show()


# In[6]:


customer_raw = spark.read.json("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw/customers.json")
customer_raw.count()


# In[7]:


products_raw = spark.read.csv("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/data/raw/products.csv", header=True, inferSchema=True)
products_raw.count()


# In[8]:


orders_clean = orders_raw.dropna(subset=["order_id","customer_id","product_id","quantity"])
orders_clean.show()


# In[9]:


orders_dedup = orders_clean.dropDuplicates(["order_id"])
orders_dedup = orders_dedup.withColumn("status", F.lower(F.trim(F.col("status"))))
orders_dedup = orders_dedup.withColumn("order_date",F.to_date(F.col("order_date"),"yyyy-MM-dd"))
orders_dedup.count()


# In[10]:


orders_active = orders_dedup.filter(F.col("status") != "cancelled")

print(f"After cleaning: {orders_active.count()}")


# In[11]:


orders_with_products = orders_active.join(
    products_raw.select("product_id","product_name","category","unit_price"),
    on="product_id",
    how="left")

orders_with_products.show()


# In[12]:


orders_enriched = orders_with_products.join(
    customer_raw.select("customer_id","name","city"),
    on="customer_id",
    how="left"
)
orders_enriched.show()


# In[13]:


orders_enriched = orders_enriched.withColumn("revenue",F.round(F.col("quantity")*F.col("unit_price"),2))

orders_enriched.show()


# In[14]:


daily_category_wages = orders_enriched.groupBy("order_date","category").agg(F.sum("revenue").alias("daily_revenue"),F.count("order_id").alias("order_count"))

daily_category_wages.show()


# In[15]:


window_function = Window.partitionBy("category").orderBy("order_date").rowsBetween(Window.unboundedPreceding,Window.currentRow)

daily_category_revenue = daily_category_wages.withColumn("running_revenue",F.round(F.sum("daily_revenue").over(window_function),2))

daily_category_revenue.show()


# In[16]:


customer_ltv = orders_enriched.groupBy("customer_id","name","city").agg(F.round(F.sum("revenue"),2).alias("customer_ltv"))
customer_ltv.show()


# In[17]:


window_city = Window.partitionBy("city").orderBy(F.desc("customer_ltv"))
customer_ltv = customer_ltv.withColumn("rank",F.rank().over(window_city))

customer_ltv.show()


# In[21]:


orders_enriched.write.mode("overwrite").partitionBy("order_date").parquet("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/results/orders_enriched")
daily_category_revenue.write.mode("overwrite").parquet("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/results/daily_category_revenue")

customer_ltv.write.mode("overwrite").parquet("C:/Users/kisho/OneDrive/Desktop/SparkLearningProjects/results/customer_ltv")






