# Databricks notebook source
# MAGIC %md 
# MAGIC 
# MAGIC #### Importing Modules

# COMMAND ----------

from pyspark.sql.functions import * 
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC 
# MAGIC #### Silver Layer Script

# COMMAND ----------

# Configure these three keys in a Databricks secret scope named "adventureworks".
# Never put the actual service principal secret in source code.
account = "advsurajstorageaccount.dfs.core.windows.net"
scope = "adventureworks"
client_id = dbutils.secrets.get(scope=scope, key="client-id")
client_secret = dbutils.secrets.get(scope=scope, key="client-secret")
tenant_id = dbutils.secrets.get(scope=scope, key="tenant-id")

spark.conf.set(f"fs.azure.account.auth.type.{account}", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{account}", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{account}", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{account}", client_secret)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{account}", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")


# COMMAND ----------

dbutils.fs.ls("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/")

# COMMAND ----------

# MAGIC %md 
# MAGIC 
# MAGIC ##### Read Calander Data

# COMMAND ----------

df_calander = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Calendar/calendar.csv")

df_customers = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Customers/customers.csv")

df_product_categories = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Product_Categories/product_categories.csv")

df_product_subcategories = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Product_Subcategories/product_subcategories.csv")

df_products = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Products/products.csv")

df_returns = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Returns/returns.csv")

df_sales_2015 = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Sales_2015/sales_2015.csv")

df_sales_2016 = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Sales_2016/sales_2016.csv")

df_sales_2017 = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Sales_2017/sales_2017.csv")

df_territories = spark.read.format("csv").option("header", True).option("inferSchema", True).load("abfss://bronze@advsurajstorageaccount.dfs.core.windows.net/Territories/territories.csv")

# COMMAND ----------

# MAGIC %md 
# MAGIC 
# MAGIC #### Displaying all the tables

# COMMAND ----------

df_calander.show(5)

# COMMAND ----------

df_customers.show(5)

# COMMAND ----------

df_product_categories.show(5)

# COMMAND ----------

df_product_subcategories.show(5)

# COMMAND ----------

df_products.show(5)

# COMMAND ----------

df_returns.show(5)

# COMMAND ----------

df_sales_2015.show(5)

# COMMAND ----------

df_sales_2016.show(5)

# COMMAND ----------

df_sales_2017.show(5)

# COMMAND ----------

df_territories.show(5)

# COMMAND ----------

# MAGIC %md 
# MAGIC 
# MAGIC #### Data Transformation

# COMMAND ----------

df_calander = df_calander.withColumn("month", month(df_calander.Date)).withColumn("year", year(df_calander.Date))

# COMMAND ----------

df_calander.show(2)

# COMMAND ----------

# MAGIC %md 
# MAGIC 
# MAGIC #### Saving to silver layer

# COMMAND ----------

# Original standalone Calendar write is disabled because the next cell writes Calendar again.
# df_calander.write.format("parquet").mode("append").option("path", "abfss://silver@advsurajstorageaccount.dfs.core.windows.net/Calendar/").save()

# COMMAND ----------

# Append mode is preserved; rerunning the full notebook can duplicate data.
silver_path = "abfss://silver@advsurajstorageaccount.dfs.core.windows.net/"

datasets = {
    "Calendar": df_calander,
    "Customers": df_customers,
    "Product_Categories": df_product_categories,
    "Product_Subcategories": df_product_subcategories,
    "Products": df_products,
    "Returns": df_returns,
    "Sales_2015": df_sales_2015,
    "Sales_2016": df_sales_2016,
    "Sales_2017": df_sales_2017,
    "Territories": df_territories
}

for folder, df in datasets.items():

    df.write.format("parquet") \
        .mode("append") \
        .save(silver_path + folder + "/")

    print(f"{folder} successfully saved")
