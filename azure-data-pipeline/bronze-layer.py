# Databricks notebook source
file_path="abfss://landing-zone-2@ecomm1yaswanth.dfs.core.windows.net/"
file_content = dbutils.fs.ls(file_path)
display(file_content)       

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("EcomDataPipeline").getOrCreate()



# COMMAND ----------

spark

# COMMAND ----------

spark.sql("SHOW CATALOGS").show()


# COMMAND ----------

spark.sql("USE CATALOG ecomm_db_yaswanth")
spark.sql("SHOW CATALOGS").show()


# COMMAND ----------

spark.sql("SELECT current_catalog()").show()


# COMMAND ----------


spark.sql("USE CATALOG ecomm_db_yaswanth")
spark.sql("USE SCHEMA bronze")

# Base ADLS Gen2 raw path
path = "abfss://landing-zone-2@ecomm1yaswanth.dfs.core.windows.net"

# COMMAND ----------


# USERS
user_data = spark.read.format("parquet").load(f"{path}/users-data-2/")

# COMMAND ----------

user_data.show()

# COMMAND ----------

user_data.write.format("delta").mode("overwrite").save(
    f"{path}/bronze/users"
)


# COMMAND ----------


buyers_data = spark.read.format("parquet").load(f"{path}/buyers-data-2/")

# COMMAND ----------

buyers_data.show()

# COMMAND ----------


buyers_data.write.format("delta").mode("overwrite").save(f"{path}/bronze/buyers")

# COMMAND ----------


sellers_data = spark.read.format("parquet").load(f"{path}/sellers-data-2/")

# COMMAND ----------

sellers_data.show()
    

# COMMAND ----------

sellers_data.write.format("delta").mode("overwrite").save(
    f"{path}/bronze/sellers"
)

# COMMAND ----------

countries_data = spark.read.format("parquet").load(f"{path}/countries-data-2")

# COMMAND ----------

countries_data.show()

# COMMAND ----------

countries_data.write.format("delta").mode("overwrite").save(
    f"{path}/bronze/countries"
)

# COMMAND ----------

