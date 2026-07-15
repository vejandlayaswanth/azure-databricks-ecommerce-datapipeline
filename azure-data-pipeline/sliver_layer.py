# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder.appName("EcomDataPipeline").getOrCreate()



# COMMAND ----------

path = "abfss://landing-zone-2@ecomm1yaswanth.dfs.core.windows.net"

# COMMAND ----------

# Read Bronze from ADLS
users_data = spark.read.format("delta").load(f"{path}/bronze/users")

# Normalize country codes
users_data = users_data.withColumn("countrycode", upper(col("countrycode")))

# COMMAND ----------

# Map language codes to full names
users_data = users_data.withColumn("language_full",
    expr("CASE WHEN language = 'EN' THEN 'English' " +
         "WHEN language = 'FR' THEN 'French' ELSE 'Other' END"))


# COMMAND ----------

# Standardize gender values
users_data = users_data.withColumn("gender",
    when(col("gender").startswith("M"), "Male")
    .when(col("gender").startswith("F"), "Female")
    .otherwise("Other"))

# COMMAND ----------

# Clean civility titles
users_data = users_data.withColumn("civilitytitle_clean",
    regexp_replace("civilitytitle", "(Mme|Ms|Mrs)", "Ms"))

# COMMAND ----------

# Derive account age and categorize
users_data = users_data.withColumn("account_age_years", round(col("seniority") / 365, 2))
users_data = users_data.withColumn("account_age_group",
    when(col("account_age_years") < 1, "New")
    .when((col("account_age_years") >= 1) & (col("account_age_years") < 3), "Intermediate")
    .otherwise("Experienced"))

# COMMAND ----------

# Create unique user descriptor
users_data = users_data.withColumn("user_descriptor",
    concat(col("gender"), lit("_"), col("countrycode"), lit("_"),
           expr("substring(civilitytitle_clean, 1, 3)"), lit("_"),
           col("language_full")))

# COMMAND ----------

users_data.show()

# COMMAND ----------

# Write Silver to ADLS
users_data.write.format("delta").mode("overwrite").save(f"{path}/silver/users")


# COMMAND ----------

buyers_data = spark.read.format("delta").load(f"{path}/bronze/buyers")

# Cast integer and decimal columns
integer_columns = [
    'buyers', 'topbuyers', 'femalebuyers', 'malebuyers',
    'totalproductsbought', 'totalproductswished', 'totalproductsliked'
]

for col_name in integer_columns:
    buyers_data = buyers_data.withColumn(col_name, col(col_name).cast(IntegerType()))


# COMMAND ----------

# Normalize country names
buyers_data = buyers_data.withColumn("country", initcap(col("country")))

# Calculate business metrics
buyers_data = buyers_data.withColumn(
    "female_to_male_ratio",
    round(col("femalebuyers") / (col("malebuyers") + 1), 2)
)

# COMMAND ----------

buyers_data = buyers_data.withColumn(
    "wishlist_to_purchase_ratio",
    round(col("totalproductswished") / (col("totalproductsbought") + 1), 2)
)

buyers_data = buyers_data.withColumn(
    "high_engagement",
    when(col("boughtperwishlistratio") > 0.5, True).otherwise(False)
)


# COMMAND ----------

# Write Silver to ADLS
buyers_data.write.format("delta").mode("overwrite").save(f"{path}/silver/buyers")

# COMMAND ----------

# Read Bronze from ADLS
sellers_data = spark.read.format("delta").load(f"{path}/bronze/sellers")

# COMMAND ----------

# Type casting, normalization
sellers_data = sellers_data.withColumn("country", initcap(col("country")))
sellers_data = sellers_data.withColumn("sex", upper(col("sex")))

# Categorize by seller count
sellers_data = sellers_data.withColumn(
    "seller_size_category",
    when(col("nbsellers") < 500, "Small")
    .when((col("nbsellers") >= 500) & (col("nbsellers") < 2000), "Medium")
    .otherwise("Large")
)

# COMMAND ----------

# Fill null pass rates with average
mean_pass_rate = sellers_data.select(
    round(avg("meansellerpassrate"), 2).alias("avg")
).collect()[0]["avg"]

sellers_data = sellers_data.withColumn(
    "meansellerpassrate",
    when(col("meansellerpassrate").isNull(), mean_pass_rate)
    .otherwise(col("meansellerpassrate"))
)

# COMMAND ----------

# Write Silver to ADLS
sellers_data.write.format("delta").mode("overwrite").save(f"{path}/silver/sellers")

# COMMAND ----------

# Read Bronze from ADLS
countries_data = spark.read.format("delta").load(f"{path}/bronze/countries")

# COMMAND ----------

# Normalize country names
countries_data = countries_data.withColumn("country", initcap(col("country")))

# Safe cast numeric columns (avoid '11.0' → BIGINT error)
countries_data = countries_data.withColumn(
    "toptotalproductssold_int",
    expr("try_cast(toptotalproductssold AS DOUBLE)")
)

countries_data = countries_data.withColumn(
    "toptotalproductslisted_int",
    expr("try_cast(toptotalproductslisted AS DOUBLE)")
)

countries_data = countries_data.withColumn(
    "meanofflinedays_int",
    expr("try_cast(meanofflinedays AS DOUBLE)")
)

# Performance indicator
countries_data = countries_data.withColumn(
    "performance_indicator",
    round(col("toptotalproductssold_int") / (col("toptotalproductslisted_int") + 1), 2)
)

# Activity level classification
countries_data = countries_data.withColumn(
    "activity_level",
    when(col("meanofflinedays_int") < 30, "Highly Active")
    .when((col("meanofflinedays_int") >= 30) & (col("meanofflinedays_int") < 60), "Moderately Active")
    .otherwise("Low Activity")
)

# Write Silver to ADLS
countries_data.write.format("delta").mode("overwrite").save(f"{path}/silver/countries")


# COMMAND ----------

