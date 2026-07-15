# Databricks notebook source
path = "abfss://landing-zone-2@ecomm1yaswanth.dfs.core.windows.net"


# COMMAND ----------

from pyspark.sql.functions import col

# Read Silver from ADLS
silver_users = spark.read.format("delta").load(f"{path}/silver/users")
silver_buyers = spark.read.format("delta").load(f"{path}/silver/buyers")
silver_sellers = spark.read.format("delta").load(f"{path}/silver/sellers")
silver_countries = spark.read.format("delta").load(f"{path}/silver/countries")

# Join all tables on country
comprehensive_table = (
    silver_users
        .join(silver_countries, ["country"], "outer")
        .join(silver_buyers, ["country"], "outer")
        .join(silver_sellers, ["country"], "outer")
)

# Select key columns from each source
comprehensive_table = comprehensive_table.select(
    silver_users["country"].alias("Country"),

    # USERS (Silver)
    silver_users["account_age_group"].alias("Users_AccountAgeGroup"),
    silver_users["user_descriptor"].alias("Users_Descriptor"),

    # BUYERS (Silver)
    silver_buyers["buyers"].alias("Buyers_Total"),
    silver_buyers["topbuyers"].alias("Buyers_Top"),
    silver_buyers["female_to_male_ratio"].alias("Buyers_FemaleToMaleRatio"),
    silver_buyers["wishlist_to_purchase_ratio"].alias("Buyers_WishlistToPurchaseRatio"),
    silver_buyers["high_engagement"].alias("Buyers_HighEngagement"),

    # SELLERS (Silver)
    silver_sellers["nbsellers"].alias("Sellers_Total"),
    silver_sellers["seller_size_category"].alias("Sellers_SizeCategory"),
    silver_sellers["meansellerpassrate"].alias("Sellers_MeanPassRate"),

    # COUNTRIES (Silver)
    silver_countries["performance_indicator"].alias("Countries_PerformanceIndicator"),
    silver_countries["activity_level"].alias("Countries_ActivityLevel")
)

# Write Gold to ADLS
comprehensive_table.write.format("delta").mode("overwrite").save(
    f"{path}/gold/ecom_one_big_table"
)


# COMMAND ----------

