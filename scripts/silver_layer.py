from pyspark.sql.functions import col, to_date
from pyspark.sql import SparkSession

def silver_sales_transform(spark):
    df = spark.table("iphone_analytics.bronze_sales")   #reads data from Hive Table from iphone_analytics database and creates a dataframe

    #cleaning the data and assigning a datatype
    clean_df = (
        df.withColumn("sale_id", col("sale_id").cast("int"))
        .withColumn("product_id", col("product_id").cast("int"))
        .withColumn("customer_id", col("customer_id").cast("int"))
        .withColumn("store_id", col("store_id").cast("int"))
        .withColumn("quantity", col("quantity").cast("int"))
        .withColumn("sale_date", to_date(col("sale_date")))
    )

    (
        clean_df.write
        .mode("overwrite")
        .partitionBy("sale_date")       #partitioning the table under sale_date for faster queries, less data scanning and scalable
        .format("parquet")
        .saveAsTable("iphone_analytics.silver_sales")   #creates Hive Table
    )
    return "silver_sales"


def silver_customers_transform(spark) -> str:
    df = spark.table("iphone_analytics.bronze_customers")

    clean_df = (
        df.withColumn("customer_id", col("customer_id").cast("int"))
    )

    (
        clean_df.write
        .mode("overwrite")
        .format("parquet")
        .saveAsTable("silver_customers")
    )

    return "silver_customers"

def silver_products_transform(spark) -> str:
    df = spark.table("iphone_analytics.bronze_products")

    clean_df = (
        df.withColumn("product_id", col("product_id").cast("int"))
        .withColumn("unit_price", col("unit_price").cast("int"))
    )

    (
        clean_df.write
        .mode("overwrite")
        .format("parquet")
        .saveAsTable("iphone_analytics.silver_products")
    )

    return "silver_products"

def silver_stores_transform(spark) -> str:
    df = spark.table("iphone_analytics.bronze_stores")

    clean_df = (
        df.withColumn("store_id", col("store_id").cast("int"))
    )

    (
        clean_df.write
        .mode("overwrite")
        .format("parquet")
        .saveAsTable("iphone_analytics.silver_stores")
    )

    return "silver_stores"
