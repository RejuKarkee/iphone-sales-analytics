from pyspark.sql import SparkSession

from bronze_layer import bronze_ingestion
from silver_layer import (
    silver_sales_transform,
    silver_customers_transform,
    silver_products_transform,
    silver_stores_transform,
)
from gold_layer import (
    load_dim_customer,
    load_dim_product,
    load_dim_store,
    load_dim_date,
    load_fact_sales,
)


def main():
    spark = (
        SparkSession.builder
        .appName("iPhone Sales Analytics Pipeline")
        .enableHiveSupport()
        .getOrCreate()
    )

    spark.sql("CREATE DATABASE IF NOT EXISTS iphone_analytics")

    # Bronze Layer
    #calling the function and providing the arguments to be called.
    bronze_ingestion(spark, "hdfs:///data/spark/project/customers.csv", "customers")
    bronze_ingestion(spark, "hdfs:///data/spark/project/products.csv", "products")
    bronze_ingestion(spark, "hdfs:///data/spark/project/sales.csv", "sales")
    bronze_ingestion(spark, "hdfs:///data/spark/project/stores.csv", "stores")

    # Silver Layer
    #calling the function.
    silver_sales_transform(spark)
    silver_customers_transform(spark)
    silver_products_transform(spark)
    silver_stores_transform(spark)

    # Gold Layer
    #calling the function
    load_dim_customer(spark)
    load_dim_product(spark)
    load_dim_store(spark)
    load_dim_date(spark)
    load_fact_sales(spark)

    spark.stop()


if __name__ == "__main__":
    main()