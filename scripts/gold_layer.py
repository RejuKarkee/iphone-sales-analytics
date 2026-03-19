from pyspark.sql.functions import col, year, month, dayofmonth

#creating a dimensional table at first
def load_dim_customer(spark):
    (
        spark.table("iphone_analytics.silver_customers") #it reads the data from silver tables
        .write
        .mode("overwrite")
        .format("parquet")
        .saveAsTable("iphone_analytics.dim_customer")
    )

    return "dim_customer"


def load_dim_product(spark):
    (
        spark.table("iphone_analytics.silver_products")
        .write
        .mode("overwrite")
        .format("parquet")
        .saveAsTable("iphone_analytics.dim_product")
    )

    return "dim_product"


def load_dim_store(spark):
    (
        spark.table("iphone_analytics.silver_stores")
        .write
        .mode("overwrite")
        .format("parquet")
        .saveAsTable("iphone_analytics.dim_store")
    )

    return "dim_store"

#creating dim_date with exacted data from sale_date column from silver_sales table.
def load_dim_date(spark):
    dim_date_df = (
        spark.table("iphone_analytics.silver_sales")
        .select("sale_date")                         #modify and extract data from this column
        .distinct()                                         #we don't want repeated values
        .withColumn("year", year("sale_date"))      #extracting and loading on year here
        .withColumn("month", month("sale_date"))    #extracting and loading on month here
        .withColumn("day", dayofmonth("sale_date"))     #extracting and loading on dayofmonth here
        .withColumnRenamed("sale_date", "date_key")     #reanaming the column
    )

    (
        dim_date_df.write                   #will start writing the dataframe
        .mode("overwrite")                  #this will delete old data if table is already existed & replace with new data.
        .format("parquet")                       #this will save data in parquet format
        .saveAsTable("iphone_analytics.dim_date")   #this will creates Hive table on iphone_analytics database
    )

    return "dim_date"

#loading the fact table with data from silver_sales table and partition by "date_key"
def load_fact_sales(spark):
    sales = spark.table("iphone_analytics.silver_sales")
    products = spark.table("iphone_analytics.silver_products")

    fact_df = (
        sales.join(products, "product_id")
        .withColumn("total_amount", col("quantity") * col("unit_price"))  #creating new column, multiplying values of two other column
        .select(
            "sale_id",
            "customer_id",
            "product_id",
            "store_id",
            col("sale_date").alias("date_key"),
             "quantity",
            "total_amount"
    )
    )
    (
        fact_df.write \
        .mode("overwrite") \
        .partitionBy("date_key") \
        .format("parquet") \
        .saveAsTable("iphone_analytics.fact_sales")

    )
    return "fact_sales"
