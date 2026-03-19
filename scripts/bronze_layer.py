def bronze_ingestion(spark, csv_path, table_name):
    df = (
        spark.read                          #this will read using spark
        .option("header", "true")      #this means first row of CSV contains column names
        .csv(csv_path)                      #file path
    )

    (
        df.write                            #will start writing the dataframe
        .mode("overwrite")          #this will delete old data if table is already existed & replace with new data.
        .format("parquet")          #this will save data in parquet format
        .saveAsTable(f"iphone_analytics.bronze_{table_name}")   #this will creates Hive table on iphone_analytics database
    )

    return f"bronze_{table_name}"       #returns the function.