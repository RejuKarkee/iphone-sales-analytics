# iPhone Sales Analytics Project

## 📌 Overview
This project implements a Medallion Architecture (Bronze, Silver, Gold) using PySpark and Hive to process iPhone sales data.

The pipeline ingests raw CSV data, cleans and transforms it, and builds analytical tables for business reporting.

---

## Architecture

### Bronze Layer
- Raw data ingestion from CSV files
- Stored as Hive tables
- No transformations applied

### Silver Layer
- Data cleaning and type casting
- Null handling and formatting
- Partitioning by sale_date

### Gold Layer
- Star schema design:
  - Fact table: `fact_sales`
  - Dimension tables: `dim_customer`, `dim_product`, `dim_store`, `dim_date`
- Business-ready aggregated data

---

## Technologies Used
- PySpark
- Hive
- HDFS
- Parquet format

---

##  Pipeline Flow
1. Load raw CSV → Bronze tables
2. Clean & transform → Silver tables
3. Build dimensions & facts → Gold tables

---

##  Business Use Cases
- Revenue analysis by product
- Revenue analysis by store
- Time-based sales insights

---

##  Output
- Partitioned Parquet tables
- Optimized for analytics queries