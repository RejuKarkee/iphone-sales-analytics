# Architecture Diagram (Logical)

Data Flow:

CSV Files\
        ↓ \
Bronze Layer (Raw Hive Tables)\
        ↓\
Silver Layer (Cleaned + Partitioned)\
        ↓\
Gold Layer (Star Schema)

---

## Layers Explained

### Bronze
- Raw ingestion
- No transformations
- Source of truth

### Silver
- Data cleaning
- Type casting
- Partitioning

### Gold
- Business layer
- Fact & dimension tables
- Optimized for reporting

---

## Storage Format
- All layers stored in Parquet format
- Partitioning applied on date columns

---

## Key Design Decisions
- Medallion architecture for scalability
- Partitioning for performance
- Star schema for analytics efficiency