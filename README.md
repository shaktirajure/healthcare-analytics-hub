# Healthcare Analytics Hub (PySpark + Local Lakehouse)

An end-to-end **healthcare ETL pipeline** built locally with **PySpark**, simulating a real
**Databricks + Snowflake** architecture. The project ingests multi-source healthcare datasets,
performs data cleaning, runs data quality checks, models fact/dimension tables, and writes logs
for every ETL step.

This project mirrors the architecture used in real healthcare analytics teams.

---

## 🚀 Architecture Overview

Raw Data → Bronze (ingest)
→ Silver (clean/normalize)
→ Gold (fact/dim + SCD2)
→ DQ Checks
→ Logging


### **Layers:**
- **Bronze**: Raw ingestion from CSV/JSON  
- **Silver**: Standardization, deduplication, type casting  
- **Gold**: Fact & dimension tables + SCD-2 simulation  
- **DQ Layer**: Null checks, schema checks, duplicate checks  
- **Logging**: Writes all events to `etl_logs.csv`  

---

## 🛠 Tech Stack

- **PySpark**
- **Local Parquet Lakehouse** (simulating Delta Lake)
- **Python**
- **CSV-based logging**
- **Modular ETL structure**

---

## 📂 Project Structure
healthcare_analytics_hub/
│
├── src/
│ ├── bronze_ingest.py
│ ├── silver_transform.py
│ ├── gold_model.py
│ ├── dq_checks.py
│ ├── logger.py
│ └── run_pipeline.py
│
├── data/
│ ├── raw/
│ ├── bronze/
│ ├── silver/
│ ├── gold/
│ └── etl_logs.csv
│
└── README.md


---

## ▶️ Running the Pipeline

Run the full ETL pipeline:

```bash
python src/run_pipeline.py


📊 Outputs
🟫 Bronze Layer

Raw → Parquet
data/bronze/patients/
data/bronze/claims/
data/bronze/labs/

⚪ Silver Layer

Cleaned datasets (deduped, normalized)

🟡 Gold Layer

dim_patient (SCD-2 fields included)

fact_claims

fact_labs

🧪 Data Quality Checks

Schema check

Null validation

Duplicate detection

Row count checks

📝 Logs

Every ETL step recorded in:
data/etl_logs.csv


Sample Log Output
timestamp,step_name,status,row_count,message
2025-12-01T17:30:33,bronze_patients,SUCCESS,,
2025-12-01T17:30:34,silver_patients,SUCCESS,3,
2025-12-01T17:30:35,DQ_schema_patients,SUCCESS,3,
2025-12-01T17:30:36,gold_fact_claims,SUCCESS,,

