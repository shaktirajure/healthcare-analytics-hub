# import os
# from pyspark.sql import SparkSession

# from bronze_ingest import ingest_patients, ingest_claims, ingest_labs
# from silver_transform import transform_patients, transform_claims, transform_labs
# from gold_model import build_dim_patient, build_fact_claims, build_fact_labs
# from dq_checks import check_nulls, check_schema, check_rowcount, check_duplicates

# spark = (
#     SparkSession.builder
#     .appName("ETLOrchestrationPipeline")
#     .config("spark.sql.shuffle.partitions", "4")
#     .getOrCreate()
# )

# SILVER_PATH = "./data/silver/"


# def run_dq_on_patients():
#     print("\n🔍 Running DQ checks on patients table...")

#     df = spark.read.parquet(SILVER_PATH + "patients")

#     # Schema Check
#     expected_cols = ["patient_id", "first_name", "last_name", "gender", "dob"]
#     schema_ok, missing = check_schema(df, expected_cols)
#     print("✔ Schema OK" if schema_ok else f"❌ Missing columns: {missing}")

#     # Null check
#     null_ok, null_count = check_nulls(df, "patient_id")
#     print("✔ No null patient_ids" if null_ok else f"❌ Null patient_ids: {null_count}")

#     # Duplicate check
#     dup_ok, dup_count = check_duplicates(df, ["patient_id"])
#     print("✔ No duplicates" if dup_ok else f"❌ Duplicate patient_ids: {dup_count}")

#     # Row count
#     row_ok, row_count = check_rowcount(df)
#     print("✔ Rows present:", row_count)


# if __name__ == "__main__":
#     print("\n🚀 Starting Full ETL Pipeline")

#     # Bronze Layer
#     ingest_patients()
#     ingest_claims()
#     ingest_labs()

#     # Silver Layer
#     transform_patients()
#     transform_claims()
#     transform_labs()

#     # Run DQ
#     run_dq_on_patients()

#     # Gold Layer
#     build_dim_patient()
#     build_fact_claims()
#     build_fact_labs()

#     print("\n🎉 Pipeline Completed Successfully!")

import os
from pyspark.sql import SparkSession

from bronze_ingest import ingest_patients, ingest_claims, ingest_labs
from silver_transform import transform_patients, transform_claims, transform_labs
from gold_model import build_dim_patient, build_fact_claims, build_fact_labs
from dq_checks import check_nulls, check_schema, check_rowcount, check_duplicates
from logger import log_event

spark = (
    SparkSession.builder
    .appName("ETLOrchestrationPipeline")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

SILVER_PATH = "./data/silver/"


def run_dq_on_patients():
    print("\n🔍 Running DQ checks on patients table...")
    df = spark.read.parquet(SILVER_PATH + "patients")

    # Schema Check
    expected_cols = ["patient_id", "first_name", "last_name", "gender", "dob"]
    schema_ok, missing = check_schema(df, expected_cols)
    log_event("DQ_schema_patients", "SUCCESS" if schema_ok else "FAIL", df.count(),
              f"Missing columns: {missing}" if not schema_ok else "")

    # Null check
    null_ok, null_count = check_nulls(df, "patient_id")
    log_event("DQ_nulls_patients", "SUCCESS" if null_ok else "FAIL", df.count(),
              f"Null patient_ids: {null_count}" if not null_ok else "")

    # Duplicate check
    dup_ok, dup_count = check_duplicates(df, ["patient_id"])
    log_event("DQ_duplicates_patients", "SUCCESS" if dup_ok else "FAIL",
              df.count(), f"Duplicate patient_ids: {dup_count}" if not dup_ok else "")


if __name__ == "__main__":
    print("\n🚀 Starting Full ETL Pipeline")

    try:
        ingest_patients()
        log_event("bronze_patients", "SUCCESS")
    except Exception as e:
        log_event("bronze_patients", "FAIL", message=str(e))

    try:
        ingest_claims()
        log_event("bronze_claims", "SUCCESS")
    except Exception as e:
        log_event("bronze_claims", "FAIL", message=str(e))

    try:
        ingest_labs()
        log_event("bronze_labs", "SUCCESS")
    except Exception as e:
        log_event("bronze_labs", "FAIL", message=str(e))

    try:
        transform_patients()
        log_event("silver_patients", "SUCCESS")
    except Exception as e:
        log_event("silver_patients", "FAIL", message=str(e))

    try:
        transform_claims()
        log_event("silver_claims", "SUCCESS")
    except Exception as e:
        log_event("silver_claims", "FAIL", message=str(e))

    try:
        transform_labs()
        log_event("silver_labs", "SUCCESS")
    except Exception as e:
        log_event("silver_labs", "FAIL", message=str(e))

    # Run DQ checks
    run_dq_on_patients()

    try:
        build_dim_patient()
        log_event("gold_dim_patient", "SUCCESS")
    except Exception as e:
        log_event("gold_dim_patient", "FAIL", message=str(e))

    try:
        build_fact_claims()
        log_event("gold_fact_claims", "SUCCESS")
    except Exception as e:
        log_event("gold_fact_claims", "FAIL", message=str(e))

    try:
        build_fact_labs()
        log_event("gold_fact_labs", "SUCCESS")
    except Exception as e:
        log_event("gold_fact_labs", "FAIL", message=str(e))

    print("\n🎉 Pipeline Completed Successfully!")

