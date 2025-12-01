import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    lit,
    when,
    to_date,
)

spark = (
    SparkSession.builder
    .appName("GoldLayerModeling")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

SILVER_PATH = "./data/silver/"
GOLD_PATH = "./data/gold/"

os.makedirs(GOLD_PATH, exist_ok=True)

# ------------------------------------------------------------
# Helper: Load silver data
# ------------------------------------------------------------
def load_silver(table_name):
    return spark.read.parquet(f"{SILVER_PATH}{table_name}")

# ------------------------------------------------------------
# 1) DIM PATIENT (SCD-2 Simulation)
# ------------------------------------------------------------
def build_dim_patient():
    df = load_silver("patients")

    # Add SCD-2 metadata columns
    df_scd2 = (
        df.withColumn("start_date", current_timestamp())
          .withColumn("end_date", lit(None).cast("timestamp"))
          .withColumn("is_current", lit(True))
    )

    df_scd2.write.mode("overwrite").parquet(GOLD_PATH + "dim_patient")
    print("✔ dim_patient created (SCD-2 simulated)")


# ------------------------------------------------------------
# 2) FACT CLAIMS
# ------------------------------------------------------------
def build_fact_claims():
    claims = load_silver("claims")
    dim_patient = load_silver("patients")

    # Join on patient_id
    fact = (
        claims.join(dim_patient, "patient_id", "inner")
              .select(
                  col("claim_id"),
                  col("patient_id"),
                  col("claim_date"),
                  col("amount").cast("double")
              )
    )

    fact.write.mode("overwrite").parquet(GOLD_PATH + "fact_claims")
    print("✔ fact_claims created")


# ------------------------------------------------------------
# 3) FACT LABS
# ------------------------------------------------------------
def build_fact_labs():
    labs = load_silver("labs")
    dim_patient = load_silver("patients")

    fact = (
        labs.join(dim_patient, "patient_id", "inner")
            .select(
                col("patient_id"),
                col("lab_test"),
                col("value"),
                col("test_date")
            )
    )

    fact.write.mode("overwrite").parquet(GOLD_PATH + "fact_labs")
    print("✔ fact_labs created")


# ------------------------------------------------------------
# Run all Gold Models
# ------------------------------------------------------------
if __name__ == "__main__":
    print("🚀 Building Gold Layer...")
    build_dim_patient()
    build_fact_claims()
    build_fact_labs()
    print("🎉 Gold Layer Complete!")
