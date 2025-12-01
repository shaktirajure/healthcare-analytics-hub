import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    upper,
    trim,
    to_date,
    monotonically_increasing_id,
)

# ----------------------------------
# Initialize Spark
# ----------------------------------
spark = (
    SparkSession.builder
    .appName("SilverTransformations")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

BRONZE_PATH = "./data/bronze/"
SILVER_PATH = "./data/silver/"

os.makedirs(SILVER_PATH, exist_ok=True)

# ----------------------------------
# CLEAN PATIENTS
# ----------------------------------
def transform_patients():
    df = spark.read.parquet(BRONZE_PATH + "patients")

    df_clean = (
        df.withColumn("patient_id", trim(col("patient_id")))
          .withColumn("first_name", trim(col("first_name")))
          .withColumn("last_name", trim(col("last_name")))
          .withColumn("gender", upper(trim(col("gender"))))
          .withColumn("dob", to_date(col("dob")))
          .dropDuplicates(["patient_id"])
    )

    df_clean.write.mode("overwrite").parquet(SILVER_PATH + "patients")
    print("✔ Patients transformed → Silver")


# ----------------------------------
# CLEAN CLAIMS
# ----------------------------------
def transform_claims():
    df = spark.read.parquet(BRONZE_PATH + "claims")

    df_clean = (
        df.withColumn("claim_date", to_date("claim_date"))
          .withColumn("amount", col("amount").cast("double"))
          .withColumn("patient_id", trim(col("patient_id")))
    )

    df_clean.write.mode("overwrite").parquet(SILVER_PATH + "claims")
    print("✔ Claims transformed → Silver")


# ----------------------------------
# CLEAN LABS
# ----------------------------------
def transform_labs():
    df = spark.read.parquet(BRONZE_PATH + "labs")

    df_clean = (
        df.withColumn("patient_id", trim(col("patient_id")))
          .withColumn("test_date", to_date("test_date"))
    )

    df_clean.write.mode("overwrite").parquet(SILVER_PATH + "labs")
    print("✔ Labs transformed → Silver")


# ----------------------------------
# RUN ALL TRANSFORMATIONS
# ----------------------------------
if __name__ == "__main__":
    print("🚀 Starting Silver Transformations...")
    transform_patients()
    transform_claims()
    transform_labs()
    print("🎉 Silver Layer Complete!")
