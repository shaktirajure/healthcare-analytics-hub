import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

# ----------------------------------
# Initialize Spark Session
# ----------------------------------
spark = (
    SparkSession.builder
    .appName("BronzeLayerIngestion")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

# ----------------------------------
# Paths
# ----------------------------------
RAW_PATH = "./data/raw/"
BRONZE_PATH = "./data/bronze/"

os.makedirs(BRONZE_PATH, exist_ok=True)

# ----------------------------------
# Helper Functions
# ----------------------------------
def safe_read_csv(path):
    return spark.read.option("header", True).option("inferSchema", True).csv(path)

def safe_read_json(path):
    return spark.read.option("multiline", True).json(path)

# ----------------------------------
# Ingest Patients
# ----------------------------------
def ingest_patients():
    df = safe_read_csv(RAW_PATH + "patients_raw.csv")
    df = df.withColumn("ingest_ts", current_timestamp())

    df.write.mode("overwrite").parquet(BRONZE_PATH + "patients")
    print("✔ Patients ingested into Bronze")

# ----------------------------------
# Ingest Claims
# ----------------------------------
def ingest_claims():
    df = safe_read_csv(RAW_PATH + "claims_raw.csv")
    df = df.withColumn("ingest_ts", current_timestamp())

    df.write.mode("overwrite").parquet(BRONZE_PATH + "claims")
    print("✔ Claims ingested into Bronze")

# ----------------------------------
# Ingest Labs
# ----------------------------------
def ingest_labs():
    df = safe_read_json(RAW_PATH + "labs_raw.json")
    df = df.withColumn("ingest_ts", current_timestamp())

    df.write.mode("overwrite").parquet(BRONZE_PATH + "labs")
    print("✔ Labs ingested into Bronze")

# ----------------------------------
# Run All
# ----------------------------------
if __name__ == "__main__":
    print("🚀 Starting Bronze ETL...")
    ingest_patients()
    ingest_claims()
    ingest_labs()
    print("🎉 Bronze ETL Completed!")
