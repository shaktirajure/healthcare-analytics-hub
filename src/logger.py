import csv
import os
from datetime import datetime

LOG_PATH = "./data/etl_logs.csv"

# Create file with headers if not exists
if not os.path.exists(LOG_PATH):
    with open(LOG_PATH, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([
            "timestamp",
            "step_name",
            "status",
            "row_count",
            "message"
        ])

def log_event(step_name, status="SUCCESS", row_count=None, message=""):
    """Write a single ETL log entry."""
    with open(LOG_PATH, "a", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([
            datetime.now().isoformat(),
            step_name,
            status,
            row_count,
            message,
        ])
