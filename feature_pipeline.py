from pathlib import Path
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    length,
    size,
    split,
    when,
    lower,
    regexp_replace
)

# --------------------------------------------------
# Configure PySpark
# --------------------------------------------------

PYTHON_EXE = sys.executable

os.environ["PYSPARK_PYTHON"] = PYTHON_EXE
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON_EXE

spark = (
    SparkSession.builder
    .appName("CI-CD Failure Prediction Feature Engineering")
    .master("local[*]")
    .config("spark.pyspark.python", PYTHON_EXE)
    .config("spark.pyspark.driver.python", PYTHON_EXE)
    .config("spark.python.worker.reuse", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("Python used by Spark :", PYTHON_EXE)
print("=" * 60)

# --------------------------------------------------
# Read Dataset
# --------------------------------------------------

dataset = Path("dataset/experiment_dataset")

rows = []

print("\nReading CI/CD logs...\n")

for project in sorted(dataset.iterdir()):

    if not project.is_dir():
        continue

    for pair in sorted(project.iterdir()):

        if not pair.is_dir():
            continue

        fail_file = pair / "fail" / "fail.txt"
        success_file = pair / "success" / "success.txt"

        if fail_file.exists():

            with open(fail_file, encoding="utf-8", errors="ignore") as f:

                rows.append(
                    (
                        project.name,
                        pair.name,
                        "fail",
                        f.read()
                    )
                )

        if success_file.exists():

            with open(success_file, encoding="utf-8", errors="ignore") as f:

                rows.append(
                    (
                        project.name,
                        pair.name,
                        "success",
                        f.read()
                    )
                )

df = spark.createDataFrame(
    rows,
    ["project", "pair", "status", "log"]
)

print("\nTotal Logs :", df.count())

# --------------------------------------------------
# Convert log to lowercase once
# --------------------------------------------------

feature_df = df.withColumn(
    "log_lower",
    lower(col("log"))
)

# --------------------------------------------------
# Basic Features
# --------------------------------------------------

feature_df = feature_df.withColumn(
    "log_length",
    length(col("log"))
)

feature_df = feature_df.withColumn(
    "line_count",
    size(split(col("log"), "\n"))
)

# --------------------------------------------------
# Keyword Counts
# --------------------------------------------------

keywords = [
    "error",
    "warning",
    "exception",
    "timeout",
    "failed",
    "success",
    "build",
    "job"
]

for word in keywords:

    feature_df = feature_df.withColumn(

        f"{word}_count",

        (
            (
                length(col("log_lower"))
                -
                length(
                    regexp_replace(
                        col("log_lower"),
                        word,
                        ""
                    )
                )
            ) / len(word)

        ).cast("int")

    )

# --------------------------------------------------
# ML Label
# --------------------------------------------------

feature_df = feature_df.withColumn(

    "status_label",

    when(
        col("status") == "fail",
        1
    ).otherwise(0)

)

# --------------------------------------------------
# Display
# --------------------------------------------------

print("\n" + "=" * 100)
print("ENGINEERED FEATURE DATASET")
print("=" * 100)

feature_df.select(

    "project",
    "pair",
    "status",
    "log_length",
    "line_count",
    "error_count",
    "warning_count",
    "exception_count",
    "timeout_count",
    "failed_count",
    "success_count",
    "build_count",
    "job_count",
    "status_label"

).show(
    20,
    truncate=False
)

# --------------------------------------------------
# Statistics
# --------------------------------------------------

print("\nTotal Projects :", feature_df.select("project").distinct().count())

print("Total Logs :", feature_df.count())

print(
    "Failed Logs :",
    feature_df.filter(col("status") == "fail").count()
)

print(
    "Successful Logs :",
    feature_df.filter(col("status") == "success").count()
)

# --------------------------------------------------
# Save Parquet
# --------------------------------------------------

import os

os.makedirs("output", exist_ok=True)

pdf = feature_df.toPandas()

pdf.to_csv(
    "output/features.csv",
    index=False
)

try:
    pdf.to_parquet(
        "output/features.parquet",
        index=False
    )
except Exception:
    print("Install pyarrow if parquet export fails:")
    print("pip install pyarrow")

print("\nSaved output/features.csv")
print("Saved output/features.parquet")

print("CSV dataset saved.")

print("\nFeature Engineering Completed Successfully.")

spark.stop()