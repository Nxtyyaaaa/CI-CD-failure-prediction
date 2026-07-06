from pathlib import Path
import os
import sys

# Tell Spark exactly which Python to use
PYTHON_EXE = sys.executable

os.environ["PYSPARK_PYTHON"] = PYTHON_EXE
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON_EXE

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("CI-CD Failure Prediction ETL")
    .master("local[*]")
    .config("spark.pyspark.python", PYTHON_EXE)
    .config("spark.pyspark.driver.python", PYTHON_EXE)
    .config("spark.python.worker.reuse", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("=" * 60)
print("Python used by Spark:", PYTHON_EXE)
print("=" * 60)

dataset = Path("dataset/experiment_dataset")

rows = []

print("Scanning dataset...\n")

for project in sorted(dataset.iterdir()):

    if not project.is_dir():
        continue

    print(f"Project: {project.name}")

    for pair in sorted(project.iterdir()):

        if not pair.is_dir():
            continue

        rows.append(
            (
                project.name,
                pair.name,
                str(pair.resolve())
            )
        )

print(f"\nCollected {len(rows)} pipeline pairs.\n")

df = spark.createDataFrame(
    rows,
    ["project", "pair", "path"]
)

print("=" * 60)
print("DATASET SUMMARY")
print("=" * 60)

df.show(10, truncate=False)

print("\nTotal Projects:", df.select("project").distinct().count())
print("Total Pipeline Pairs:", df.count())

spark.stop()