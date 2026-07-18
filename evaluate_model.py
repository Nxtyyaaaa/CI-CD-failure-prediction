import os
import joblib
import pandas as pd
import matplotlib.pyplot as plt

from sklearn.metrics import (
    ConfusionMatrixDisplay,
    PrecisionRecallDisplay,
    RocCurveDisplay,
)

# ----------------------------
# Load data
# ----------------------------

df = pd.read_csv("output/features.csv")

features = [
    "log_length",
    "line_count",
    "error_count",
    "warning_count",
    "exception_count",
    "timeout_count",
    "failed_count",
    "success_count",
    "build_count",
    "job_count"
]

X = df[features]
y = df["status_label"]

from sklearn.model_selection import train_test_split

X_train, X_test, y_train, y_test = train_test_split(
    X,
    y,
    test_size=0.2,
    random_state=42,
    stratify=y
)

# ----------------------------
# Load best model
# ----------------------------

model = joblib.load("models/best_model.pkl")

os.makedirs("reports", exist_ok=True)

# ----------------------------
# Confusion Matrix
# ----------------------------

ConfusionMatrixDisplay.from_estimator(model, X_test, y_test)
plt.title("Confusion Matrix")
plt.savefig("reports/confusion_matrix.png")
plt.close()

# ----------------------------
# ROC Curve
# ----------------------------

RocCurveDisplay.from_estimator(model, X_test, y_test)
plt.savefig("reports/roc_curve.png")
plt.close()

# ----------------------------
# PR Curve
# ----------------------------

PrecisionRecallDisplay.from_estimator(model, X_test, y_test)
plt.savefig("reports/pr_curve.png")
plt.close()

print("Evaluation plots saved successfully.")

import numpy as np

importances = model.feature_importances_

indices = np.argsort(importances)

plt.figure(figsize=(8, 5))
plt.barh(
    np.array(features)[indices],
    importances[indices]
)
plt.title("Feature Importance")
plt.xlabel("Importance")
plt.tight_layout()
plt.savefig("reports/feature_importance.png")
plt.close()