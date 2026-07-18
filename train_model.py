import os
import joblib
import pandas as pd

from sklearn.model_selection import train_test_split
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.ensemble import RandomForestClassifier

from sklearn.metrics import (
    classification_report,
    accuracy_score,
    precision_score,
    recall_score,
    f1_score
)

# ---------------------------------------------------
# Load Dataset
# ---------------------------------------------------

df = pd.read_csv("output/features.csv")

print("=" * 60)
print("Dataset Shape:", df.shape)
print("=" * 60)

# ---------------------------------------------------
# Feature Selection
# ---------------------------------------------------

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

target = "status_label"

X = df[features]
y = df[target]

# ---------------------------------------------------
# Train Test Split
# ---------------------------------------------------

X_train, X_test, y_train, y_test = train_test_split(
    X,
    y,
    test_size=0.2,
    random_state=42,
    stratify=y
)

# ---------------------------------------------------
# Candidate Models
# ---------------------------------------------------

models = {
    "Logistic Regression": Pipeline([
    ("scaler", StandardScaler()),
    ("classifier", LogisticRegression(max_iter=1000))
]),
    "Random Forest": RandomForestClassifier(
        n_estimators=200,
        random_state=42
    )
}

best_model = None
best_name = ""
best_f1 = 0

print("\nTraining Models...\n")

for name, model in models.items():

    model.fit(X_train, y_train)

    pred = model.predict(X_test)

    acc = accuracy_score(y_test, pred)
    prec = precision_score(y_test, pred)
    rec = recall_score(y_test, pred)
    f1 = f1_score(y_test, pred)

    print("=" * 60)
    print(name)
    print("=" * 60)

    print(classification_report(y_test, pred))

    print(
        f"Accuracy : {acc:.4f}"
    )

    print(
        f"Precision: {prec:.4f}"
    )

    print(
        f"Recall   : {rec:.4f}"
    )

    print(
        f"F1 Score : {f1:.4f}"
    )

    if f1 > best_f1:

        best_model = model
        best_name = name
        best_f1 = f1

# ---------------------------------------------------
# Save Best Model
# ---------------------------------------------------

os.makedirs("models", exist_ok=True)

joblib.dump(
    best_model,
    "models/best_model.pkl"
)

print("\n")
print("=" * 60)
print(f"Best Model : {best_name}")
print(f"Best F1    : {best_f1:.4f}")
print("Saved -> models/best_model.pkl")
print("=" * 60)