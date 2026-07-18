import joblib
import pandas as pd

# -----------------------------------------------------
# Load Trained Model
# -----------------------------------------------------

model = joblib.load("models/best_model.pkl")

# -----------------------------------------------------
# Sample Input
# (Replace values with actual inputs)
# -----------------------------------------------------

sample = {
    "log_length": 2500,
    "line_count": 120,
    "error_count": 8,
    "warning_count": 5,
    "exception_count": 2,
    "timeout_count": 1,
    "failed_count": 4,
    "success_count": 18,
    "build_count": 6,
    "job_count": 7
}

df = pd.DataFrame([sample])

# -----------------------------------------------------
# Prediction
# -----------------------------------------------------

prediction = model.predict(df)[0]
probability = model.predict_proba(df)[0][1]

# -----------------------------------------------------
# Risk Classification
# -----------------------------------------------------

if probability < 0.30:
    risk = "LOW"

elif probability < 0.70:
    risk = "MEDIUM"

else:
    risk = "HIGH"

# -----------------------------------------------------
# Display
# -----------------------------------------------------

print("=" * 60)

print("Prediction")
print("-" * 60)

print(
    "Status :",
    "FAILURE" if prediction else "SUCCESS"
)

print(
    "Failure Probability :",
    f"{probability:.2%}"
)

print(
    "Risk Level :",
    risk
)

print("=" * 60)