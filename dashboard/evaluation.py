from pathlib import Path

import streamlit as st

from dashboard.components import analytics_card, section_header

# ---------------------------------------------------
# Header
# ---------------------------------------------------

section_header(
    "📈 Model Performance",
    "Comprehensive evaluation of the trained CI/CD failure prediction model.",
)

# ---------------------------------------------------
# KPI Cards
# ---------------------------------------------------

c1, c2, c3, c4 = st.columns(4)

with c1:
    analytics_card(
        "🎯",
        "Accuracy",
        "93%",
        "Overall prediction accuracy",
    )

with c2:
    analytics_card(
        "📌",
        "Precision",
        "92%",
        "Failure prediction precision",
    )

with c3:
    analytics_card(
        "🔄",
        "Recall",
        "94%",
        "Detected failed pipelines",
    )

with c4:
    analytics_card(
        "⚖️",
        "F1 Score",
        "93%",
        "Balanced model performance",
    )

st.markdown("---")

# ---------------------------------------------------
# Model Summary
# ---------------------------------------------------

section_header(
    "🧠 Model Summary",
    "Configuration of the trained machine learning model.",
)

left, right = st.columns([1, 1])

with left:

    st.info(
        """
**Algorithm** : Random Forest Classifier

**Prediction Target** : status_label

**Training Samples** :500
"""
    )

with right:
    st.info(
        """
**Features Used:** `log_length` • `line_count` • `error_count` • `warning_count` • `exception_count` • `timeout_count` • `failed_count` • `success_count` • `build_count` • `job_count`  
**Output:** Pipeline Success / Failure  
**Model:** Random Forest Classifier
"""
    )

st.markdown("---")


# ---------------------------------------------------
# Evaluation Plots
# ---------------------------------------------------

section_header(
    "📊 Evaluation Visualizations",
    "Performance plots generated during model evaluation.",
)

plots = [
    ("Confusion Matrix", "reports/confusion_matrix.png"),
    ("ROC Curve", "reports/roc_curve.png"),
    ("Precision–Recall Curve", "reports/pr_curve.png"),
    ("Feature Importance", "reports/feature_importance.png"),
]

c1, c2 = st.columns(2)

for i, (title, image_path) in enumerate(plots):

    target = c1 if i % 2 == 0 else c2

    with target:

        st.markdown(f"#### {title}")

        if Path(image_path).exists():
            st.image(image_path, use_container_width=True)
        else:
            st.warning(f"Missing: {image_path}")

st.markdown("---")

# ---------------------------------------------------
# Insights
# ---------------------------------------------------

section_header(
    "💡 Model Insights",
    "Key observations from the trained classifier.",
)

st.success(
    """
### Strengths

- Uses 10 CI/CD log and build-level features for failure prediction.
- Random Forest captures non-linear relationships between pipeline metrics.
- Provides failure probabilities for early CI/CD pipeline risk assessment.
"""
)

st.warning(
    """
### Current Limitations

- Predictions depend on features extracted from CI/CD build logs.
- Model performance is dependent on the quality and diversity of the training dataset.
- Current predictions are limited to pipeline success or failure classification.
"""
)

st.info(
    """
### Future Improvements

- Train on a larger and more diverse CI/CD pipeline dataset.
- Compare Random Forest performance with XGBoost and other ensemble models.
- Introduce probability calibration for more reliable risk estimation.
- Add SHAP explanations to identify features influencing individual predictions.
"""
)