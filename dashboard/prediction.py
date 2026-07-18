import joblib
import pandas as pd
import streamlit as st

from dashboard.components import (
    prediction_card,
    section_header,
)

from dashboard.utils import prepare_model_input

# -------------------------
# Load Model
# -------------------------

try:
    model = joblib.load("models/best_model.pkl")
except:
    model = joblib.load("model.pkl")

section_header(
    "🤖 Live Failure Prediction",
    "Estimate CI/CD pipeline reliability using the trained machine learning model."
)

if "history" not in st.session_state:
    st.session_state.history = []

left, right = st.columns([1.2, 1])

# ===========================================================
# LEFT PANEL
# ===========================================================

with left:

    # ======================================================
    # Failure Indicators
    # ======================================================

    st.markdown(
        """
        <div style="
            background:white;
            padding:20px;
            border-radius:18px;
            box-shadow:0 8px 20px rgba(0,0,0,.08);
            margin-bottom:18px;
        ">
            <h3 style="color:#071A35;margin-top:0;">
                🚨 Failure Indicators
            </h3>
        </div>
        """,
        unsafe_allow_html=True,
    )

    c1, c2 = st.columns(2)

    with c1:
        error_count = st.number_input(
            "Error Count",
            min_value=0,
            value=3,
        )

        exception_count = st.number_input(
            "Exception Count",
            min_value=0,
            value=0,
        )

    with c2:
        warning_count = st.number_input(
            "Warning Count",
            min_value=0,
            value=2,
        )

        timeout_count = st.number_input(
            "Timeout Count",
            min_value=0,
            value=0,
        )

    st.markdown("<br>", unsafe_allow_html=True)

    st.markdown(
        """
        <div style="
            background:white;
            padding:20px;
            border-radius:18px;
            box-shadow:0 8px 20px rgba(0,0,0,.08);
            margin-bottom:18px;
        ">
            <h3 style="color:#071A35;margin-top:0;">
                ⚙️ Build Statistics
            </h3>
        </div>
        """,
        unsafe_allow_html=True,
    )

    c3, c4 = st.columns(2)

    with c3:
        failed_count = st.number_input(
            "Failed Steps",
            min_value=0,
            value=1,
        )

        build_count = st.number_input(
            "Build Count",
            min_value=1,
            value=12,
        )

    with c4:
        success_count = st.number_input(
            "Successful Steps",
            min_value=0,
            value=8,
        )

        job_count = st.number_input(
            "Job Count",
            min_value=1,
            value=5,
        )

    st.markdown("<br>", unsafe_allow_html=True)

    st.markdown(
        """
        <div style="
            background:white;
            padding:20px;
            border-radius:18px;
            box-shadow:0 8px 20px rgba(0,0,0,.08);
            margin-bottom:18px;
        ">
            <h3 style="color:#071A35;margin-top:0;">
                📅 Execution Context
            </h3>
        </div>
        """,
        unsafe_allow_html=True,
    )

    hour = st.slider(
        "Execution Hour",
        0,
        23,
        12,
    )

    day = st.selectbox(
        "Day of Week",
        [
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
            "Sunday",
        ],
    )

    st.markdown("<br>", unsafe_allow_html=True)

    predict = st.button(
        "🚀 Predict Pipeline Status",
        use_container_width=True,
    )

# ===========================================================
# RIGHT PANEL
# ===========================================================

with right:
    result_container = st.container()

# ===========================================================
# Prediction
# ===========================================================

if predict:

    day_map = {
        "Monday": 0,
        "Tuesday": 1,
        "Wednesday": 2,
        "Thursday": 3,
        "Friday": 4,
        "Saturday": 5,
        "Sunday": 6,
    }

    data = prepare_model_input(
        error_count,
        warning_count,
        exception_count,
        timeout_count,
        failed_count,
        success_count,
        build_count,
        job_count,
        hour,
        day_map[day],
    )

    try:
        prediction = model.predict(data)[0]
        probability = model.predict_proba(data)[0][1]

    except Exception as e:
        st.error("Prediction failed")
        st.exception(e)
        st.dataframe(data)
        st.stop()

    if probability >= 0.80:
        risk = "🔴 HIGH RISK"
        color = "#EF4444"
    elif probability >= 0.50:
        risk = "🟠 MEDIUM RISK"
        color = "#F59E0B"
    else:
        risk = "🟢 LOW RISK"
        color = "#10B981"

    with result_container:

        prediction_card(
            status="FAILURE" if prediction else "SUCCESS",
            probability=probability,
            risk=risk,
            color=color,
        )

        st.progress(float(probability))

        c1, c2 = st.columns(2)

        with c1:
            st.metric(
                "Confidence",
                f"{probability * 100:.1f}%"
            )

        with c2:
            st.metric(
                "Model",
                "Logistic Regression"
            )

    st.session_state.history.append(
        {
            "Probability": round(probability * 100, 2),
            "Prediction": "Failure" if prediction else "Success",
            "Risk": risk,
        }
    )

section_header(
    "📋 Current Input Summary",
    "Parameters supplied to the prediction engine."
)
if st.session_state.history:

    history = pd.DataFrame(st.session_state.history)

    history = history.astype(str)

    st.dataframe(
        history,
        width="stretch",
        hide_index=True,
    )

    st.download_button(
        "⬇ Download Prediction History",
        history.to_csv(index=False),
        "prediction_history.csv",
        "text/csv",
        use_container_width=True,
    )

else:

    st.info("No predictions have been generated yet.")