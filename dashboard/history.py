import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.components import analytics_card, section_header

# =====================================================
# HEADER
# =====================================================

section_header(
    "📜 Prediction History",
    "Review all predictions generated during the current session.",
)

# =====================================================
# CHECK HISTORY
# =====================================================

if "history" not in st.session_state:
    st.session_state.history = []

history = pd.DataFrame(st.session_state.history)

if history.empty:

    st.info("No predictions have been generated yet.")

    st.stop()

# =====================================================
# KPI CARDS
# =====================================================

total_predictions = len(history)

failures = (history["Prediction"] == "Failure").sum()

successes = (history["Prediction"] == "Success").sum()

avg_probability = history["Probability"].mean()

c1, c2, c3, c4 = st.columns(4)

with c1:
    analytics_card(
        "📊",
        "Predictions",
        total_predictions,
        "Total predictions made",
    )

with c2:
    analytics_card(
        "❌",
        "Failures",
        failures,
        "Predicted failures",
    )

with c3:
    analytics_card(
        "✅",
        "Successes",
        successes,
        "Predicted successes",
    )

with c4:
    analytics_card(
        "📈",
        "Avg Probability",
        f"{avg_probability:.1f}%",
        "Average failure probability",
    )

st.divider()

# =====================================================
# CHARTS
# =====================================================

section_header(
    "📊 Prediction Analytics",
    "Distribution of predictions generated during this session.",
)

left, right = st.columns(2)

with left:

    prediction_counts = history["Prediction"].value_counts().reset_index()
    prediction_counts.columns = ["Prediction", "Count"]

    fig = px.pie(
        prediction_counts,
        names="Prediction",
        values="Count",
        hole=0.55,
    )

    fig.update_layout(height=420)

    st.plotly_chart(fig, use_container_width=True)

with right:

    risk_counts = history["Risk"].value_counts().reset_index()
    risk_counts.columns = ["Risk", "Count"]

    fig = px.bar(
        risk_counts,
        x="Risk",
        y="Count",
        text="Count",
    )

    fig.update_layout(height=420)

    st.plotly_chart(fig, use_container_width=True)

st.divider()

# =====================================================
# HISTORY TABLE
# =====================================================

section_header(
    "🗂 Prediction Records",
    "Detailed prediction history.",
)

history_display = history.copy()

history_display.insert(
    0,
    "Run",
    range(1, len(history_display) + 1),
)

st.dataframe(
    history_display,
    use_container_width=True,
    hide_index=True,
)

st.download_button(
    "⬇ Download Prediction History",
    history.to_csv(index=False),
    "prediction_history.csv",
    "text/csv",
    use_container_width=True,
)

st.divider()

# =====================================================
# SUMMARY
# =====================================================

section_header(
    "📌 Session Summary",
    "Overall observations from this prediction session.",
)

st.success(
    f"""
**Summary**

• Total Predictions: **{total_predictions}**

• Predicted Failures: **{failures}**

• Predicted Successes: **{successes}**

• Average Failure Probability: **{avg_probability:.1f}%**
"""
)