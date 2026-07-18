import streamlit as st

from dashboard.components import (
    analytics_card,
    section_header,
)

# =====================================================
# HEADER
# =====================================================

section_header(
    "📡 Distributed Data Pipeline",
    "End-to-end architecture powering CI/CD failure prediction.",
)

# =====================================================
# ARCHITECTURE FLOW
# =====================================================

section_header(
    "🔄 Architecture Flow",
    "End-to-end distributed processing pipeline.",
)

pipeline = [
    (
        "📄",
        "GitHub Actions",
        "Generates CI/CD build logs and execution metadata.",
    ),
    (
        "📤",
        "Producer",
        "Collects CI/CD log events and publishes them to Redpanda.",
    ),
    (
        "📨",
        "Redpanda",
        "Provides high-throughput event streaming for log ingestion.",
    ),
    (
        "🗄️",
        "MinIO",
        "Stores raw CI/CD logs and processed datasets.",
    ),
    (
        "⚡",
        "PySpark",
        "Performs distributed preprocessing and transformation of build logs.",
    ),
    (
        "🧠",
        "Feature Engineering",
        "Extracts predictive features from processed CI/CD data.",
    ),
    (
        "🤖",
        "Machine Learning",
        "Uses the trained Random Forest model to predict pipeline failure probability.",
    ),
    (
        "📊",
        "Streamlit Dashboard",
        "Visualizes failure predictions, risk levels, analytics, and model performance.",
    ),
]

for index, (icon, title, description) in enumerate(pipeline):

    card_html = f"""
<div style="max-width:650px; margin:0 auto; background:white; padding:20px 28px; border-radius:16px; box-shadow:0 6px 18px rgba(0,0,0,.07); text-align:center;">
    <div style="font-size:30px; margin-bottom:6px;">{icon}</div>
    <div style="font-size:18px; font-weight:700; color:#071A35; margin-bottom:6px;">{title}</div>
    <div style="font-size:14px; color:#6B7280; line-height:1.5;">{description}</div>
</div>
"""

    st.markdown(
        card_html,
        unsafe_allow_html=True,
    )

    if index < len(pipeline) - 1:
        st.markdown(
            """
<div style="text-align:center; font-size:26px; font-weight:600; color:#3B82F6; padding:6px 0;">
    ↓
</div>
""",
            unsafe_allow_html=True,
        )

st.divider()

# =====================================================
# TECHNOLOGY STACK
# =====================================================

section_header(
    "🛠 Technology Stack",
    "Core technologies used across the distributed analytics pipeline.",
)

col1, col2, col3 = st.columns(3)

with col1:
    analytics_card(
        "💻",
        "Frontend",
        "Streamlit",
        "Interactive Dashboard",
    )

    analytics_card(
        "📨",
        "Messaging",
        "Redpanda",
        "Event Streaming",
    )

with col2:
    analytics_card(
        "🗄️",
        "Storage",
        "MinIO",
        "Object Storage",
    )

    analytics_card(
        "⚡",
        "Processing",
        "PySpark",
        "Distributed ETL",
    )

with col3:
    analytics_card(
        "🤖",
        "Machine Learning",
        "Scikit-learn",
        "Random Forest Model",
    )

    analytics_card(
        "🐍",
        "Language",
        "Python",
        "Pipeline Development",
    )