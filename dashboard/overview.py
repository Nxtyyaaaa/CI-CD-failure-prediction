import streamlit as st
import pandas as pd
import plotly.express as px

from dashboard.components import (
    analytics_card,
    section_header,
    status_chip,
)

section_header(
    "📊 CI/CD Dataset Analytics",
    "Historical build statistics and operational insights"
)

try:
    df = pd.read_csv("output/features.csv")

except Exception:
    st.error("features.csv not found.")
    st.stop()

total_builds = len(df)

projects = df["project"].nunique()

# -----------------------------
# Determine Success / Failure
# -----------------------------

failed = (df["status_label"] == 1).sum()
success = (df["status_label"] == 0).sum()
# -----------------------------
# KPI Cards
# -----------------------------

status_chip("🟢 Model Loaded", "green")
status_chip("🟢 Dataset Loaded", "green")
status_chip("🟢 Reports Ready", "green")
status_chip("🟢 Prediction Service", "green")

st.write("")

c1, c2, c3, c4 = st.columns(4)

with c1:
    analytics_card(
        "📦",
        "Total Builds",
        total_builds,
        "Historical pipeline runs"
    )

with c2:
    analytics_card(
        "✅",
        "Successful",
        success,
        "Completed builds"
    )

with c3:
    analytics_card(
        "❌",
        "Failed",
        failed,
        "Detected failures"
    )

with c4:
    analytics_card(
        "📁",
        "Projects",
        projects,
        "Repositories analysed"
    )

# -----------------------------
# Charts
# -----------------------------

section_header(
    "📈 Build Analytics",
    "Visual overview of historical CI/CD pipeline executions"
)

left, right = st.columns(2)

with left:

    fig = px.pie(
        df,
        names="status",
        title="Build Outcome Distribution",
        color="status",
        color_discrete_map={
            "pass": "#10B981",
            "fail": "#EF4444"
        }
    )

    fig.update_layout(
        height=420,
        margin=dict(l=10,r=10,t=60,b=10)
    )

    st.plotly_chart(fig, use_container_width=True)

with right:

    fig = px.histogram(
        df,
        x="log_length",
        nbins=25,
        title="Build Log Length Distribution",
        color_discrete_sequence=["#3B82F6"]
    )

    fig.update_layout(
        height=420,
        xaxis_title="Log Length",
        yaxis_title="Number of Builds"
    )

    st.plotly_chart(fig, use_container_width=True)


section_header(
    "📊 Operational Insights",
    "Aggregated statistics from processed build logs"
)

a,b,c,d = st.columns(4)

with a:
    analytics_card(
        "📝",
        "Avg Log Length",
        round(df["log_length"].mean()),
        "characters"
    )

with b:
    analytics_card(
        "❗",
        "Avg Errors",
        round(df["error_count"].mean(),1),
        "per build"
    )

with c:
    analytics_card(
        "⚠️",
        "Avg Warnings",
        round(df["warning_count"].mean(),1),
        "per build"
    )

with d:
    analytics_card(
        "💥",
        "Avg Exceptions",
        round(df["exception_count"].mean(),1),
        "per build"
    )

# -----------------------------
# Preview
# -----------------------------

section_header(
    "📁 Top Active Projects",
    "Repositories with the highest number of recorded pipeline runs"
)

project_stats = (
    df["project"]
    .value_counts()
    .reset_index()
)

project_stats.columns = [
    "Project",
    "Build Count"
]

left,right = st.columns([1,1.5])

with left:

    fig = px.bar(
        project_stats.head(10),
        x="Build Count",
        y="Project",
        orientation="h",
        color="Build Count",
        color_continuous_scale="Blues"
    )

    fig.update_layout(
        height=450,
        yaxis={"categoryorder":"total ascending"}
    )

    st.plotly_chart(fig,use_container_width=True)

with right:

    st.dataframe(
        df[
            [
                "project",
                "status",
                "error_count",
                "warning_count",
                "exception_count"
            ]
        ].head(15),
        use_container_width=True,
        hide_index=True
    )