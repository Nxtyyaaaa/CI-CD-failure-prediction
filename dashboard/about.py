import streamlit as st

from dashboard.components import section_header

# =====================================================
# HEADER
# =====================================================

section_header(
    "ℹ️ About the Project",
    "Distributed Big Data Analytics for Predictive Pipeline Reliability",
)

# =====================================================
# PROJECT ABSTRACT
# =====================================================

section_header(
    "📄 Project Abstract",
    "Why we built this system.",
)

st.markdown(
    """
Modern software development relies heavily on **Continuous Integration and Continuous Deployment (CI/CD) pipelines** to automate software building, testing, and deployment. However, pipeline failures are common and can lead to delayed releases, increased operational costs, and reduced developer productivity. Most existing CI/CD monitoring tools are primarily reactive, identifying problems only after a pipeline has already failed.

To address this limitation, our project introduces a **data-driven predictive analytics platform** designed to estimate the likelihood of CI/CD pipeline failure using historical build metadata and unstructured execution logs. The system uses a distributed Big Data architecture with **Redpanda** for event streaming, **MinIO** for object storage, and **PySpark** for distributed data processing and feature engineering. Predictive features extracted from CI/CD logs and build statistics are used to train a **Random Forest classifier using Scikit-learn**, which estimates pipeline failure probability and enables risk-based assessment. The final system integrates these capabilities into an interactive **Streamlit dashboard**, providing failure predictions, model performance insights, and pipeline analytics. Overall, the project demonstrates a scalable and practical application of **Big Data Analytics and Machine Learning in DevOps**, shifting CI/CD reliability monitoring from reactive failure detection toward proactive failure prediction.
"""
)

st.divider()

# =====================================================
# TEAM CONTRIBUTIONS
# =====================================================

section_header(
    "👥 Team Contributions",
    "Division of responsibilities across the project.",
)

st.markdown(
    """
<div style="color:#071A35;">

<table style="width:100%; border-collapse:collapse; background:white;">
    <thead>
        <tr>
            <th style="text-align:left; padding:12px; border-bottom:2px solid #E5E7EB;">Team Member</th>
            <th style="text-align:left; padding:12px; border-bottom:2px solid #E5E7EB;">Responsibility</th>
        </tr>
    </thead>
    <tbody>
        <tr>
            <td style="padding:12px; border-bottom:1px solid #E5E7EB;"><b>Nitya Matta (123103116)</b></td>
            <td style="padding:12px; border-bottom:1px solid #E5E7EB;">CI/CD data ingestion, Producer implementation, and Redpanda streaming pipeline</td>
        </tr>
        <tr>
            <td style="padding:12px; border-bottom:1px solid #E5E7EB;"><b>Aman Chaurasiya (123103139)</b></td>
            <td style="padding:12px; border-bottom:1px solid #E5E7EB;">PySpark-based distributed data processing, feature engineering, and data pipeline development</td>
        </tr>
        <tr>
            <td style="padding:12px; border-bottom:1px solid #E5E7EB;"><b>Ankita Tripathy (123103132)</b></td>
            <td style="padding:12px; border-bottom:1px solid #E5E7EB;">Machine learning model development, model evaluation, failure prediction system, and Streamlit dashboard</td>
        </tr>
    </tbody>
</table>

</div>
""",
    unsafe_allow_html=True,
)

st.divider()

# =====================================================
# FUTURE SCOPE
# =====================================================

section_header(
    "🚀 Future Scope",
    "Potential directions for extending the platform.",
)

st.markdown(
    """
<div style="color:#071A35; line-height:1.8;">

<ul>
    <li>Extend the system to support <b>real-time failure prediction</b> directly from streaming CI/CD events.</li>
    <li>Train and evaluate models on <b>larger and more diverse CI/CD datasets</b> across multiple projects and repositories.</li>
    <li>Compare the current <b>Random Forest classifier</b> with advanced ensemble models such as <b>XGBoost</b>.</li>
    <li>Introduce <b>probability calibration</b> to improve the reliability of predicted failure risk scores.</li>
    <li>Integrate <b>SHAP-based explainability</b> to identify features contributing to individual pipeline predictions.</li>
    <li>Add <b>automated alerts and notifications</b> for pipelines identified as high-risk.</li>
    <li>Extend integration to CI/CD platforms such as <b>GitHub Actions, Jenkins, GitLab CI/CD, and CircleCI</b>.</li>
</ul>

</div>
""",
    unsafe_allow_html=True,
)

st.divider()
# =====================================================
# FOOTER
# =====================================================

st.caption(
    """
Distributed Big Data Analytics for Predictive Pipeline Reliability  
Big Data Analytics Project • NIT Kurukshetra
"""
)