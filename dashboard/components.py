import streamlit as st


def hero():
    st.markdown(
        """
<div class="hero">
    <h1 style="
font-size:48px;
font-weight:800;
line-height:1.15;
color:white;
margin-bottom:18px;
"> CI/CD Failure Analytics Platform</h1>
    <p style="
font-size:22px;
line-height:1.6;
color:#D1D5DB;
margin-top:10px;
">Distributed Big Data Analytics for Predictive Pipeline Reliability</p>
</div>
""",
        unsafe_allow_html=True,
    )


def section_header(title, subtitle=""):
    st.markdown(
        f"""
<div style="margin-top:25px;margin-bottom:18px;">
<h2 style="color:#071A35;margin-bottom:4px;">{title}</h2>
<p style="color:#6b7280;font-size:15px;margin-top:0;">{subtitle}</p>
</div>
""",
        unsafe_allow_html=True,
    )


def analytics_card(icon, title, value, subtitle):
    st.markdown(
        f"""
<div class="analytics-card">

<div style="font-size:34px;">{icon}</div>

<div class="analytics-title">
{title}
</div>

<div class="analytics-value">
{value}
</div>

<div class="analytics-subtitle">
{subtitle}
</div>

</div>
""",
        unsafe_allow_html=True,
    )


import re

def status_chip(label, color="green"):
    colors = {
        "green": "#10B981",
        "orange": "#F59E0B",
        "red": "#EF4444",
        "blue": "#3B82F6",
        "gray": "#6B7280",
    }

    # Accept either "green" or "#10B981"
    if isinstance(color, str) and re.match(r"^#[0-9A-Fa-f]{6}$", color):
        bg_color = color
    else:
        bg_color = colors.get(color.lower(), "#10B981")

    st.markdown(
        f"""
        <div style="
            display:inline-block;
            padding:8px 16px;
            border-radius:999px;
            background:{bg_color};
            color:white;
            font-weight:600;
            margin:4px 0;
        ">
            {label}
        </div>
        """,
        unsafe_allow_html=True,
    )

def chart_card(title):
    st.markdown(
        f"""
<h3 style="
margin-top:15px;
margin-bottom:15px;
color:#071A35;
">
{title}
</h3>
""",
        unsafe_allow_html=True,
    )

def prediction_card(status, probability, risk, color):
    st.markdown(
        f"""
<div style="
background:white;
padding:30px;
border-radius:22px;
box-shadow:0 10px 25px rgba(0,0,0,.08);
border-left:8px solid {color};
">

<h3 style="margin-bottom:15px;color:#6b7280;">
Pipeline Status
</h3>

<h1 style="margin:0;color:{color};">
{status}
</h1>

<h2 style="margin-top:18px;color:#071A35;">
{probability:.1f}%
</h2>

<p style="margin-bottom:8px;color:#6b7280;">
Failure Probability
</p>

<h3 style="color:{color};">
{risk}
</h3>

</div>
""",
        unsafe_allow_html=True,
    )


def info_card(title, value):

    st.markdown(
        f"""
<div style="
background:white;
padding:18px;
border-radius:16px;
box-shadow:0 8px 20px rgba(0,0,0,.08);
margin-bottom:15px;
">

<p style="
font-size:14px;
color:#6b7280;
margin-bottom:4px;
">
{title}
</p>

<h3 style="margin:0;color:#071A35;">
{value}
</h3>

</div>
""",
        unsafe_allow_html=True,
    )