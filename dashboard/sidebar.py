import streamlit as st


def sidebar():

    st.sidebar.title("Navigation")

    return st.sidebar.radio(

        "",

        [

            "🏠 Overview",

            "🤖 Prediction",

            "📈 Model Performance",

            "⚙️ Big Data Pipeline",

            "📜 Prediction History",

            "ℹ️ About"

        ]

    )