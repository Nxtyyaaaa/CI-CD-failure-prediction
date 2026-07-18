import streamlit as st


def load_theme():
    st.set_page_config(
        page_title="CI/CD Failure Prediction",
        page_icon="🚀",
        layout="wide",
        initial_sidebar_state="expanded"
    )

    st.markdown("""
    <style>

    @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@300;400;500;600;700&display=swap');

    html, body, [class*="css"] {
    font-family: 'Plus Jakarta Sans', sans-serif;
    color:#071A35;
}
   /* ---------- Main Page ---------- */

[data-testid="stAppViewContainer"] label{
    color:#071A35 !important;
    font-weight:600;
}

[data-testid="stAppViewContainer"] .stMarkdown h1,
[data-testid="stAppViewContainer"] .stMarkdown h2,
[data-testid="stAppViewContainer"] .stMarkdown h3,
[data-testid="stAppViewContainer"] p{
    color:#071A35;
}

/* Number Input */

.stNumberInput label{
    color:#071A35 !important;
}

/* Slider */

.stSlider label{
    color:#071A35 !important;
}

/* Selectbox */

.stSelectbox label{
    color:#071A35 !important;
}

/* Buttons */

.stButton button{
    background:#3B82F6;
    color:white;
    border:none;
    border-radius:12px;
    font-weight:600;
}

.stButton button:hover{
    background:#2563EB;
    color:white;
}

    .stApp{
        background:#F6FAFD;
    }

    section[data-testid="stSidebar"]{
        background:#071A35;
    }

    section[data-testid="stSidebar"] *{
        color:white;
    }

    .hero{
        background:#071A35;
        color:white;
        padding:35px;
        border-radius:20px;
        margin-bottom:25px;
    }

    .hero h1{
        font-size:40px;
        margin-bottom:5px;
    }

    .hero p{
        color:#d4d4d4;
        font-size:18px;
    }

    .metric-card{

background:white;

padding:24px;

border-radius:18px;

box-shadow:0 12px 30px rgba(0,0,0,.08);

transition:0.3s;

border-left:5px solid #3B82F6;

height:120px;

display:flex;

flex-direction:column;

justify-content:center;

}
.analytics-card{

background:white;

padding:24px;

border-radius:18px;

box-shadow:0 10px 28px rgba(0,0,0,.08);

transition:.25s;

border-top:5px solid #3B82F6;

height:180px;

display:flex;

flex-direction:column;

justify-content:center;

}

.analytics-card:hover{

transform:translateY(-4px);

box-shadow:0 18px 36px rgba(0,0,0,.12);

}

.analytics-title{

font-size:15px;

color:#6b7280;

margin-top:10px;

}

.analytics-value{

font-size:38px;

font-weight:700;

color:#071A35;

margin-top:8px;

}

.analytics-subtitle{

font-size:13px;

color:#9CA3AF;

margin-top:8px;

}

    div[data-testid="stMetric"]{

        background:white;

        padding:18px;

        border-radius:16px;

        box-shadow:0 6px 16px rgba(0,0,0,.08);

    }
    /* ---------- Metric Text ---------- */

div[data-testid="stMetric"] label,
div[data-testid="stMetric"] label *,
div[data-testid="stMetricValue"],
div[data-testid="stMetricValue"] * {
    color: #071A35 !important;
}

div[data-baseweb="notification"] *{
    color:#111827 !important;
}

div[data-baseweb="notification"] h1,
div[data-baseweb="notification"] h2,
div[data-baseweb="notification"] h3,
div[data-baseweb="notification"] h4,
div[data-baseweb="notification"] p,
div[data-baseweb="notification"] li,
div[data-baseweb="notification"] span{
    color:#111827 !important;
    font-weight:500;
}

    </style>
    """, unsafe_allow_html=True)

