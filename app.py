import importlib

from dashboard.theme import load_theme
from dashboard.sidebar import sidebar
from dashboard.components import hero

load_theme()

page = sidebar()

hero()

page_map = {
    "🏠 Overview": "dashboard.overview",
    "🤖 Prediction": "dashboard.prediction",
    "📈 Model Performance": "dashboard.evaluation",
    "⚙️ Big Data Pipeline": "dashboard.pipeline",
    "📜 Prediction History": "dashboard.history",
    "ℹ️ About": "dashboard.about",
}

import sys

module_name = page_map[page]

if module_name in sys.modules:
    module = importlib.reload(sys.modules[module_name])
else:
    module = importlib.import_module(module_name)