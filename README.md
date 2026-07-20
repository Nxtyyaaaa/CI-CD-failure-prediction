# CI-CD-failure-prediction

# 🚀 CI/CD Pipeline Failure Prediction using Big Data Analytics

> An end-to-end Big Data and Machine Learning system that streams, processes, analyzes, and predicts CI/CD pipeline failures, enabling developers and DevOps teams to identify failure risks before they impact software delivery.


## 📌 Project Overview

Modern CI/CD pipelines generate large volumes of build logs, execution metadata, warnings, errors, and operational events. Analyzing this data manually to identify potential pipeline failures can be difficult and time-consuming.

The **CI/CD Pipeline Failure Prediction System** is an end-to-end data engineering and machine learning project designed to process CI/CD pipeline data and predict the likelihood of pipeline failure.

The system combines **real-time event streaming, object storage, distributed data processing, feature engineering, machine learning, relational storage, and interactive visualization** into a unified architecture.

### End-to-End Workflow

```text
CI/CD Dataset
      │
      ▼
Python Producer
      │
      ▼
Redpanda (Kafka-Compatible Broker)
      │
      ▼
Python Consumer
      │
      ▼
MinIO Object Storage
      │
      ▼
Apache Spark ETL
      │
      ▼
Feature Engineering
      │
      ├──────────────► CSV / Parquet
      │
      ▼
PostgreSQL
      │
      ▼
Machine Learning Model
      │
      ▼
Failure Probability & Risk Assessment
      │
      ▼
Interactive Streamlit Dashboard
```

The project demonstrates how **Big Data Analytics and Machine Learning** can be integrated to build a predictive analytics solution for modern DevOps environments.

---

## ✨ Core Features

* 🔄 Real-time CI/CD event simulation using a Python-based producer
* 📨 Event streaming through Redpanda, a Kafka-compatible message broker
* 📥 Real-time event consumption using a Python consumer service
* 🗄️ Raw log storage in MinIO, an S3-compatible object storage system
* ⚡ Distributed ETL processing using Apache Spark and PySpark
* 🛠️ Automated feature engineering from CI/CD build and log data
* 📁 Processed data generation in CSV and Parquet formats
* 🐘 Structured feature storage using PostgreSQL
* 🤖 Machine learning-based pipeline failure prediction
* 📊 Failure probability estimation for incoming pipeline metrics
* 🚦 Low, Medium, and High failure-risk classification
* 📈 Model evaluation using standard classification metrics
* 🖥️ Interactive Streamlit dashboard for analytics and live prediction
* 🧩 Modular application architecture for easier development and maintenance
* 🐳 Containerized infrastructure using Docker and Docker Compose

---

## 🏗️ System Architecture

The project is divided into three major functional layers.

### 1️⃣ Data Ingestion & Streaming Layer

The ingestion layer simulates CI/CD events from the source dataset and streams them through a Kafka-compatible infrastructure.

```text
Local CI/CD Dataset
        │
        ▼
Python Producer
        │
        ▼
Redpanda
        │
        ▼
Python Consumer
        │
        ▼
MinIO Raw Data Lake
```

The [`producer.py`](./producer.py) script reads CI/CD build metadata, logs, and labels from the source dataset and publishes events to the configured Redpanda topic.

The [`consumer_to_minio.py`](./consumer_to_minio.py) service continuously listens for incoming events and stores them as structured JSON objects in MinIO.

---

### 2️⃣ Data Engineering & Feature Processing Layer

The data engineering layer converts raw CI/CD logs into structured features suitable for machine learning.

```text
MinIO Raw Logs
      │
      ▼
Apache Spark / PySpark
      │
      ▼
ETL & Feature Engineering
      │
      ├────────► features.csv
      │
      ├────────► features.parquet
      │
      ▼
PostgreSQL
```

Apache Spark processes the raw pipeline data, extracts relevant features, and generates structured datasets for downstream analysis.

The processed features can also be persisted in PostgreSQL for structured querying and further analytics.

---

### 3️⃣ Machine Learning & Visualization Layer

The machine learning layer uses engineered features to predict whether a CI/CD pipeline is likely to succeed or fail.

```text
Processed Features
       │
       ▼
Machine Learning Model
       │
       ▼
Failure Probability
       │
       ▼
Risk Classification
       │
       ▼
Streamlit Dashboard
```

The trained model is serialized using **Joblib** and integrated directly with the Streamlit application, enabling live failure-risk predictions without retraining the model for every request.

---

## 💻 Technology Stack

| Category                | Technology              | Purpose                                          |
| :---------------------- | :---------------------- | :----------------------------------------------- |
| **Programming**         | Python                  | Core development language                        |
| **Streaming**           | Redpanda                | Kafka-compatible event streaming                 |
| **Messaging API**       | Kafka Python            | Producer and consumer communication              |
| **Object Storage**      | MinIO                   | S3-compatible raw data lake                      |
| **Big Data Processing** | Apache Spark / PySpark  | Distributed ETL and feature engineering          |
| **Database**            | PostgreSQL              | Structured feature and metadata storage          |
| **Data Processing**     | Pandas                  | Dataset manipulation and model input preparation |
| **Machine Learning**    | Scikit-learn            | Model training, prediction, and evaluation       |
| **Model Persistence**   | Joblib                  | Model serialization and loading                  |
| **Frontend**            | Streamlit               | Interactive analytics dashboard                  |
| **Styling**             | Custom CSS              | Dashboard UI/UX customization                    |
| **Infrastructure**      | Docker & Docker Compose | Containerized service orchestration              |
| **Version Control**     | Git & GitHub            | Source control and team collaboration            |

---

## 📊 Dataset Summary

The CI/CD dataset used in the project contains balanced successful and failed pipeline execution records.

| Metric          | Value |
| :-------------- | ----: |
| Projects        |    75 |
| Pipeline Pairs  |   250 |
| Total Logs      |   500 |
| Failed Logs     |   250 |
| Successful Logs |   250 |

The balanced distribution of successful and failed pipeline records supports supervised binary classification.

---

## ⚙️ Engineered Features

The Spark-based feature engineering pipeline extracts the following features from CI/CD logs:

| Feature           | Description                                   |
| :---------------- | :-------------------------------------------- |
| `log_length`      | Total length of the pipeline log              |
| `line_count`      | Number of lines in the log                    |
| `error_count`     | Number of error occurrences                   |
| `warning_count`   | Number of warning occurrences                 |
| `exception_count` | Number of exception occurrences               |
| `timeout_count`   | Number of timeout occurrences                 |
| `failed_count`    | Number of failure-related occurrences         |
| `success_count`   | Number of success-related occurrences         |
| `build_count`     | Number of build-related occurrences           |
| `job_count`       | Number of job-related occurrences             |
| `status_label`    | Target variable representing pipeline outcome |

### Target Labels

```text
status_label = 1  →  Failed Pipeline
status_label = 0  →  Successful Pipeline
```

The processed datasets are generated as:

```text
output/
├── features.csv
└── features.parquet
```

---

## 🤖 Machine Learning Module

The machine learning module uses the processed CI/CD features to train classification models capable of identifying potential pipeline failures.

### ML Workflow

```text
Processed Dataset
      │
      ▼
Feature Preparation
      │
      ▼
Model Training
      │
      ▼
Model Evaluation
      │
      ▼
Best Model Selection
      │
      ▼
Model Serialization
      │
      ▼
Live Failure Prediction
```

The selected model is persisted as:

```text
models/
└── best_model.pkl
```

Using model serialization allows the dashboard to load the trained model directly for inference.

---

## 🎯 Failure Risk Prediction

The application provides a live prediction interface where users can enter CI/CD pipeline metrics.

The model estimates the probability of pipeline failure and converts the result into an interpretable risk category.

```text
Pipeline Metrics
      │
      ▼
Input Preparation
      │
      ▼
Trained ML Model
      │
      ▼
Failure Probability
      │
      ▼
Risk Classification
      │
      ▼
Dashboard Result
```

### Risk Levels

|     Risk Level     | Interpretation                                              |
| :----------------: | :---------------------------------------------------------- |
|   🟢 **Low Risk**  | Pipeline has a relatively low predicted failure probability |
| 🟡 **Medium Risk** | Pipeline may require additional monitoring                  |
|  🔴 **High Risk**  | Pipeline has a high predicted failure probability           |

This allows users to interpret model predictions more easily than using raw probability values alone.

---

## 🔬 Comparative Model Analysis

To select the most suitable machine learning model for CI/CD pipeline failure prediction, the project performs a comparative analysis between two classification algorithms:

* **Logistic Regression**
* **Random Forest Classifier**

Both models are trained and evaluated using the same processed CI/CD dataset and the same stratified train-test split to ensure a fair comparison.

### Models Evaluated

| Model               | Configuration                                          | Purpose                                                                       |
| ------------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------- |
| Logistic Regression | StandardScaler + Logistic Regression (`max_iter=1000`) | Provides a simple linear baseline for failure prediction                      |
| Random Forest       | 200 decision trees (`n_estimators=200`)                | Captures non-linear relationships and interactions between CI/CD log features |

Feature scaling is applied to Logistic Regression using a Scikit-learn Pipeline containing `StandardScaler`. Random Forest does not require feature scaling.

### Training and Testing Strategy

The processed dataset is divided into:

* **80% Training Data**
* **20% Testing Data**

A stratified train-test split is used to maintain the proportion of successful and failed pipeline records in both sets.

The split uses a fixed `random_state=42` to ensure reproducible results.

### Evaluation Metrics

Each model is evaluated using:

* **Accuracy** — Overall percentage of correctly classified pipeline executions.
* **Precision** — Proportion of predicted pipeline failures that were actual failures.
* **Recall** — Proportion of actual pipeline failures correctly identified.
* **F1-Score** — Harmonic mean of Precision and Recall.

A detailed classification report containing class-wise Precision, Recall, and F1-Score is also generated for each model.

### Model Performance Comparison

| Model               | Accuracy | Precision | Recall | F1-Score |
| ------------------- | -------: | --------: | -----: | -------: |
| Logistic Regression |   56.00% |    63.64% | 28.00% |   38.89% |
| Random Forest       |   93.00% |    92.16% | 94.00% |   93.07% |
| XG Boost            |   94.00% |    94.00% | 94.00% |   94.00% |



### Best Model Selection

The project uses **F1-Score as the primary model-selection metric**.

After both models are trained and evaluated, their F1-scores are compared automatically. The model achieving the highest F1-score is selected as the final model.

The selected model is serialized using Joblib and stored at:

`models/best_model.pkl`

The saved model is subsequently loaded by the prediction module and Streamlit dashboard to generate live pipeline failure predictions.

Considering the negligible improvement in prediction accuracy and the additional computational complexity of XGBoost, Random Forest was selected as the final prediction model for the proposed framework. Random Forest provides an excellent trade-off between prediction accuracy, robustness, computational efficiency, and model interpretability. Its ensemble learning strategy effectively captures complex feature interactions while remaining easier to train and deploy in real-time CI/CD environments.

### Comparative Analysis Workflow

`Processed Dataset → Feature Selection → Stratified 80/20 Split → Train Logistic Regression → Train Random Forest → Evaluate Both Models → Compare F1-Scores → Select Best Model → Save as best_model.pkl`

This comparative approach ensures that the final prediction model is selected based on experimental performance rather than choosing a machine learning algorithm in advance.


---

## 🖥️ Interactive Dashboard

The project includes an interactive dashboard developed using **Streamlit**.

### 📊 Overview

Provides a high-level summary of the CI/CD failure prediction system and key model metrics.

### 🤖 Live Failure Prediction

Allows users to provide CI/CD pipeline metrics and receive:

* Predicted pipeline status
* Failure probability
* Failure-risk level

### 📈 Model Evaluation

Displays model performance metrics and evaluation visualizations.

### 🔄 Pipeline Analytics

Provides insights into the CI/CD data pipeline and processed pipeline information.

### ℹ️ Project Information

Explains the project architecture, technologies, workflow, and objectives.

The dashboard uses a custom blue-based design system with reusable UI components, custom CSS, metric cards, prediction cards, and consistent typography using **Plus Jakarta Sans**.

---

## 📁 Project Structure

```text
CI-CD-failure-prediction/
│
├── app.py
├── producer.py
├── consumer_to_minio.py
├── create_bucket.py
├── spark_pipeline.py
├── feature_pipeline.py
├── generate_processed_data.py
├── load_to_postgres.py
├── train_model.py
├── predict.py
├── test_postgres.py
│
├── docker-compose.yml
├── requirements.txt
├── README.md
├── LICENSE
│
├── config/
│   └── settings.py
│
├── dashboard/
│   ├── components.py
│   ├── theme.py
│   ├── sidebar.py
│   ├── overview.py
│   ├── prediction.py
│   ├── evaluation.py
│   ├── pipeline.py
│   ├── about.py
│   └── metrics.py
│
├── models/
│   └── best_model.pkl
│
├── output/
│   ├── features.csv
│   └── features.parquet
│
├── processed_data/
│
├── reports/
│   ├── confusion_matrix.png
│   ├── roc_curve.png
│   ├── pr_curve.png
│   └── feature_importance.png
│
└── dataset/
```

> **Note:** The exact directory structure may vary depending on the final version of the repository and generated artifacts.

---

## 🛠️ Getting Started

### Prerequisites

Before running the project, ensure the following tools are installed:

* Python 3.9+
* Docker
* Docker Compose
* Java/JDK compatible with the installed PySpark version
* Git

The project requires the following major Python libraries:

```text
pandas
scikit-learn
joblib
streamlit
pyspark
kafka-python
minio
psycopg2-binary
sqlalchemy
```

---

### 1️⃣ Clone the Repository

```bash
git clone https://github.com/Nxtyyaaaa/CI-CD-failure-prediction.git
cd CI-CD-failure-prediction
```

---

### 2️⃣ Create a Virtual Environment

#### macOS / Linux

```bash
python3 -m venv .venv
source .venv/bin/activate
```

#### Windows

```bash
python -m venv .venv
.venv\Scripts\activate
```

---

### 3️⃣ Install Dependencies

Using `requirements.txt`:

```bash
pip install -r requirements.txt
```

Alternatively, install the core dependencies manually:

```bash
pip install pandas scikit-learn joblib streamlit pyspark kafka-python minio psycopg2-binary sqlalchemy
```

---

## 🔐 Environment & Configuration

Infrastructure configuration is maintained in:

```text
config/settings.py
```

The default local development configuration includes:

| Service                   | Configuration    |
| :------------------------ | :--------------- |
| Redpanda Broker           | `localhost:9092` |
| Redpanda Topic            | `ci-cd-logs`     |
| MinIO API                 | `localhost:9000` |
| MinIO Console             | `localhost:9001` |
| MinIO Username            | `admin`          |
| MinIO Password            | `password123`    |
| Raw Logs Bucket           | `raw-logs`       |
| Processed Data Bucket     | `processed-data` |
| PostgreSQL Host Port      | `5433`           |
| PostgreSQL Container Port | `5432`           |
| PostgreSQL Database       | `cicd`           |
| PostgreSQL User           | `user`           |
| PostgreSQL Password       | `password`       |

> ⚠️ **Security Note:** These credentials are intended for local development only. Production credentials and secrets should be supplied through environment variables and must not be committed to source control.

A production-ready setup should use a `.env` file based on a `.env.example` template.

### Example `.env`

```env
KAFKA_BROKER=localhost:9092
KAFKA_TOPIC=ci-cd-logs

MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=admin
MINIO_SECRET_KEY=password123
MINIO_RAW_BUCKET=raw-logs
MINIO_PROCESSED_BUCKET=processed-data

POSTGRES_HOST=localhost
POSTGRES_PORT=5433
POSTGRES_DB=cicd
POSTGRES_USER=user
POSTGRES_PASSWORD=password
```

---

## 🚀 Running the Complete Pipeline

### Step 1: Start Infrastructure Services

Start Redpanda, MinIO, and PostgreSQL:

```bash
docker compose up -d
```

Verify that all containers are running:

```bash
docker compose ps
```

---

### Step 2: Initialize MinIO Buckets

```bash
python create_bucket.py
```

This initializes:

```text
raw-logs
processed-data
```

---

### Step 3: Start the Consumer

```bash
python consumer_to_minio.py
```

The consumer listens for incoming CI/CD events and stores them in MinIO.

> Keep this terminal running while streaming events.

---

### Step 4: Start the Producer

Open another terminal and run:

```bash
python producer.py
```

The producer reads CI/CD events from the source dataset and streams them through Redpanda.

---

### Step 5: Run the Spark ETL Pipeline

```bash
python spark_pipeline.py
```

The Spark pipeline processes raw CI/CD data, performs feature engineering, and generates structured datasets.

---

### Step 6: Load Features into PostgreSQL

```bash
python load_to_postgres.py
```

The processed features are stored in:

```text
Database: cicd
Table: features
```

---

### Step 7: Train the Machine Learning Model

```bash
python train_model.py
```

The selected trained model is persisted for future inference.

---

### Step 8: Test Prediction

```bash
python predict.py
```

This verifies that the trained model can successfully generate pipeline failure predictions.

---

### Step 9: Launch the Dashboard

```bash
streamlit run app.py
```

The application can then be accessed at:

```text
http://localhost:8501
```

---

## 🔍 Verifying the Infrastructure

### MinIO

Open the MinIO Console:

```text
http://localhost:9001
```

Default local credentials:

```text
Username: admin
Password: password123
```

Verify that JSON objects are being written to the `raw-logs` bucket.

### PostgreSQL

Test the PostgreSQL connection:

```bash
python test_postgres.py
```

Use port `5433` when connecting from the host machine with the default Docker configuration.

---

## ⚠️ Troubleshooting

### PostgreSQL Port Conflict

The PostgreSQL container uses internal port `5432`, mapped to host port `5433`.

```text
Host: localhost
Port: 5433
```

This avoids conflicts with locally installed PostgreSQL services that may already use port `5432`.

### Redpanda Connectivity

If the Python producer or consumer cannot connect to Redpanda:

```bash
docker compose ps
```

Confirm that the Redpanda container is running and that the broker is available at:

```text
localhost:9092
```

### Kafka Python Import Issues

Ensure that `kafka-python` is installed rather than an incompatible package named `kafka`.

```bash
pip uninstall kafka
pip install kafka-python
```

### PySpark Import Errors

If you encounter:

```text
ModuleNotFoundError: No module named 'pyspark'
```

Install PySpark:

```bash
pip install pyspark
```

Also verify that a compatible Java/JDK installation is available.

### Missing Model File

Ensure the trained model exists at:

```text
models/best_model.pkl
```

If the model has not yet been generated, run the model training pipeline before launching live predictions.

---

## 👥 Team & Collaboration

The project was developed collaboratively, with responsibilities divided across the end-to-end data and machine learning pipeline.

| Team Member         | Role                                 | Primary Responsibilities                                                                                       |                   GitHub                   |
| :------------------ | :----------------------------------- | :------------------------------------------------------------------------------------------------------------- | :----------------------------------------: |
| **Nitya Matta**     | Data Ingestion & Infrastructure Lead | Redpanda streaming, producer/consumer pipeline, MinIO integration, Docker infrastructure, PostgreSQL setup     | [@Nxtyyaaaa](https://github.com/Nxtyyaaaa) |
| **Aman Chaurasiya** | Data Engineering & Spark Lead        | Spark ETL, feature engineering, CSV/Parquet generation, PostgreSQL persistence, data pipeline validation       | [@Quickaman](https://github.com/Quickaman) |
| **Ankita Tripathy** | Machine Learning & Frontend Lead     | ML model development, model evaluation, failure-risk prediction, model integration, Streamlit dashboard, UI/UX | [@atrip0305](https://github.com/atrip0305) |

### Contribution Flow

```text
Nitya Matta
Data Ingestion & Streaming
        │
        ▼
Aman Chaurasiya
Data Engineering & Feature Processing
        │
        ▼
Ankita Tripathy
Machine Learning & Visualization
```

This division of responsibilities enables each module to operate independently while contributing to a unified end-to-end system.

---

## 🌿 Git Workflow

The team follows these recommended collaboration practices:

* Create separate branches for major features or modules
* Avoid direct development on the `main` branch
* Pull the latest changes before starting new work
* Use meaningful and descriptive commit messages
* Push completed work to the appropriate feature branch
* Use Pull Requests to review changes before merging
* Resolve merge conflicts before merging into `main`
* Keep generated files, virtual environments, credentials, and unnecessary large artifacts out of Git using `.gitignore`

---

## 🔄 CI/CD Status

<!-- Uncomment after adding a GitHub Actions workflow named ci.yml -->

<!--
[![CI/CD Status](https://github.com/Nxtyyaaaa/CI-CD-failure-prediction/actions/workflows/ci.yml/badge.svg)](https://github.com/Nxtyyaaaa/CI-CD-failure-prediction/actions/workflows/ci.yml)
-->

The repository can use GitHub Actions to automatically validate the application on every push or pull request.

```text
Code Push / Pull Request
        │
        ▼
Install Dependencies
        │
        ▼
Run Tests
        │
        ▼
Validate Data / ML Components
        │
        ▼
Build Verification
```

---

## 🎯 Project Objectives

The primary objectives of this project are to:

1. Build a scalable pipeline for collecting and processing CI/CD execution data.
2. Demonstrate real-time data streaming using Kafka-compatible infrastructure.
3. Use object storage to create a data lake for raw CI/CD logs.
4. Apply distributed data processing techniques using Apache Spark.
5. Extract meaningful features from unstructured CI/CD logs.
6. Train machine learning models to predict pipeline failures.
7. Estimate failure probability and provide interpretable risk levels.
8. Present predictions and analytics through an interactive dashboard.
9. Demonstrate the integration of Big Data, Machine Learning, DevOps, and visualization technologies in an end-to-end system.

---

## 🔮 Future Enhancements

* Integration with real CI/CD platforms such as GitHub Actions, Jenkins, and GitLab CI/CD
* Continuous ingestion of live pipeline execution data
* Automated model retraining when new pipeline data becomes available
* Model drift detection and performance monitoring
* Advanced NLP-based analysis of CI/CD logs
* Explainable AI techniques for identifying reasons behind predicted failures
* Automated alerts for high-risk pipeline executions
* Cloud deployment of the complete streaming and prediction infrastructure
* Role-based authentication for the dashboard
* Historical trend analysis and project-level failure analytics

---

## 📄 License

This project is licensed under the **MIT License**.

See the [`LICENSE`](./LICENSE) file for complete license information.

---

## 📌 Project Outcome

The **CI/CD Pipeline Failure Prediction System** demonstrates a complete end-to-end Big Data and Machine Learning workflow:

```text
Data Generation
      ↓
Real-Time Streaming
      ↓
Raw Data Storage
      ↓
Distributed ETL
      ↓
Feature Engineering
      ↓
Structured Data Storage
      ↓
Machine Learning
      ↓
Failure Prediction
      ↓
Risk Assessment
      ↓
Interactive Visualization
```

By combining **Redpanda, MinIO, Apache Spark, PostgreSQL, Scikit-learn, Streamlit, and Docker**, the project provides a practical architecture for transforming raw CI/CD pipeline data into actionable failure-risk predictions.

The resulting system enables users to analyze CI/CD pipeline behavior, evaluate machine learning performance, and estimate the risk of future pipeline failures through an accessible and interactive dashboard.

---

<p align="center">
  <b>Built with Python, Big Data Analytics, Machine Learning, and Streamlit</b>
</p>
