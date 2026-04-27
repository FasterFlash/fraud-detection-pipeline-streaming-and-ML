# 🚨 Fraud Detection Platform (Streaming + ML)

## Overview

End-to-end **real-time fraud detection pipeline** built with modern data
engineering and MLOps practices. This project simulates high-throughput
transaction streams, processes them through a medallion architecture,
and prepares feature-rich datasets for machine learning.

------------------------------------------------------------------------

## 🧠 Architecture Diagram

                ┌──────────────┐
                │  Producer    │
                │ (Faker Data) │
                └──────┬───────┘
                       │
                       ▼
            ┌────────────────────┐
            │   Redpanda (Kafka) │
            └─────────┬──────────┘
                      │
                      ▼
            ┌────────────────────┐
            │    Consumer        │
            │ (Batch + Validate) │
            └─────────┬──────────┘
                      │
                      ▼
            ┌────────────────────┐
            │   MinIO (Bronze)   │
            │  Raw Parquet Files │
            └─────────┬──────────┘
                      │
                      ▼
            ┌────────────────────┐
            │     DuckDB         │
            │ Silver + Gold      │
            └─────────┬──────────┘
                      │
                      ▼
            ┌────────────────────┐
            │   XGBoost Model    │
            └─────────┬──────────┘
                      │
                      ▼
            ┌────────────────────┐
            │      MLflow        │
            │ Experiment Tracking│
            └────────────────────┘

------------------------------------------------------------------------

## ⚙️ Tech Stack

-   **Streaming:** Redpanda (Kafka-compatible)
-   **Storage:** MinIO (S3-compatible)
-   **Warehouse:** DuckDB (OLAP)
-   **Orchestration:** Apache Airflow
-   **ML:** XGBoost
-   **Tracking:** MLflow
-   **Language:** Python

------------------------------------------------------------------------

## 📁 Project Structure

    fraud-detection-platform/
    ├── infra/
    │   └── docker-compose.yml
    ├── services/
    │   ├── generator/
    │   │   └── producer.py
    │   ├── processor/
    │   │   ├── consumer.py
    │   │   └── enrichment.py
    ├── data/
    ├── logs/
    ├── dags/
    ├── requirements.txt
    └── .env

------------------------------------------------------------------------

## 🔄 Data Pipeline

1.  **Generation**
    -   Synthetic transactions using Faker
    -   Injected fraud patterns (high amount, burst, anomaly)
2.  **Streaming**
    -   Events pushed to Kafka topic (`raw_transactions`)
3.  **Ingestion (Bronze Layer)**
    -   Batched consumption
    -   Stored as Parquet in MinIO
4.  **Transformation (Silver + Gold)**
    -   DuckDB performs:
        -   Window functions
        -   Feature engineering
        -   Behavioral modeling

------------------------------------------------------------------------

## 🧩 Feature Engineering

### Core Features

-   Transaction Amount
-   Timestamp
-   Merchant Category

### Advanced Features

-   `tx_velocity_1h`, `tx_velocity_24h`
-   `amt_zscore`
-   `amt_vs_avg_ratio`
-   `sec_since_last_tx`
-   `is_burst_tx`
-   `is_new_merchant`
-   `is_night_tx`

------------------------------------------------------------------------

## 📊 Observability

  Tool          URL
  ------------- -----------------------
  Redpanda UI   http://localhost:8080
  MinIO         http://localhost:9001
  Airflow       http://localhost:8081
  MLflow        http://localhost:5000

------------------------------------------------------------------------

## 🚀 Setup & Run

``` bash
# Start infra
docker-compose up -d

# Producer
python services/generator/src/producer.py

# Consumer
python services/processor/consumer.py

# Feature Engineering
python services/processor/enrichment.py
```

------------------------------------------------------------------------

## 📈 Current Status

-   ✅ Streaming pipeline operational
-   ✅ Bronze layer (data lake)
-   ✅ Gold layer (feature engineering)
-   🔜 Model training & evaluation
-   🔜 Real-time inference API

------------------------------------------------------------------------

## 🎯 Resume Value

-   End-to-end data pipeline (streaming + batch)
-   Medallion architecture implementation
-   Feature engineering for anomaly detection
-   Kafka + S3 + OLAP integration
-   MLOps (MLflow tracking ready)

------------------------------------------------------------------------

## 📌 Future Work

-   Real-time inference API (FastAPI)
-   Model drift detection
-   Feature store abstraction
-   Multi-user fraud graph modeling

------------------------------------------------------------------------

## Author

Tarun Ch
