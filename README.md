# 🚖 End-to-End Containerized Rideshare ELT Pipeline

![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED.svg)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.9.0-017CEE.svg)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-PySpark-E25A1C.svg)
![dbt](https://img.shields.io/badge/dbt-Data_Build_Tool-FF694B.svg)
![Google Cloud](https://img.shields.io/badge/GCP-GCS_%7C_BigQuery-4285F4.svg)

## 📌 Project Overview

This project is an automated, containerized **End-to-End ELT (Extract, Load, Transform)** data pipeline. It simulates a real-world scenario of ingesting daily rideshare data from an operational API, processing it in a scalable way, and loading it into a cloud data warehouse for downstream analytics.

The pipeline isolates compute from storage, utilizes industry-standard columnar formats (Parquet), and enforces strict data quality tests using software engineering best practices.

## 🏗️ Architecture & Data Flow

```mermaid
graph TD
    subgraph Local_Host ["💻 Windows Host Machine"]
        API[FastAPI Server <br/> Local Operational DB]
    end

    subgraph Docker_Env ["🐳 Docker Environment (Linux Container)"]
        subgraph Airflow ["Apache Airflow (Orchestration)"]
            direction TB
            T1[Task 1: extract_and_load_api <br/> Python]
            T2[Task 2: transform_with_spark <br/> PySpark]
            T3[Task 3: dbt_build_and_test <br/> dbt Core]

            T1 --> T2 --> T3
        end
    end

    subgraph GCP ["☁️ Google Cloud Platform (GCP)"]
        GCS_RAW[(Raw Data Lake <br/> GCS: JSON)]
        GCS_PROC[(Processed Data <br/> GCS: Parquet)]
        BQ[(Data Warehouse <br/> BigQuery)]
    end

    API -- "1. Extracts Data via host.docker.internal" --> T1
    T1 -- "2. Uploads Raw JSON" --> GCS_RAW

    GCS_RAW -- "3. Reads JSON" --> T2
    T2 -- "4. Cleans & Writes Parquet" --> GCS_PROC

    GCS_PROC -. "5. Mounted as External Table" .-> BQ
    T3 -- "6. Executes SQL Models & Tests" --> BQ

    classDef cloud fill:#e8f0fe,stroke:#1a73e8,stroke-width:2px,color:#000;
    classDef local fill:#fce8e6,stroke:#c5221f,stroke-width:2px,color:#000;
    classDef docker fill:#e6f4ea,stroke:#1e8e3e,stroke-width:2px,color:#000;
    classDef task fill:#fef7e0,stroke:#f29900,stroke-width:2px,color:#000;

    class GCS_RAW,GCS_PROC,BQ cloud;
    class API local;
    class Docker_Env docker;
    class T1,T2,T3 task;
```

## 🛠️ Tech Stack & Roles

- **Data Source:** Simulated REST API (FastAPI).
- **Orchestration:** Apache Airflow (Dockerized).
- **Data Lake:** Google Cloud Storage (GCS).
- **Compute Engine:** Apache Spark (PySpark).
- **Data Warehouse:** Google BigQuery.
- **Transformation & Testing:** dbt (Data Build Tool).

## 🚀 Step-by-Step Pipeline Execution

### 1. Extraction (`requests` to GCS)

A Python script connects to the local FastAPI server via Docker's internal network (`host.docker.internal`). It pulls the daily rideshare data in JSON format and directly uploads it to a raw bucket in Google Cloud Storage.

### 2. Processing (PySpark to Parquet)

PySpark reads the raw JSON from GCS into a DataFrame. It enforces a strict schema, cleans the timestamps, partitions the data by date, and writes it back to a processed directory in GCS in highly optimized **Parquet** format.

### 3. Warehousing & Testing (dbt & BigQuery)

dbt mounts the processed Parquet files as external tables in BigQuery. It then executes SQL models to build materialized analytical views (e.g., `daily_trip_summary`) and runs automated `schema.yml` tests to guarantee uniqueness and non-null constraints on critical columns.

## 🧠 Engineering Challenges Solved

- **Dependency Hell:** Manually resolved deep dependency conflicts between modern data libraries (`dbt-bigquery`) and Airflow's Celery Worker system (`click` and `redis` modules) by creating a highly customized Dockerfile with explicitly pinned library versions.
- **Docker Network Isolation:** Bridged the Linux Docker container network with the Windows host machine to allow the containerized ingestion script to communicate with the local FastAPI server.
- **Cross-Platform Compatibility:** Eliminated Windows/Hadoop `.dll` compilation errors for PySpark by fully containerizing the execution environment in a standard Linux image equipped with Java 17.

## 📂 Repository Structure

```text
rideshare_pipeline/
├── dags/
│   ├── scripts/
│   │   ├── ingest_to_gcs.py        # Task 1: API to GCS
│   │   └── process_with_spark.py   # Task 2: PySpark Processing
│   ├── rideshare_dbt/              # Task 3: dbt Models & Tests
│   └── rideshare_elt.py            # Airflow DAG Definition
├── Dockerfile                      # Custom Airflow + Java + Spark Image
├── docker-compose.yaml             # Cluster Configuration
└── README.md
```
