# GCP-Weather-Data-Pipeline

An automated, end-to-end Data Engineering pipeline that orchestrates the flow of real-time weather data from an external API into a Google Cloud-based "Lakehouse" architecture.

## 📌 Project Overview

This project implements a **Medallion Architecture** to process weather data for specific regional coordinates (e.g., Colombo and Galle, Sri Lanka). It leverages **Apache Airflow** running in **Docker** to handle extraction, cloud storage, and warehouse loading.

### 🏗️ Architecture

* **Orchestration**: Apache Airflow (Docker-Compose)
* **Extraction**: Python-based API requests (OpenWeatherMap API)
* **Data Lake (Bronze)**: Google Cloud Storage (GCS) for raw JSON landing
* **Data Warehouse (Silver)**: Google BigQuery for structured storage and analysis
* **Security**: IAM Service Accounts with Principle of Least Privilege (BigQuery Admin, Storage Admin)

---

## 🚀 Key Features & Challenges Solved

* **Infrastructure as Code**: Managed the environment using Docker to ensure portability across local and cloud environments.
* **Cloud Governance**: Successfully navigated and configured **GCP Organization Policies** (e.g., overriding `iam.disableServiceAccountKeyCreation`) to enable secure programmatic access.
* **Automated Schema Detection**: Utilized the `GCSToBigQueryOperator` with `autodetect=True` to dynamically handle API response changes.
* **Secure Secret Management**: Implemented Airflow Connections and `.gitignore` protocols to protect sensitive JSON service account keys and API credentials.

---

## 🛠️ Project Structure

```text
.
├── dags/
│   ├── weather_pipeline.py    # Main ETL logic
│   └── gcp_setup_test.py      # Infrastructure connectivity test
├── plugins/
│   └── secrets/               # (Local only) GCP Service Account Keys
├── logs/                      # Airflow execution logs
├── docker-compose.yaml        # Container orchestration
└── README.md

```

---

## ⚙️ Setup Instructions

1. **Clone the Repo**:
```bash
git clone https://github.com/Meesum9/GCP-Weather-Data-Pipeline.git

```


2. **Environment Setup**:
* Place your GCP Service Account JSON key in `plugins/secrets/gcp-key.json`.
* Ensure Docker Desktop is allocated at least **4GB of RAM**.


3. **Launch Airflow**:
```bash
docker compose up -d

```


4. **Configure Airflow UI**:
* Access at `http://localhost:8080`.
* Create a Google Cloud Connection named `google_cloud_default` pointing to `/opt/airflow/secrets/gcp-key.json`.



---

## 📈 Future Roadmap

* **Silver to Gold**: Implement dbt (Data Build Tool) for SQL-based transformations within BigQuery.
* **Data Visualization**: Connect Looker Studio to the BigQuery Gold tables for real-time weather dashboards.
* **Testing**: Add Great Expectations for data quality validation during the Bronze-to-Silver transition.
