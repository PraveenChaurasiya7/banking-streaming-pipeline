# 🏦 Banking Real-Time Streaming Pipeline

An end-to-end real-time data engineering pipeline built for a banking 
institution to deliver targeted marketing offers to customers via SMS — 
triggered by live transaction events.

## 🏗️ Architecture

Kafka → PySpark Streaming → SMS API → S3 (Parquet) + Oracle DB → Athena

## 🛠️ Tech Stack

| Layer | Local (Learning) | Production |
|---|---|---|
| Ingestion | Kafka (Docker) | AWS MSK |
| Processing | PySpark local | Amazon EMR |
| Storage | Parquet + SQLite | S3 + Oracle DB |
| Query | DuckDB | Amazon Athena |
| Monitoring | Python + Gmail | AWS Glue + Lambda |

## 📋 Project Status

- [x] Step 1 — Project structure & config
- [x] Step 2 — Local Kafka + fake data generator
- [x] Step 3 — PySpark streaming job
- [x] Step 4 — Data enrichment
- [ ] Step 5 — SMS notification
- [ ] Step 6 — Storage layer
- [ ] Step 7 — Query layer (DuckDB)
- [ ] Step 8 — Monitoring & alerts

## 🚀 How to Run Locally

### Prerequisites
- Python 3.8+
- Docker Desktop

### Setup
```bash
# 1. Clone the repo
git clone https://github.com/YOUR_USERNAME/banking-streaming-pipeline.git
cd banking-streaming-pipeline

# 2. Create and activate a virtual environment
python3 -m venv venv
source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Start Kafka
docker-compose up -d

# 5. Generate reference data
python scripts/generate_reference_data.py

# 6. Start transaction producer
python scripts/data_generator.py --mode slow
```

## 📁 Project Structure
```
banking-streaming-pipeline/
├── config/             # Centralised configuration
├── src/
│   ├── streaming/      # PySpark Kafka consumer
│   ├── enrichment/     # Data joins & transformations
│   ├── notification/   # SMS API integration
│   ├── storage/        # S3 + Oracle writers
│   └── monitoring/     # Glue job + Lambda notifier
├── scripts/            # Data generator & setup scripts
├── tests/              # Unit tests
└── docker-compose.yml  # Local Kafka setup
```
