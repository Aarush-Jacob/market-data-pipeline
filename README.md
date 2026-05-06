# Streaming Market Data Pipeline & Analytics Dashboard

A production-style streaming data pipeline that ingests live equity market data, processes it through Apache Kafka and PySpark Structured Streaming, stores it in a partitioned AWS S3 data lake, and surfaces insights through a published Tableau Public dashboard.

**2,374,001 total records** processed and stored across the data lake.

---

## Architecture

```
Massive API (400+ tickers)
        ↓
  Apache Kafka (KRaft)
        ↓
PySpark Structured Streaming
        ↓
  AWS S3 — Medallion Architecture
  ├── raw/        (JSON, as-ingested)
  ├── cleaned/    (Parquet, validated)
  └── aggregated/ (Parquet, per-ticker stats)
        ↓
  AWS Athena (SQL queries)
        ↓
  Amazon Redshift (analytical warehouse)
        ↓
  Tableau Public Dashboard
```

All components deployed and running 24/7 on **AWS EC2 (t2.medium, Amazon Linux 2023)**.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Python, Massive/Polygon.io API |
| Message Queue | Apache Kafka 3.6.0 (KRaft mode) |
| Stream Processing | PySpark 3.5.0 Structured Streaming |
| Data Lake | AWS S3 (medallion architecture) |
| Ad-hoc Querying | AWS Athena |
| Data Warehouse | Amazon Redshift Serverless |
| Visualization | Tableau Public |
| Compute | AWS EC2 t2.medium (us-east-2) |

---

## Pipeline Components

### Producer (`producer/producer.py`)
- Pulls previous-day OHLCV data for 400+ tickers every 60 seconds via Massive API
- Publishes each record as JSON to Kafka topic `market_data`
- Logs total events to `data/producer.log`

### Consumer (`consumer/consumer.py`)
- PySpark Structured Streaming job reading from Kafka every 30 seconds
- Writes three S3 layers:
  - **Raw**: Raw JSON as ingested
  - **Cleaned**: Deduplicated, validated Parquet
  - **Aggregated**: Per-ticker stats (avg_close, close_stddev, avg_volume, volume_stddev, period_high, period_low, avg_vwap, price_range_pct, volume_anomaly flag)

### Backfill (`data/backfill_yfinance.py`)
- Pulls 5 years of daily OHLCV data for 221 tickers using yfinance
- Writes directly to S3 `cleaned/backfill/` in Parquet format
- Loaded 272,349 historical records in a single run

---

## Data Lake Structure

```
s3://market-pipeline-aarush/
├── raw/                    # Raw Kafka JSON events
├── cleaned/
│   ├── backfill/           # 272,349 historical records (yfinance)
│   └── [live parquet files] # 2M+ streaming events
├── aggregated/             # Per-ticker aggregate stats
├── checkpoints/            # Spark streaming checkpoints
└── athena-results/         # Athena query output
```

---

## Athena Queries

**Row count — 2,374,001 total records:**
```sql
SELECT COUNT(*) FROM market_pipeline.market_live;
```

**Top 20 most volatile tickers:**
```sql
SELECT
    ticker,
    ROUND(AVG(close), 2) AS avg_close,
    ROUND(STDDEV(close), 2) AS price_stddev,
    ROUND(STDDEV(close) / AVG(close) * 100, 2) AS volatility_pct
FROM market_pipeline.market_cleaned
GROUP BY ticker
ORDER BY volatility_pct DESC
LIMIT 20;
```

**Volume anomaly detection (3x spike):**
```sql
SELECT
    ticker,
    volume,
    ROUND(avg_vol, 0) AS avg_volume,
    ROUND(volume / avg_vol, 2) AS volume_spike_ratio
FROM (
    SELECT *,
        AVG(volume) OVER (PARTITION BY ticker) AS avg_vol
    FROM market_pipeline.market_cleaned
)
WHERE volume > avg_vol * 3
ORDER BY volume_spike_ratio DESC
LIMIT 20;
```

**Top 20 price performers (5-year):**
```sql
SELECT
    ticker,
    ROUND(MIN(close), 2) AS price_5yr_ago,
    ROUND(MAX(close), 2) AS peak_price,
    ROUND(((MAX(close) - MIN(close)) / MIN(close)) * 100, 2) AS pct_gain
FROM market_pipeline.market_cleaned
GROUP BY ticker
ORDER BY pct_gain DESC
LIMIT 20;
```

---

## Dashboard

Live Tableau Public dashboard tracking price trends, volume anomalies, and volatility rankings across 221 tickers.

**[View Dashboard →](https://public.tableau.com/app/profile/aarush.jacob/viz/MarketDataPipeline/Dashboard1)**

---

## Key Metrics

| Metric | Value |
|---|---|
| Total records in data lake | 2,374,001 |
| Historical backfill records | 272,349 |
| Tickers tracked | 400+ (live), 221 (historical) |
| Streaming throughput | ~393 events/batch, every 60s |
| S3 storage (live cleaned) | ~420 MB |
| Historical data range | 5 years daily OHLCV |

---

## Setup

### Prerequisites
- Python 3.9+
- Java 17
- Apache Kafka 3.6.0
- PySpark 3.5.0
- AWS account with S3, Athena, Redshift access

### Configuration
Copy `config.example.py` to `config.py` and fill in your credentials:
```python
API_KEY = "your_massive_api_key"
AWS_ACCESS_KEY = "your_aws_access_key"
AWS_SECRET_KEY = "your_aws_secret_key"
AWS_BUCKET_NAME = "your_s3_bucket"
AWS_REGION = "us-east-1"
```

### Running the Pipeline
```bash
# Start Kafka
cd ~/kafka
KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" bin/kafka-server-start.sh config/kraft/server.properties

# Start producer
nohup python3 producer/producer.py > data/producer.log 2>&1 &

# Start consumer
nohup python3 consumer/consumer.py > data/consumer.log 2>&1 &
```

### Historical Backfill
```bash
pip3 install yfinance boto3
python3 data/backfill_yfinance.py
```

---

## Project Structure

```
market_pipeline/
├── producer/
│   └── producer.py          # Kafka producer
├── consumer/
│   └── consumer.py          # PySpark streaming consumer
├── data/
│   ├── backfill_yfinance.py # Historical data backfill
│   └── metrics.py           # S3 metrics checker
├── config.example.py        # Config template (copy to config.py)
└── README.md
```

---

*Deployed on AWS EC2 | Data lake on AWS S3 | Built with Apache Kafka, PySpark, Athena, Redshift, and Tableau*
