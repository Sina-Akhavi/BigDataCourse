# Big Data Course Project – Phase 1: Historical Transaction Stream Replayer

A local streaming ingestion pipeline that reads historical Ethereum transactions from a Parquet dataset, converts each record into a 9-field JSON message (preserving historical `block_timestamp` and adding UTC `ingestion_time`), and publishes it to Apache Kafka (`raw-tx-stream`) at a configurable rate.

## Repository Structure

```text
phase1/
├── README.md                # Setup and execution guide
├── docker-compose.yml       # Single-node Apache Kafka 3.9.0 (KRaft mode)
├── requirements.txt         # Python dependencies
├── .gitignore               # Excludes large Parquet files, .venv, and secrets
├── producer/
│   └── replayer.py          # Parquet-to-Kafka rate-controlled data replayer
├── data/                    # Place ethereum_1.2M.parquet here (excluded from Git)
├── outputs/                 # Consumer samples, benchmark logs, and offset evidence
└── reports/                 # Phase 1 short report (PDF & HTML)
```

> **Note:** The shared dataset (`data/ethereum_1.2M.parquet`) is excluded from version control via `.gitignore`. Place the file inside `data/` before running the replayer.

## Prerequisites & Tool Versions

Minimum requirements: Python 3.10+, Docker with Docker Compose, and Git.

| Tool / Library | Tested Version |
| :--- | :--- |
| Python | `3.11.18` |
| Docker | `28.1.1` (build `4eba377`) |
| Docker Compose | `v2.35.1` |
| Git | `2.25.1` |
| Apache Kafka Image | `apache/kafka:3.9.0` (KRaft mode) |
| `confluent-kafka` | `2.16.2` |
| `pyarrow` | `26.0.1` |

Verify local readiness:

```bash
python --version
docker --version
docker compose version
git --version
```

## Step-by-Step Execution Guide

### 1. Start Kafka

Launch the single-node KRaft Kafka broker in the background:

```bash
docker compose up -d
```

Wait ~5–10 seconds for the broker to initialize, then verify it is running:

```bash
docker ps
```

### 2. Create the `raw-tx-stream` Topic

Create the topic with `1` partition and replication factor `1`:

```bash
docker exec -it bigdata-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic raw-tx-stream \
  --partitions 1 \
  --replication-factor 1
```

Confirm topic creation:

```bash
docker exec -it bigdata-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic raw-tx-stream
```

### 3. Set Up the Python Environment

Create a Python 3.10+ virtual environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

*(If using `uv`: `uv venv --python 3.11 .venv && source .venv/bin/activate && uv pip install -r requirements.txt`)*

### 4. Run the Replayer (`--rate` and `--limit`)

The replayer accepts `--input`, `--topic`, `--bootstrap-servers`, `--rate` (messages/sec), and `--limit` (number of records; `0` sends all records).

**Smoke test (5 messages at 5 msg/sec):**

```bash
python -u producer/replayer.py \
  --input data/ethereum_1.2M.parquet \
  --rate 5 \
  --limit 5
```

**Rate benchmark 1 (10,000 messages at 100 msg/sec):**

```bash
python -u producer/replayer.py \
  --input data/ethereum_1.2M.parquet \
  --rate 100 \
  --limit 10000 | tee outputs/rate_100.log
```

**Rate benchmark 2 (10,000 messages at 500 msg/sec):**

```bash
python -u producer/replayer.py \
  --input data/ethereum_1.2M.parquet \
  --rate 500 \
  --limit 10000 | tee outputs/rate_500.log
```

### 5. Observe Messages with Kafka Consumer & Check Offsets

Read 5 sample JSON messages from `raw-tx-stream`:

```bash
docker exec -it bigdata-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic raw-tx-stream \
  --from-beginning \
  --max-messages 5
```

Verify total persisted message count on the broker:

```bash
docker exec -it bigdata-kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 \
  --topic raw-tx-stream
```

### 6. Stop & Clean Up

```bash
docker compose down -v
```
