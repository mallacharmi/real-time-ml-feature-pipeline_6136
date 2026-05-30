# Real-Time ML Feature Engineering Pipeline

A production-style, real-time feature engineering pipeline built on **Apache Kafka** and **Apache Flink** (PyFlink). Features are computed using event-time windowing with watermarks and served via a compacted Kafka topic acting as a lightweight feature store.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Docker Compose Network                        │
│                                                                      │
│  ┌─────────────┐   user-events (3 partitions)    ┌──────────────┐  │
│  │             │──────────────────────────────────▶              │  │
│  │  Producer   │   content-metadata (compacted)  │  Flink Job   │  │
│  │  (Python)   │──────────────────────────────────▶  (PyFlink)  │  │
│  └─────────────┘                                 │              │  │
│                                                  │  • Tumbling  │  │
│  ┌─────────────┐   feature-store (compacted)     │    1h window │  │
│  │  Dashboard  │◀─────────────────────────────────  • Sliding  │  │
│  │ (Streamlit) │                                 │    15m/5m   │  │
│  └─────────────┘                                 │  • Stream⨝  │  │
│                                                  │    Table    │  │
│  ┌───────────────────────────────────────────┐   └──────────────┘  │
│  │  Apache Kafka (+ Zookeeper)               │                      │
│  └───────────────────────────────────────────┘                      │
│                                                                      │
│  ┌─────────────────────┐                                            │
│  │  Flink Cluster      │   JobManager :8081 (UI)                    │
│  │  JobManager         │                                            │
│  │  TaskManager        │                                            │
│  └─────────────────────┘                                            │
└─────────────────────────────────────────────────────────────────────┘
```

### Kafka Topics

| Topic              | Partitions | Cleanup Policy | Purpose                          |
|--------------------|-----------|----------------|----------------------------------|
| `user-events`      | 3         | delete         | Raw user interaction stream      |
| `content-metadata` | 1         | compact        | Content lookup table (KTable)    |
| `feature-store`    | 3         | compact        | Computed ML features (latest)    |
| `flink-metrics`    | 1         | delete         | Pipeline observability metrics   |

### Features Computed

| Feature Name              | Entity      | Window                     | Description                            |
|---------------------------|-------------|----------------------------|----------------------------------------|
| `click_rate`              | `user_id`   | 1-hour tumbling            | clicks / total events                  |
| `avg_dwell_time`          | `user_id`   | 1-hour tumbling            | mean dwell_time_ms                     |
| `engagement_rate`         | `content_id`| 15-min sliding / 5-min slide | (likes + shares) / views             |
| `category_affinity_score` | `user_id:category` | 1-hour tumbling via stream-table join | event count per category |

---

## Prerequisites

- **Docker** ≥ 24.0
- **Docker Compose** ≥ 2.20
- 8 GB RAM recommended (Flink + Kafka are memory-intensive)

---

## Quick Start

### 1. Clone / unzip the project

```bash
git clone <repo-url>
cd real-time-ml-feature-pipeline
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env if you need to override defaults
```

### 3. Start all services

```bash
docker compose up --build -d
```

> All services include healthchecks; `kafka-init` will wait until Kafka is healthy before creating topics. Expect ~3–5 minutes for full startup on first run (Flink JAR download).

### 4. Verify startup

```bash
# Check all services are healthy
docker compose ps

# Stream producer logs
docker logs -f producer

# Check Kafka topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
    --describe --topic content-metadata

# Verify feature-store is receiving data
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic feature-store \
    --from-beginning \
    --max-messages 10
```

### 5. Open the dashboard

Navigate to **http://localhost:8501** in your browser.

### 6. Inspect the Flink UI

Navigate to **http://localhost:8081** to see the Flink job, watermark progress, and operator metrics.

---

## Service Endpoints

| Service            | URL                          | Notes                    |
|--------------------|------------------------------|--------------------------|
| Dashboard          | http://localhost:8501        | Streamlit UI             |
| Flink Job Manager  | http://localhost:8081        | Flink Web UI             |
| Kafka              | localhost:29092              | External listener        |

---

## Running the Batch Analysis

The batch analysis script computes the same features using pandas on a static snapshot and compares against streaming results:

```bash
# Inside the Docker network
docker exec flink-job python3 batch_analysis.py

# Locally (requires kafka-python + pandas)
pip install kafka-python pandas
BOOTSTRAP_SERVERS=localhost:29092 python batch-analysis/batch_analysis.py
```

---

## Environment Variables Reference

See [`.env.example`](.env.example) for the full list. Key variables:

| Variable                     | Default     | Description                                    |
|------------------------------|-------------|------------------------------------------------|
| `BOOTSTRAP_SERVERS`          | kafka:9092  | Kafka bootstrap address                        |
| `LATE_EVENT_RATIO`           | 0.05        | Fraction of late events (must be ≥ 0.05)       |
| `WATERMARK_DELAY_SECONDS`    | 30          | Flink watermark out-of-orderness tolerance     |
| `TUMBLING_WINDOW_MINUTES`    | 60          | User feature window size                       |
| `SLIDING_WINDOW_MINUTES`     | 15          | Content feature window size                    |
| `SLIDING_WINDOW_SLIDE_MINUTES`| 5          | Content feature slide interval                 |
| `TIME_ACCELERATION_FACTOR`   | 60          | Simulated seconds per real second              |

---

## Stopping the Pipeline

```bash
docker compose down
# Remove volumes to start fresh
docker compose down -v
```

---

## Troubleshooting

### Windows not firing
The most common cause is the watermark not advancing. Check:
1. Is the producer generating events? (`docker logs producer`)
2. Is `event_time` being parsed correctly? Check Flink logs: `docker logs flink-taskmanager`
3. Open the Flink UI → Jobs → your job → Watermarks tab.

### Kafka consumer group stuck
Reset the consumer group:
```bash
docker exec kafka kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group flink-datastream-consumer \
    --reset-offsets --to-latest --execute \
    --topic user-events
```

### Flink job not appearing in UI
Check job submission logs:
```bash
docker logs flink-job
```

### Port conflicts
If ports 8501, 8081, or 9092 are in use, override in `.env`:
```env
# (external port mapping must be changed in docker-compose.yml)
```

---

## Project Structure

```
.
├── docker-compose.yml          # All services orchestration
├── .env.example                # Environment variable documentation
├── submission.json             # Evaluation configuration
├── ANALYSIS.md                 # Batch vs. streaming analysis + late event report
├── README.md                   # This file
├── scripts/
│   └── create-topics.sh        # Kafka topic initialisation
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py             # Data producer with user archetypes + late events
├── flink-job/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── job.py                  # PyFlink job (DataStream + Table API)
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py                  # Streamlit observability dashboard
└── batch-analysis/
    └── batch_analysis.py       # Offline batch feature computation for comparison
```
