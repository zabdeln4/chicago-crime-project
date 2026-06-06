# Part 05 – Real-Time Streaming Pipeline
## Chicago Crime Incidents · Kafka + PyFlink

---

## Architecture

```
crimes.csv
    │
    ▼
producer.py ──► Kafka: crime-events ──► flink_job.py ──► Kafka: crime-aggregates ──► consumer_monitor.py
                                              │
                                              └──────────► Kafka: arrest-alerts ──► consumer_monitor.py
```

---

## File Descriptions

### `docker-compose.yml`
Defines all services that run together:
- **Zookeeper** — required by Kafka for cluster coordination
- **Kafka** — the message broker that holds all topics and messages
- **Kafka-UI** — web dashboard to inspect topics and messages at `localhost:8090`
- **Flink JobManager** — Flink master node that manages the streaming job
- **Flink TaskManager** — Flink worker node that executes the job
- **streaming-app** — Python container where producer, Flink job, and monitor run

### `Dockerfile`
Builds the `streaming-app` container:
- Base image: Python 3.10 slim
- Installs Java (required by PyFlink to communicate with the Flink JVM)
- Installs Python packages from `requirements.txt`
- Downloads the Flink-Kafka connector JAR so Flink can read/write Kafka topics

### `requirements.txt`
Python dependencies:
- `kafka-python` — Kafka producer/consumer client
- `apache-flink` — PyFlink for streaming job
- `pandas` — CSV loading and preprocessing in the producer

### `setup_topics.py`
Creates the 3 Kafka topics before anything runs:
- **`crime-events`** — raw crime records published by the producer
- **`crime-aggregates`** — windowed statistics output by Flink
- **`arrest-alerts`** — high-priority crime alerts output by Flink

Must be run once after every `docker compose up`.

### `producer.py`
Simulates a live data stream from the historical CSV file:
- Reads `crimes.csv` and sorts records by date
- Renames raw CSV columns (e.g. `DATE  OF OCCURRENCE`) to clean names (e.g. `Date`)
- Publishes each record as a JSON message to the `crime-events` Kafka topic
- `--delay 0.01` sends one record every 10ms (~100 records/second)
- `--speed 500` uses timestamp gaps between records for realistic simulation
- Think of it as simulating a real city system sending live crime reports

### `flink_job.py`
The core streaming analytics engine using Flink SQL Table API.
Runs 3 parallel pipelines:

**Pipeline A — Beat aggregates (1-minute tumbling window)**
- Every 1 minute, counts total incidents and arrests grouped by police Beat
- Output fields: `beat`, `incidents`, `arrests`, `arrest_rate`
- Sink: `crime-aggregates` Kafka topic

**Pipeline B — Domestic incidents per Ward (5-minute sliding window)**
- Every 1 minute, looks back 5 minutes and counts domestic incidents per Ward
- Sliding windows overlap — gives a smoother rolling view of trends
- Sink: `crime-aggregates` Kafka topic

**Pipeline C — High-priority crime alerts (pass-through filter)**
- Instantly forwards HOMICIDE, BATTERY, ASSAULT, ROBBERY, KIDNAPPING records
- No windowing — pure real-time filter
- Sink: `arrest-alerts` Kafka topic

Uses **processing time** (wall clock) so windows close every real minute
regardless of the timestamps in the data.

### `consumer_monitor.py`
Terminal dashboard that reads from both output Kafka topics and prints colored results:
- **Blue** = aggregate window results from `crime-aggregates`
- **Red**  = alert events from `arrest-alerts`

Used for demo and debugging purposes.

---

## Flink Pipelines Summary

| Pipeline | Type | Window | Key | Output |
|----------|------|--------|-----|--------|
| A | Tumbling | 1 minute | Beat | incidents, arrests, arrest_rate |
| B | Sliding  | 5 min / 1 min slide | Ward | incidents, domestic_count, rate |
| C | Filter   | none (real-time) | — | HOMICIDE / BATTERY / ASSAULT / ROBBERY / KIDNAPPING |

---

## Kafka Topics

| Topic | Producer | Consumer | Content |
|-------|----------|----------|---------|
| `crime-events` | producer.py | flink_job.py | Raw crime records (JSON) |
| `crime-aggregates` | flink_job.py | consumer_monitor.py | Windowed stats (JSON) |
| `arrest-alerts` | flink_job.py | consumer_monitor.py | High-priority alerts (JSON) |

---

## Prerequisites

- GitHub Codespace with Docker Compose available
- Chicago crimes CSV file placed in the `data/` folder

---

## Folder Structure

```
project/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── setup_topics.py
├── producer.py
├── flink_job.py
├── consumer_monitor.py
├── data/
│   └── crimes.csv          ← Chicago crimes CSV file goes here
└── output/                 ← Created automatically by Flink
    └── aggregates/
```

---

## Step-by-Step Setup

### 1. Place the dataset
Download a subset from the Chicago Data Portal and place it at:
```
data/crimes.csv
```

### 2. Start all services
```bash
docker compose up -d --build
```
Wait ~30 seconds for Kafka to become healthy. Check status:
```bash
docker compose ps
```

### 3. Create Kafka topics
```bash
docker exec -it streaming-app python setup_topics.py
```
Expected output:
```
Created topic: crime-events
Created topic: crime-aggregates
Created topic: arrest-alerts
```

### 4. Start the Flink job (Terminal 1)
```bash
docker exec -it streaming-app python flink_job.py
```
Leave running. You should see:
```
Starting Pipeline A/B/C...
All pipelines running. Waiting for data...
```

### 5. Start the producer (Terminal 2)
```bash
docker exec -it streaming-app python producer.py --csv /app/data/crimes.csv --delay 0.01
```
You should see:
```
Loaded XX,XXX records spanning ... → ...
Sent 1,000/XX,XXX records  (92 rec/s) ...
```

### 6. Monitor results (Terminal 3)
```bash
docker exec -it streaming-app python consumer_monitor.py
```
You should see colored output like:
```
[AGG 1min_tumbling | 02:00–02:01] beat=  722  incidents=  14  arrests/domestic=  3  rate=21.43%
[ALERT] BATTERY              | Beat=  412 | Ward=  5 | Arrest=N | ts=2026-05-02T03:03:00
```

### 7. Open web dashboards
- Flink UI → `http://localhost:8081` — running jobs, throughput, watermarks
- Kafka UI → `http://localhost:8090` — topics, messages, consumer lag

---

## Stopping

```bash
docker compose down        # stop containers (topics lost)
docker compose stop        # pause containers (topics preserved)
docker compose start       # resume paused containers
```

> Use `stop`/`start` instead of `down`/`up` to preserve Kafka topics between sessions.

---

## Output Schema

### `crime-aggregates`
```json
{
  "window_start": "2026-05-02 02:00:00.000",
  "window_end":   "2026-05-02 02:01:00.000",
  "window_type":  "1min_tumbling",
  "key_name":     "beat",
  "key_value":    "722",
  "incidents":    14,
  "arrests":      3,
  "arrest_rate":  0.2143
}
```

### `arrest-alerts`
```json
{
  "Case Number":  "JG123456",
  "Date":         "2026-05-02T03:03:00",
  "Primary Type": "BATTERY",
  "Beat":         "412",
  "Ward":         "5",
  "Arrest":       "N",
  "Domestic":     "N"
}
```

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `NoBrokersAvailable` | Wait longer — Kafka takes ~30s to start. Re-run `setup_topics.py`. |
| `UnknownTopicOrPartitionException` | Topics were lost after `docker compose down`. Re-run `setup_topics.py`. |
| Producer loads CSV but sends nothing | Use `--delay 0.01` instead of `--speed` |
| No output in consumer monitor | Wait ~1 minute for first window to close |
| Port 8081/8090 not accessible | Use Codespace PORTS tab in VS Code to forward ports |
| `FileNotFoundError` for crimes.csv | Ensure file is in `data/` folder, then restart with `docker compose down && docker compose up -d` |
