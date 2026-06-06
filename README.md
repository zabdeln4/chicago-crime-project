# Part 05 – Real-Time Streaming Pipeline
## Chicago Crime Incidents · Kafka + PyFlink

---

## Architecture

```
Chicago Crimes CSV
       │
       ▼
  producer.py  ──►  Kafka topic: crime-events  ──►  PyFlink (flink_job.py)
                                                          │
                          ┌───────────────────────────────┤
                          │                               │
                          ▼                               ▼
              Kafka: crime-aggregates          Kafka: arrest-alerts
              (district & domestic windows)    (HOMICIDE / BATTERY / etc.)
                          │                               │
                          ▼                               ▼
                  output/aggregates/             output/alerts/
                  (text files)                   (text files)
```

### Flink Pipelines
| Pipeline | Window | Key | Output |
|----------|--------|-----|--------|
| A – District stats | 1-min tumbling | District | incidents, arrests, arrest_rate |
| B – Domestic incidents | 5-min sliding / 1-min slide | Community Area | domestic_count, domestic_rate |
| C – Priority alerts | pass-through filter | — | HOMICIDE / BATTERY / ASSAULT / ROBBERY / KIDNAPPING |

---

## Prerequisites

- GitHub Codespace with **Docker Compose** available (default on standard images)
- Chicago crimes CSV downloaded locally, or mounted into the container

---

## Step-by-Step

### 1 · Clone / place files

Put all files in one folder (e.g. `part05_streaming/`):

```
part05_streaming/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── setup_topics.py
├── producer.py
├── flink_job.py
├── consumer_monitor.py
├── data/
│   └── crimes.csv          ← your Chicago crimes CSV
└── output/                 ← created automatically
```

### 2 · Get the dataset

Download a subset (e.g., year 2023) from Chicago Data Portal:
```
https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2
```
Export as CSV and place in `data/crimes.csv`.

For quick testing, limit to ~100 k rows.

### 3 · Start all services

```bash
cd part05_streaming
docker compose up -d --build
```

Wait ~30 seconds for Kafka to be healthy.
Check status:
```bash
docker compose ps
```

### 4 · Create Kafka topics

```bash
docker exec -it streaming-app python setup_topics.py
```

Expected output:
```
Created topic: crime-events
Created topic: crime-aggregates
Created topic: arrest-alerts
```

### 5 · Start the Flink job

```bash
docker exec -it streaming-app python flink_job.py
```

Leave this terminal open. The job runs continuously.

### 6 · Start the producer

Open a second terminal:
```bash
docker exec -it streaming-app python producer.py \
    --csv /app/data/crimes.csv \
    --speed 500 \
    --limit 100000
```

`--speed 500` means 500× faster than real time (good for demos).
Use `--delay 0.001` instead for a fixed 1 ms between messages.

### 7 · Monitor results (optional third terminal)

```bash
# Watch both topics
docker exec -it streaming-app python consumer_monitor.py

# Watch only aggregates
docker exec -it streaming-app python consumer_monitor.py --topic crime-aggregates

# Watch only alerts
docker exec -it streaming-app python consumer_monitor.py --topic arrest-alerts
```

### 8 · Flink Web UI

Open in browser: **http://localhost:8081**
- See running jobs, throughput, watermarks, and backpressure.

### 9 · Kafka UI

Open in browser: **http://localhost:8090**
- Browse topics, inspect messages, check consumer group lag.


---

## Stopping

```bash
docker compose down          # stop containers, keep volumes
docker compose down -v       # stop and delete volumes
```

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `NoBrokersAvailable` | Wait longer; Kafka takes ~20s. Re-run `setup_topics.py`. |
| Producer finishes but no Flink output | Check watermarks in Flink UI — may need more events to close windows |
| `ClassNotFoundException` for Kafka connector | Ensure `flink-sql-connector-kafka-3.1.0-1.18.jar` is in `/opt/flink/lib/` |
| Port 8081 not accessible in Codespace | Use Codespace port-forwarding (PORTS tab in VS Code) |

---

## Output Schema

### `crime-aggregates` (district window)
```json
{
  "window_type":  "1min_tumbling",
  "window_start": 1672531260000,
  "window_end":   1672531320000,
  "district":     "011",
  "incidents":    47,
  "arrests":      12,
  "arrest_rate":  0.2553
}
```

### `crime-aggregates` (domestic window)
```json
{
  "window_type":      "5min_sliding",
  "window_start":     1672531200000,
  "window_end":       1672531500000,
  "community_area":   "25",
  "total_incidents":  89,
  "domestic_count":   31,
  "domestic_rate":    0.3483
}
```

### `arrest-alerts`
```json
{
  "ID": 12345678,
  "Date": "2023-01-15T02:30:00",
  "Primary Type": "HOMICIDE",
  "District": "011",
  "Beat": "1123",
  "Arrest": true,
  "arrest_flag": 1,
  "is_night": 1,
  "event_ts": 1673749800000
}
```
