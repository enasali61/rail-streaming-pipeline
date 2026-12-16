# Real-Time Rail Network Analytics Pipeline

An end-to-end **streaming + batch data pipeline** built on live Finnish train data from the [Digitraffic](https://www.digitraffic.fi/en/railway-traffic/) REST API. Live train positions, speeds and delays are ingested through Flume and Kafka, processed with Spark Structured Streaming, served to a real-time Grafana dashboard through InfluxDB, and archived in HDFS for batch analytics with Spark.

Everything runs locally with a single `docker compose up`.
<<<<<<< HEAD
<img width="1865" height="620" alt="Screenshot (429)" src="https://github.com/user-attachments/assets/f1f800d8-4c38-46ee-b17b-96faf5397388" />
=======

![Architecture](docs/full%20dashboard.png)

![Dashboard](docs/panel1.png)
>>>>>>> 6f0f3e1 (Update project files and fixes)

## Features

- **Live ingestion:** a Python producer polls the Digitraffic API and appends JSON lines to a log file.
- **Log shipping:** Apache Flume tails the log file and publishes each event to a Kafka topic.
- **Stream processing:** Spark Structured Streaming parses the JSON, filters invalid records, and writes to two sinks at once.
- **Real-time dashboard:** InfluxDB + Grafana, refreshing every 5 seconds (speed gauges, live train map, delays by operator and category, top delayed trains).
- **Archiving:** micro-batch CSV files land in HDFS, and a second Flume agent also lands the raw Kafka events in HDFS.
- **Batch analytics:** a Spark batch job aggregates the archive (summary per train category, top delayed trains) and writes the results back to HDFS.

## Tech Stack

| Layer | Technology |
|---|---|
| Data source | Digitraffic Finland REST API |
| Producer | Python |
| Ingestion | Apache Flume 1.7 (file source, Kafka sink) |
| Messaging | Apache Kafka 3.7 (KRaft mode, no ZooKeeper) |
| Stream processing | Apache Spark 3.3 Structured Streaming (PySpark) |
| Storage | HDFS (Hadoop 3.2.1), InfluxDB 2.7 |
| Visualization | Grafana |
| Orchestration | Docker Compose |

## Data Flow

1. `producer/train_producer.py` polls the Digitraffic API and appends JSON lines to `logs/trains.log`.
2. **Flume** (`tail -F` source, Kafka sink) publishes every new line to the Kafka topic `web-logs`.
3. **Spark Structured Streaming** (`spark/spark_app.py`) subscribes to `web-logs`, parses the JSON with an explicit schema, drops invalid records, and writes to:
   - **InfluxDB** (`bucket: weblogs`, `measurement: train_locations`) through `foreachBatch`, using the InfluxDB HTTP line-protocol API. Rows without coordinates or speed are skipped.
   - **HDFS** as CSV micro-batch files in `/weblogs/trains_live` (2-minute trigger).
4. **Grafana** queries InfluxDB with Flux every 5 seconds.
5. A **second Flume agent** (Kafka source, HDFS sink) also archives the raw events in `/weblogs/data`.
6. **Spark batch** (`spark/train_analysis.py`) reads the archived CSVs and writes aggregated results to `/weblogs/analysis`.

## Project Structure

```
.
├── docker-compose.yml
├── .env.example               # copy to .env and fill in your InfluxDB token
├── producer/
│   ├── train_producer.py      # polls Digitraffic, writes JSON lines
│   └── requirements.txt
├── flume/
│   ├── conf/                  # flume-kafka.conf, flume-hdfs.conf, log4j.properties
│   └── lib/                   # Hadoop client jars (downloaded by script, not committed)
├── spark/
│   ├── spark_app.py           # Structured Streaming job
│   └── train_analysis.py      # batch analytics job
├── Grafana Dashboards        # exported dashboard JSON
├── scripts/
│   ├── download-jars.ps1      # fetches the jars Flume needs for HDFS
│   └── hdfs_read_test.py
├── docs/                      # architecture and dashboard images
└── logs/                      # trains.log is written here at runtime
```

## Getting Started

**Prerequisites:** Docker Desktop, Python 3.9+, and about 8 GB of free RAM.

```powershell
# 1. Clone
git clone https://github.com/enasali61/rail-streaming-pipeline.git
cd rail-streaming-pipeline

# 2. Download the jars Flume needs to write to HDFS
powershell -ExecutionPolicy Bypass -File scripts/download-jars.ps1

# 3. Create your env file
copy .env.example .env

# 4. Start the stack
docker compose up -d
```

**Set up InfluxDB (first run only)**

1. Open http://localhost:8086 and create the initial user with organization `bigdata` and bucket `weblogs`.
2. Go to *Load Data → API Tokens*, create a token, and paste it into `.env` as `INFLUX_TOKEN`.
3. Recreate Spark so it picks the token up: `docker compose up -d --force-recreate spark-master`

**Prepare HDFS**

```powershell
docker exec namenode hdfs dfs -mkdir -p /weblogs
docker exec namenode hdfs dfs -chmod -R 777 /weblogs
```

**Run the pipeline**

```powershell
# Start the producer (keep this terminal open)
pip install -r producer/requirements.txt
python producer/train_producer.py

# Submit the streaming job
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 `
  /opt/spark-apps/spark_app.py
```

**Grafana**

1. Open http://localhost:3000 (default login `admin` / `admin`).
2. Add an InfluxDB data source: query language **Flux**, URL `http://influxdb:8086`, organization `bigdata`, your token, default bucket `weblogs`.
3. Import `grafana/dashboards/train-dashboard.json` through *Dashboards → New → Import*.

**Batch analytics** (after some data has been archived)

```powershell
docker exec spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/train_analysis.py
docker exec namenode hdfs dfs -ls /weblogs/analysis
```

## Troubleshooting

- **`Error sending to InfluxDB: HTTP Error 401`**: the token is missing or wrong. Check `.env`, then recreate Spark with `docker compose up -d --force-recreate spark-master`. You can confirm the variable reached the container with `docker exec spark-master sh -c 'test -n "$INFLUX_TOKEN" && echo set || echo missing'`.
- **Grafana map shows no trains:** the producer or the streaming job is not running, or the time range is too old. Set the range to "Last 5 minutes".
- **Old data conflicts after changing the schema:** if you change which values are tags and which are fields, delete the old points first:
  ```powershell
  docker exec influxdb influx delete --org bigdata --bucket weblogs --token <YOUR_TOKEN> --start 1970-01-01T00:00:00Z --stop 2100-01-01T00:00:00Z --predicate '_measurement="train_locations"'
  ```

## Service URLs

| Service | URL |
|---|---|
| Grafana | http://localhost:3000 |
| Kafka UI | http://localhost:8080 |
| Spark Master UI | http://localhost:8081 |
| HDFS NameNode UI | http://localhost:9870 |
| InfluxDB | http://localhost:8086 |

## Dashboard Panels

- Maximum and average train speed (gauges)
- Moving trains per minute
- Live train map
- Average speed by train category
- Average delay by operator and by category
- Top 10 most delayed trains

## Design Decisions

- **Kafka between ingestion and processing** decouples the producer from Spark, so either side can restart without losing the stream, and more consumers (like the HDFS agent) can read the same topic.
- **One parsed stream, two sinks:** the same Spark query feeds the low-latency path (InfluxDB) and the archive path (HDFS).
- **`foreachBatch` for InfluxDB**, because Spark has no native InfluxDB sink. Each micro-batch is written as line protocol over HTTP.
- **`train_number` as an InfluxDB tag**, together with `train_type`, `category` and `operator`. This makes it cheap to filter and group per train in Grafana (for example the latest position of each train on the map). The trade-off is higher series cardinality: it is fine for a few hundred active trains, but at much larger scale it would need rethinking. Speed, coordinates and delay stay as fields.
- **Explicit JSON schema** in Spark, with invalid rows filtered out before they reach either sink.

## Limitations and Next Steps

- Single-node Docker setup (one Kafka broker, one DataNode), so it is a demo environment, not a production cluster.
- The HDFS Flume agent uses a memory channel, so events can be lost if it crashes. A file channel would fix that.
- The InfluxDB writer collects each micro-batch on the Spark driver. That is fine for this data volume, but `foreachPartition` would scale better.
- Archived data is CSV; Parquet would be smaller and faster for the batch job.
- Ideas: schedule the batch job (for example with Airflow), add Grafana alerts for large delays, and add unit tests for the parsing logic.

## Data

Train data comes from [Digitraffic](https://www.digitraffic.fi) (Fintraffic). See their site for the license and usage terms.
