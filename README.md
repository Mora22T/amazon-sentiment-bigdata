# Scalable Sentiment Analysis Pipeline for Amazon Product Reviews

Hadoop, Spark and Kafka pipeline for binary sentiment classification of Amazon reviews (CSCI461, Nile University). MIT licensed.

> Sections below cover infra and streaming (Member A). Preprocessing, training and results sections are added by Members B and C.

## Architecture

```
                 batch                                   stream
 Kaggle CSV ──► HDFS (namenode+datanode)      CSV replay ──► Kafka topic "reviews" (ZooKeeper)
                    │                                              │
                    ▼                                              ▼
          Spark preprocess/train ──► model (HDFS)      Spark Structured Streaming
                                          │                  │ loads model
                                          └──────────────────┤
                                                             ▼
                                                  MongoDB  sentiment.predictions
                                                             │
                                                             ▼
                                                   notebook charts (matplotlib)
```

| Service | Image | Host port |
|---|---|---|
| HDFS namenode / datanode | bde2020/hadoop 3.2.1 | UI 9871, RPC 9001 |
| Spark master / worker | built from apache/spark 3.5.3 (`docker/spark`) | UI 8080, 7077 |
| ZooKeeper / Kafka | confluentinc/cp 7.5.3 | Kafka 9092 (host), `kafka:29092` (containers) |
| MongoDB | mongo:7 (auth on) | 27017 |

Security: Mongo runs with auth; a least-privilege `sentiment_app` user (readWrite on `sentiment` only) is created by `docker/mongo-init.sh`. Credentials live in `.env` (git-ignored). The stream stores only review id, label, text and prediction. HDFS permissions are Member B's section.

## Run

Needs Docker Desktop, about 8 GB free RAM, Python 3.

```bash
cp .env.example .env            # then change the passwords
docker compose up -d --build    # first build downloads images; takes several minutes
docker compose ps               # all services Up

# create topic (auto-create is also on)
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists --topic reviews --partitions 1 --replication-factor 1

# STUB model so the stream runs before the real one exists
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/app/spark/make_stub_model.py

# terminal 1: stream (Kafka -> model -> Mongo)
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/app/spark/stream_predict.py
# terminal 2: replay rows at 200 rows/s
pip install kafka-python
python kafka/producer.py --csv data/test.csv --rate 200 --limit 5000
```

Git Bash on Windows rewrites `/opt/...` paths: run `export MSYS_NO_PATHCONV=1` first.
Swap in the real model: `stream_predict.py --model hdfs://namenode:9000/models/<name>`. Contract: a `PipelineModel` that reads column `text` and outputs `prediction` (0.0 negative, 1.0 positive).
Note: Kaggle labels are 1 (negative) and 2 (positive); the stub maps them to 0/1.

## Measured so far (stub model, synthetic data)
Smoke test only, not a result for the paper: 1,000 synthetic rows replayed at 200 rows/s; the stream wrote all 1,000 to Mongo; the largest micro-batch (999 rows) reported 648 rows/s write throughput on a single-worker laptop setup. Real throughput and accuracy numbers come after Member C's model and the Kaggle data exist.

## Team and ownership
| Member | Owns |
|---|---|
| A | docker-compose, Kafka producer, streaming job, Mongo auth, repo setup |
| B | data download, MapReduce baseline, preprocessing, analytics |
| C | training, evaluation, notebook, results |
