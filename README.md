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

## Batch pipeline (Member B): data, preprocessing, analytics

Data: `data/download.sh` fetches the Kaggle binary reviews; `scripts/hdfs_load.sh` copies `train.csv` (3.6M rows) and `test.csv` into HDFS `/data/raw`. HDFS permissions: `/data` and `/models` are mode 750 (owner rwx, group r-x, others none), so raw reviews are not world-readable. Spark must therefore run as the HDFS owner (`HADOOP_USER_NAME=root` on this dev cluster); running as the image's `spark` user fails with `Permission denied`.

```bash
export MSYS_NO_PATHCONV=1
# preprocess: HDFS CSV -> cleaned Parquet (/data/clean/reviews) + text-only TF-IDF pipeline (/models/preproc)
docker run --rm --network bigdataproject_default -e HADOOP_USER_NAME=root \
  -v "$PWD/spark:/opt/app/spark" -v "$PWD/results:/opt/app/results" -w /opt/app sentiment-spark:3.5.3 \
  /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 4g --conf spark.sql.shuffle.partitions=32 \
  spark/preprocess.py --input hdfs:///data/raw/train.csv --report results/preprocess_report.json
# analytics: same command with spark/analytics.py --input hdfs:///data/clean/reviews --out results/analytics.json
```

Memory: Docker Desktop had about 7.7 GB here. A 6 GB driver was killed by the kernel (out of memory); 4 GB with `local[4]` completes.

Cleaning steps (counts in `results/preprocess_report.json`): drop null/empty label or text, drop invalid labels, drop duplicate (title + text), drop review-length outliers by IQR, then lower-case, strip HTML, punctuation and escaped newlines, tokenise, remove stop words and build hashed TF-IDF features (16,384 dims).

Measured on the full training set (3.6M reviews, single node, 366 s): every stage kept 3,600,000 rows and the classes are balanced at 1,800,000 each. The IQR length bounds are 1 to 1,096 characters (Q1 206, Q3 562) and Kaggle reviews are capped near 1,000 characters, so the filter removed nothing on this dataset. The before/after evidence is the text-normalisation examples in the report.

Analytics (`results/analytics.json`, Spark SQL with `ROW_NUMBER() OVER (PARTITION BY label ...)`): mean review length is 38.3 tokens for negative and 36.1 for positive reviews (median 34 and 31); the top terms per class are listed in the file.

Tests: `tests/test_preprocess.py` and `tests/test_analytics.py` need PySpark. They skip themselves when it is missing, so a green run with "skipped" means they did not run. In the Spark image, add `/opt/spark/python` and the py4j zip to `PYTHONPATH` and `pip install pytest`.

## Team and ownership
| Member | Owns |
|---|---|
| A | docker-compose, Kafka producer, streaming job, Mongo auth, repo setup |
| B | data download, MapReduce baseline, preprocessing, analytics |
| C | training, evaluation, notebook, results |
