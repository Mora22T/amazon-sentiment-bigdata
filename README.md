# Scalable Sentiment Analysis Pipeline for Amazon Product Reviews

Hadoop, Spark and Kafka pipeline for binary sentiment classification of Amazon reviews (CSCI461, Nile University). MIT licensed.

Public repository: <https://github.com/Mora22T/amazon-sentiment-bigdata>

> Paper (IEEE format): `paper/main.tex`, compiled to `paper/main.pdf`. For Overleaf: New Project > Upload Project > `paper/overleaf.zip`. View-only Overleaf project: <https://www.overleaf.com/project/6b2e8f275f850f8dffcd1b84/share#1e9354d2baa7e56c3ed93576c57026edf216a5421a0c20ba>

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

Security: Mongo runs with auth; a least-privilege `sentiment_app` user (readWrite on `sentiment` only) is created by `docker/mongo-init.sh`. Credentials live in `.env` (git-ignored). The stream stores only review id, label, text and prediction. HDFS permissions are covered in Hamza Salah Mohamed's section below.

## Infrastructure and streaming (Omar Tarek Amer)

- **Stack:** `docker-compose.yml` runs seven services: HDFS namenode and datanode, Spark master and worker, ZooKeeper, Kafka and MongoDB. One `docker compose up -d --build` starts everything the same way on every machine.
- **Spark image:** `docker/spark/Dockerfile` builds on apache/spark 3.5.3 and adds numpy, pymongo and the Kafka connector jars, so batch jobs, the stream and the evaluator all run from one image.
- **MongoDB security:** auth is on. `docker/mongo-init.sh` creates `sentiment_app`, a user that can only read and write the `sentiment` database. Passwords live in an untracked `.env`; the repo ships only `.env.example`.
- **Kafka producer:** `kafka/producer.py` replays a CSV into a topic at a fixed `--rate`. It skips the CSV header (a bug found during the live run and fixed), and `--limit` counts reviews actually sent.
- **Streaming job:** `spark/stream_predict.py` reads the topic with Structured Streaming, applies any saved `PipelineModel` that reads `text` and writes `prediction`, and writes each micro-batch to MongoDB. It caps batches at 2,000 offsets, checkpoints its Kafka position, and logs rows and rows/s per batch.
- **Stub model:** `spark/make_stub_model.py` saves a clearly marked placeholder with the same contract, so the stream was built and tested before the real model existed.
- **Stream evaluation (with Abdelrahman Bassem Mohamed):** `scripts/stream_eval.py` checks stored versus distinct ids, accuracy against the true labels, and per-batch throughput. Results are in Abdelrahman's section below.
- **Repo setup:** MIT licence, `.gitignore` (no data or secrets committed), LF line endings, branch-per-feature rules and the issue list in `docs/ISSUES.md`, plus the architecture and run sections of this README.
- **Tests:** `tests/test_producer.py` covers CSV parsing, header skipping and `--limit`.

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
python kafka/producer.py --csv data/raw/amazon_review_sa_binary_csv/test.csv --rate 200 --limit 5000
```

Git Bash on Windows rewrites `/opt/...` paths: run `export MSYS_NO_PATHCONV=1` first.
Swap in the real model: `stream_predict.py --model hdfs://namenode:9000/models/<name>`. Contract: a `PipelineModel` that reads column `text` and outputs `prediction` (0.0 negative, 1.0 positive).
Note: Kaggle labels are 1 (negative) and 2 (positive); the stub maps them to 0/1.

## Measured so far (stub model, synthetic data)
Smoke test only, not a result for the paper: 1,000 synthetic rows replayed at 200 rows/s; the stream wrote all 1,000 to Mongo; the largest micro-batch (999 rows) reported 648 rows/s write throughput on a single-worker laptop setup. Superseded by the real-model results in Abdelrahman Bassem Mohamed's section below.

## Batch pipeline (Hamza Salah Mohamed): data, preprocessing, analytics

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

Data inspection: before filtering, `preprocess.py` prints the schema, data types and basic statistics of each raw column (nulls, approximate distinct values, min/mean/stddev/max length) and saves them under `raw_inspection` in the report; `output_schema` records the cleaned Parquet types. On the full training set no label or text is missing, 77 titles are (the model does not use the title), and texts run from 4 to 1,010 characters (mean 405.1).

Training versus test/stream: the fitted text cleaning and TF-IDF pipeline is applied unchanged to training, test and streaming text. The duplicate and IQR length filters run on training data only, because they choose what the model learns from. The test set drops only rows with an invalid label or empty text: removing long or repeated reviews there would change the benchmark, could flatter the scores, and would not match live use, where every incoming review needs a prediction.

Measured on the full training set (3.6M reviews, single node, 322 s): every stage kept 3,600,000 rows and the classes are balanced at 1,800,000 each. The IQR length bounds are 1 to 1,096 characters (Q1 206, Q3 562) and Kaggle reviews are capped near 1,000 characters, so the filter removed nothing on this dataset. The before/after evidence is the text-normalisation examples in the report.

MapReduce baseline: `bash scripts/run_mapreduce.sh` runs `mapreduce/mapper.py` and `reducer.py` as a Hadoop Streaming job on a YARN cluster (the course lab compose: `namenode`, `resourcemanager`, `nodemanager`). It counts words per class on `data/sample/train_100k.csv` (99,999 reviews; recreate it with `bash data/make_sample.sh`). The NodeManager image has no Python, so the script ships a standalone CPython build to the tasks with `-archives`. Output, job log and HDFS listing go to `results/mapreduce/`. Local check without Hadoop: `python mapreduce/mapper.py < data/sample/train_100k.csv | sort | python mapreduce/reducer.py`. Measured run (`job_1797356101013_0001`, YARN, 2 maps + 1 reduce, 28 s): 100,001 input lines, 7,728,867 map output pairs, 139,541 distinct class-word counts; details in `results/mapreduce/summary.json`.

Analytics (`results/analytics.json`, Spark SQL with `ROW_NUMBER() OVER (PARTITION BY label ...)`): mean review length is 38.3 tokens for negative and 36.1 for positive reviews (median 34 and 31); the top terms per class are listed in the file.

Tests: `tests/test_preprocess.py` and `tests/test_analytics.py` need PySpark. They skip themselves when it is missing, so a green run with "skipped" means they did not run. In the Spark image, add `/opt/spark/python` and the py4j zip to `PYTHONPATH` and `pip install pytest`.

## Training, evaluation and results (Abdelrahman Bassem Mohamed)

`spark/train.py` selects a model, trains it on all 3.6M cleaned reviews and evaluates it on the held-out `test.csv` (400,000 reviews, never used for selection). It saves a full `PipelineModel` (the preprocessing stages plus the classifier) to `hdfs:///models/sentiment`: it reads the raw column `text` and outputs `prediction`, which is the contract `stream_predict.py` expects.

```bash
# same Docker run as preprocessing (see Hamza Salah Mohamed's section), with spark/train.py
... spark-submit --master "local[4]" --driver-memory 4g --conf spark.sql.shuffle.partitions=32 \
    spark/train.py --report results/train_report.json
# stream the real model (use --model, a fresh topic and collection)
... spark-submit --master "local[2]" --driver-memory 2g spark/stream_predict.py \
    --model hdfs://namenode:9000/models/sentiment --topic reviews_live --collection predictions_eval
python scripts/stream_eval.py --log stream.log --collection predictions_eval --rate 500   # inside the Spark image
```

**Method.** Candidates: logistic regression, linear SVM (each at regularisation 1e-6, 1e-5, 1e-4, 100 iterations) and multinomial Naive Bayes, fitted on 80% of a 10% sample (359,689 rows) and scored on the other 20%. The winner on validation F1 is refit on the full training set. Seed 42.

**Selection (validation F1).** Linear SVM 0.8477 (reg 1e-4, selected), 0.8475 (1e-6), 0.8471 (1e-5); logistic regression 0.8472 at all three settings; Naive Bayes 0.8009. The linear models are within 0.001 of each other, so the choice among them is not meaningful. Naive Bayes' AUC (0.537) is not comparable: Spark's evaluator uses a raw log-probability that is not a usable score for Naive Bayes; its accuracy and F1 are valid.

**Held-out test (400,000 reviews).**

| Metric | Value |
|---|---|
| Accuracy | 0.8623 |
| Precision / recall (positive) | 0.8578 / 0.8686 |
| F1 | 0.8631 |
| AUC | 0.9323 |
| Confusion (tn / fp / fn / tp) | 171,194 / 28,806 / 26,288 / 173,712 |

Accuracy on a 5% sample of the training data is 0.8657, so the model is not overfitting. The refit on 3.6M rows took 37 s and the whole job 172 s (single node, 4 GB driver). A first run with 20 iterations is kept in `results/train_report_baseline_iter20.json`; its test accuracy (0.8622) is the same, so more iterations did not help. The test file was therefore scored twice, once per run, but test scores were never used to choose a model or setting. **Limitation:** the likely ceiling is the feature space (16,384 hashed unigram TF-IDF features). Bigrams or more features would likely help; that needs a new preprocessing run and was not done.

**Streaming with the real model** (`results/stream_report.json`). 20,000 test reviews replayed live at 500 rows/s through Kafka, the saved pipeline and MongoDB on one node (`local[2]`, 2 GB driver). All 20,000 were stored with distinct ids. Accuracy 0.8613 and F1 0.8658 on the 19,999 real reviews, which matches the offline result. Throughput, taken from the per-micro-batch log (rows divided by count plus write time): median 786 rows/s, overall 706 rows/s over 118 micro-batches, range 10 to 1,266 (the first and last batches are partial). The stream kept up with the 500 rows/s producer; this does not measure the maximum rate it could sustain. One row was the CSV header replayed by the producer, a bug since fixed (`fix/producer-skip-header`); `stream_eval.py` excludes such rows and reports them as `ignored_rows`. Delivery to Mongo is at-least-once: Spark checkpoints Kafka offsets, but a crash in the middle of a micro-batch makes that batch run again on restart and its rows are inserted twice. This run had no restart, so its 20,000 distinct ids stand; `stream_eval.py` reports `stored_rows` and `distinct_ids` side by side so duplicates would show. Making writes idempotent (upsert on `id`) is the fix if restarts matter.

**Notebook.** `notebooks/results.ipynb` reads the JSON reports in `results/` and draws the charts (saved to `results/figures/`).

## Team and ownership
| Member | Owns |
|---|---|
| A, Omar Tarek Amer | docker-compose, Kafka producer, streaming job, Mongo auth, repo setup |
| B, Hamza Salah Mohamed | data download, MapReduce baseline, preprocessing, analytics |
| C, Abdelrahman Bassem Mohamed | training, evaluation, notebook, results |
