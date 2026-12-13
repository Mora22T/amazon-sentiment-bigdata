"""Structured Streaming: Kafka topic -> saved PipelineModel -> MongoDB, with throughput logging.

Input contract (from kafka/producer.py): JSON {id, label, title, text}.
Model contract: a PipelineModel that reads column "text" and outputs "prediction" (0.0 neg / 1.0 pos).
Output: sentiment.predictions in Mongo (id, text, label, prediction). No user data beyond review text.

Run (inside spark-master container):
  spark-submit --master spark://spark-master:7077 /opt/app/spark/stream_predict.py \
      --model file:///opt/app/models/stub_model
"""
import argparse
import os
import time

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StringType, StructField, StructType

SCHEMA = StructType([StructField(n, StringType()) for n in ("id", "label", "title", "text")])


def make_writer(uri, db, coll, state):
    def write_partition(rows):
        from pymongo import MongoClient  # imported on the executor
        docs = [{"id": r["id"], "label": r["label"], "text": r["text"],
                 "prediction": float(r["prediction"])} for r in rows]
        if docs:
            MongoClient(uri)[db][coll].insert_many(docs)

    def write_batch(batch_df, batch_id):
        t0 = time.time()
        n = batch_df.count()
        batch_df.foreachPartition(write_partition)
        dt = time.time() - t0
        state["rows"] += n
        print(f"[batch {batch_id}] rows={n} write_time={dt:.2f}s "
              f"throughput={n / dt if dt else 0:.1f} rows/s total={state['rows']}", flush=True)
    return write_batch


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model", default="file:///opt/app/models/stub_model")
    p.add_argument("--bootstrap", default="kafka:29092")
    p.add_argument("--topic", default="reviews")
    p.add_argument("--mongo-host", default="mongo:27017")
    p.add_argument("--db", default="sentiment")
    p.add_argument("--collection", default="predictions")
    p.add_argument("--checkpoint", default="/tmp/stream_ckpt")
    p.add_argument("--max-offsets", type=int, default=2000, help="cap rows per micro-batch")
    p.add_argument("--starting", default="earliest", choices=["earliest", "latest"])
    a = p.parse_args()

    user, pwd = os.environ["MONGO_APP_USER"], os.environ["MONGO_APP_PASSWORD"]
    uri = f"mongodb://{user}:{pwd}@{a.mongo_host}/{a.db}?authSource={a.db}"

    spark = SparkSession.builder.appName("stream_predict").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    model = PipelineModel.load(a.model)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", a.topic)
           .option("startingOffsets", a.starting)
           .option("maxOffsetsPerTrigger", a.max_offsets).load())
    reviews = (raw.select(from_json(col("value").cast("string"), SCHEMA).alias("r"))
               .select("r.*").dropna(subset=["text"]))
    preds = model.transform(reviews).select("id", "label", "text", "prediction")

    state = {"rows": 0}
    q = (preds.writeStream.foreachBatch(make_writer(uri, a.db, a.collection, state))
         .option("checkpointLocation", a.checkpoint).start())
    q.awaitTermination()


if __name__ == "__main__":
    main()
