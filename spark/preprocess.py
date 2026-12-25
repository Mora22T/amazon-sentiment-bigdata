"""Preprocess the Amazon reviews CSV into a Parquet dataset ready for training.

First prints the schema, data types and basic column statistics of the raw data (also saved in the report).
Steps (row count logged after each): drop nulls/empties -> drop invalid labels -> drop duplicates
-> drop length outliers (IQR) -> clean text (lowercase, HTML, punctuation, escaped \\n) -> drop empty.
Then an MLlib pipeline: Tokenizer -> StopWordsRemover -> HashingTF -> IDF. The fitted pipeline is saved
so training and streaming apply exactly the same transformation (it reads column "text").

Output contract (Parquet, default hdfs:///data/clean/reviews):
  label    double  0.0 = negative, 1.0 = positive
  clean    string  cleaned review text
  words    array<string>  tokens without stop words
  features vector  TF-IDF

Run (inside a Spark container, local mode):
  spark-submit --master local[4] spark/preprocess.py \
      --input file:///opt/app/data/sample/train_100k.csv --report results/preprocess_report.json
"""
import argparse
import json
import time

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.feature import HashingTF, IDF, SQLTransformer, StopWordsRemover, Tokenizer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Cleaning lives in the pipeline (not in the job) so the stream applies the same rules.
# 4 backslashes here -> regex \\n -> a literal backslash followed by n (how the dataset escapes newlines).
CLEAN_SQL = (
    "SELECT *, trim(regexp_replace(regexp_replace(regexp_replace(regexp_replace(regexp_replace(lower(text), "
    "'\\\\\\\\n', ' '), '<[^>]*>', ' '), '&[a-z]+;', ' '), '[^a-z ]', ' '), ' +', ' ')) "
    "AS clean FROM __THIS__"
)


def read_csv(spark, path):
    return (spark.read.option("header", True).option("escape", '"').option("quote", '"').csv(path))


def build_pipeline(num_features=1 << 14):
    return Pipeline(stages=[
        SQLTransformer(statement=CLEAN_SQL),
        Tokenizer(inputCol="clean", outputCol="tokens"),
        StopWordsRemover(inputCol="tokens", outputCol="words"),
        HashingTF(inputCol="words", outputCol="tf", numFeatures=num_features),
        IDF(inputCol="tf", outputCol="features", minDocFreq=2),
    ])


def inspect_columns(df):
    """Print and return the schema, data types and basic statistics of the string columns, before any filtering."""
    df.printSchema()
    exprs = []
    for c in df.columns:
        n = F.length(c)
        exprs += [F.count(c).alias(f"{c}|non_null"), F.sum(F.col(c).isNull().cast("int")).alias(f"{c}|nulls"),
                  F.approx_count_distinct(c).alias(f"{c}|approx_distinct"), F.min(n).alias(f"{c}|min_chars"),
                  F.round(F.avg(n), 2).alias(f"{c}|mean_chars"), F.round(F.stddev(n), 2).alias(f"{c}|stddev_chars"),
                  F.max(n).alias(f"{c}|max_chars")]
    row = df.agg(*exprs).first().asDict()
    stats = {c: {k.split("|")[1]: v for k, v in row.items() if k.startswith(c + "|")} for c in df.columns}
    for c, s in stats.items():
        print(f"[preprocess] column {c}: {s}", flush=True)
    return {"schema": [{"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable}
                       for f in df.schema.fields], "column_stats": stats}


def _step(steps, name, df, prev=None):
    """Cache the stage, log its row count, release the previous stage."""
    # shortcut: DISK_ONLY because 3.6M reviews overflow a laptop heap; use MEMORY_AND_DISK on a bigger cluster
    df = df.persist(StorageLevel.DISK_ONLY)
    n = df.count()
    steps.append({"step": name, "rows": n})
    print(f"[preprocess] {name}: {n} rows", flush=True)
    if prev is not None:
        prev.unpersist()
    return df


def filter_rows(raw, steps):
    """raw has 3 string columns (label, title, text). Returns df(label double 0/1, title, text, len)."""
    df = raw.toDF("label", "title", "text")
    steps.append({"step": "raw rows", "rows": df.count()})  # not persisted: re-reading the CSV is cheaper than 1.5 GB of cache
    print(f"[preprocess] raw rows: {steps[-1]['rows']} rows", flush=True)

    nxt = df.filter(F.col("label").isNotNull() & F.col("text").isNotNull() & (F.trim("text") != ""))
    df = _step(steps, "after dropping null/empty label or text", nxt)

    # also removes a stray header line repeated inside the data
    nxt = df.filter(F.col("label").isin("1", "2")).withColumn("label", F.col("label").cast("int") - 1.0)
    df = _step(steps, "after dropping invalid labels", nxt, df)

    nxt = df.dropDuplicates(["title", "text"])
    df = _step(steps, "after dropping duplicates (title+text)", nxt, df)

    nxt = df.withColumn("len", F.length("text"))
    q1, q3 = nxt.approxQuantile("len", [0.25, 0.75], 0.01)
    lo, hi = max(q1 - 1.5 * (q3 - q1), 1), q3 + 1.5 * (q3 - q1)
    steps.append({"step": "IQR bounds on review length (chars)", "q1": q1, "q3": q3, "low": lo, "high": hi})
    nxt = nxt.filter((F.col("len") >= lo) & (F.col("len") <= hi))
    df = _step(steps, "after dropping length outliers (IQR)", nxt, df)
    return df


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="hdfs:///data/raw/train.csv")
    p.add_argument("--output", default="hdfs:///data/clean/reviews")
    p.add_argument("--pipeline-out", default="hdfs:///models/preproc")
    p.add_argument("--report", default="results/preprocess_report.json", help="local path")
    p.add_argument("--hdfs", default="hdfs://namenode:9000", help="default filesystem, so hdfs:/// URIs resolve")
    p.add_argument("--replication", default="1", help="HDFS replication (1 = single-datanode dev cluster)")
    p.add_argument("--num-features", type=int, default=1 << 14)
    p.add_argument("--partitions", type=int, default=8, help="output Parquet files")
    a = p.parse_args()

    t0 = time.time()
    spark = (SparkSession.builder.appName("preprocess")
             .config("spark.hadoop.fs.defaultFS", a.hdfs)
             .config("spark.hadoop.dfs.replication", a.replication).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = read_csv(spark, a.input).toDF("label", "title", "text")
    inspection = inspect_columns(raw)
    steps = []
    df = filter_rows(raw, steps)

    model = build_pipeline(a.num_features).fit(df)
    out = model.transform(df)
    # drop reviews that are empty after cleaning/stop-word removal
    out = out.filter(F.size("words") > 0).select("label", "clean", "words", "features")
    out = out.repartition(a.partitions)  # even file sizes for the training job
    out = _step(steps, "after cleaning (reviews left with >= 1 token)", out)
    out.printSchema()

    out.write.mode("overwrite").parquet(a.output)
    model.write().overwrite().save(a.pipeline_out)

    examples = [{"before": r["text"][:200], "after": r["clean"][:200]}
                for r in model.stages[0].transform(df).select("text", "clean").limit(3).collect()]
    class_counts = {str(r["label"]): r["count"] for r in out.groupBy("label").count().collect()}
    report = {"input": a.input, "output": a.output, "pipeline": a.pipeline_out,
              "num_features": a.num_features, "raw_inspection": inspection,
              "output_schema": dict(out.dtypes), "steps": steps, "class_counts": class_counts,
              "examples": examples, "seconds": round(time.time() - t0, 1)}
    with open(a.report, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(f"[preprocess] done in {report['seconds']}s, report -> {a.report}", flush=True)


if __name__ == "__main__":
    main()
