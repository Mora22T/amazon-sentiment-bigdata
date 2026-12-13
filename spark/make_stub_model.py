"""STUB MODEL - NOT THE REAL MODEL. Lets the stream run before Member C's model exists.

Trains Tokenizer -> HashingTF -> IDF -> LogisticRegression on up to 1000 rows.
If --csv is missing it falls back to 1000 SYNTHETIC rows (made-up phrases, no real data).
Replace with the real model by passing --model to stream_predict.py.

Run: spark-submit spark/make_stub_model.py --out file:///opt/app/models/stub_model
"""
import argparse
import os
import random

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import HashingTF, IDF, Tokenizer
from pyspark.sql import SparkSession

POS = ["great product", "love it", "works perfectly", "excellent quality", "very happy"]
NEG = ["terrible product", "waste of money", "broke quickly", "very disappointed", "poor quality"]


def synthetic(n):
    random.seed(0)
    return [(1.0, random.choice(POS)) if i % 2 else (0.0, random.choice(NEG)) for i in range(n)]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--csv", default="/opt/app/data/train.csv", help="Kaggle CSV: label,title,text")
    p.add_argument("--out", default="file:///opt/app/models/stub_model")
    p.add_argument("--rows", type=int, default=1000)
    a = p.parse_args()

    spark = SparkSession.builder.appName("make_stub_model").getOrCreate()
    if os.path.exists(a.csv):
        df = (spark.read.csv(a.csv).limit(a.rows)
              .selectExpr("cast(_c0 as double) - 1 as label", "_c2 as text").dropna())
        src = "real rows from " + a.csv
    else:
        df = spark.createDataFrame(synthetic(a.rows), ["label", "text"])
        src = "SYNTHETIC rows (no CSV found)"
    print(f"stub model trained on {df.count()} {src}")

    model = Pipeline(stages=[
        Tokenizer(inputCol="text", outputCol="words"),
        HashingTF(inputCol="words", outputCol="tf", numFeatures=1 << 14),
        IDF(inputCol="tf", outputCol="features"),
        LogisticRegression(maxIter=20),
    ]).fit(df)
    model.write().overwrite().save(a.out)
    print("saved STUB model to", a.out)


if __name__ == "__main__":
    main()
