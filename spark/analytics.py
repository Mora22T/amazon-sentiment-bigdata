"""Spark SQL + window-function analytics on the cleaned reviews (Parquet from preprocess.py).

1. Review length (tokens) per class: count, mean, stddev, min, max, approximate median.
2. Top N terms per class via row_number() OVER (PARTITION BY label ORDER BY cnt DESC).

Run: spark-submit --master local[4] spark/analytics.py --input hdfs:///data/clean/reviews --out results/analytics.json
"""
import argparse
import json

from pyspark.sql import SparkSession


def run(spark, top_n):
    spark.sql("SELECT label, size(words) AS n_tokens FROM reviews").createOrReplaceTempView("lengths")
    length_by_class = spark.sql("""
        SELECT label, COUNT(*) AS reviews, ROUND(AVG(n_tokens), 2) AS mean_tokens,
               ROUND(STDDEV(n_tokens), 2) AS std_tokens, MIN(n_tokens) AS min_tokens,
               MAX(n_tokens) AS max_tokens, percentile_approx(n_tokens, 0.5) AS median_tokens
        FROM lengths GROUP BY label ORDER BY label""")

    spark.sql("SELECT label, explode(words) AS term FROM reviews").createOrReplaceTempView("terms")
    spark.sql("SELECT label, term, COUNT(*) AS cnt FROM terms GROUP BY label, term").createOrReplaceTempView("term_counts")
    top_terms = spark.sql(f"""
        SELECT label, term, cnt, rank FROM (
          SELECT label, term, cnt, ROW_NUMBER() OVER (PARTITION BY label ORDER BY cnt DESC) AS rank
          FROM term_counts) t
        WHERE rank <= {top_n} ORDER BY label, rank""")

    return length_by_class, top_terms


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="hdfs:///data/clean/reviews")
    p.add_argument("--out", default="results/analytics.json", help="local path")
    p.add_argument("--top", type=int, default=15)
    p.add_argument("--hdfs", default="hdfs://namenode:9000")
    a = p.parse_args()

    spark = SparkSession.builder.appName("analytics").config("spark.hadoop.fs.defaultFS", a.hdfs).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.read.parquet(a.input).select("label", "words").cache().createOrReplaceTempView("reviews")

    length_by_class, top_terms = run(spark, a.top)
    result = {
        "length_by_class": [r.asDict() for r in length_by_class.collect()],
        "top_terms": [r.asDict() for r in top_terms.collect()],
    }
    for k in result:
        print(k, *result[k], sep="\n  ", flush=True)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)


if __name__ == "__main__":
    main()
