"""Train and evaluate the sentiment classifier (Member C).

1. Model selection on a sample of the cleaned training data (80/20 train/validation split):
   logistic regression (small regularisation grid), linear SVM and multinomial Naive Bayes.
   The winner is chosen on VALIDATION F1 only.
2. Refit the winner on the full cleaned training set.
3. Save a full PipelineModel = preprocessing stages + classifier, so it reads raw column "text" and
   outputs "prediction" (0.0 negative, 1.0 positive): the contract stream_predict.py expects.
4. Evaluate once on the held-out test.csv (never used for selection) and write a JSON report.

Run (Spark image, local mode):
  spark-submit --master local[4] --driver-memory 4g spark/train.py --report results/train_report.json
"""
import argparse
import json
import time

import numpy as np
from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LinearSVC, LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def positive_score(col):
    """Second entry of rawPrediction, for the ROC curve (a UDF: vector_to_array needs pandas, built lazily
    because a UDF cannot be created before a Spark session exists)."""
    return F.udf(lambda v: float(v[1]), "double")(col)


def metrics_from_confusion(tp, fp, fn, tn):
    """Binary metrics for the positive class (label 1.0)."""
    total = tp + fp + fn + tn
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"accuracy": (tp + tn) / total if total else 0.0, "precision": precision,
            "recall": recall, "f1": f1, "tp": tp, "fp": fp, "fn": fn, "tn": tn, "rows": total}


def candidates():
    """(name, estimator). Small grid on purpose: selection must fit a laptop.
    A first run with maxIter=20 had not converged (reg 1e-5 and 1e-4 scored identically), so the grid
    uses 100 iterations; the baseline run is kept in results/train_report_baseline_iter20.json."""
    c = []
    for reg in (1e-6, 1e-5, 1e-4):
        c.append((f"logreg_reg{reg:g}", LogisticRegression(maxIter=100, regParam=reg)))
    for reg in (1e-6, 1e-5, 1e-4):
        c.append((f"linearsvc_reg{reg:g}", LinearSVC(maxIter=100, regParam=reg)))
    c.append(("naive_bayes", NaiveBayes(smoothing=1.0, modelType="multinomial")))
    return c


def evaluate(model, df):
    """Confusion-matrix metrics plus area under ROC on a frame with columns label, features."""
    pred = model.transform(df)
    counts = {(r["label"], r["prediction"]): r["count"]
              for r in pred.groupBy("label", "prediction").count().collect()}
    m = metrics_from_confusion(counts.get((1.0, 1.0), 0), counts.get((0.0, 1.0), 0),
                               counts.get((1.0, 0.0), 0), counts.get((0.0, 0.0), 0))
    m["auc"] = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred)
    return {k: (round(v, 6) if isinstance(v, float) else v) for k, v in m.items()}


def roc_points(labels, scores, n_points=200):
    """ROC curve from scores (numpy); returns downsampled fpr/tpr lists."""
    order = np.argsort(-scores, kind="stable")
    y = labels[order]
    tps, fps = np.cumsum(y), np.cumsum(1 - y)
    tpr, fpr = tps / max(tps[-1], 1), fps / max(fps[-1], 1)
    idx = np.unique(np.linspace(0, len(y) - 1, n_points).astype(int))
    return [0.0] + [round(float(v), 5) for v in fpr[idx]], [0.0] + [round(float(v), 5) for v in tpr[idx]]


def select_model(train, val):
    """Fit every candidate on train, score on val. Returns (results list, best name)."""
    results = []
    for name, est in candidates():
        t0 = time.time()
        model = est.fit(train)
        secs = time.time() - t0
        m = evaluate(model, val)
        m.update({"name": name, "fit_seconds": round(secs, 1)})
        results.append(m)
        print(f"[train] {name}: val f1={m['f1']:.4f} acc={m['accuracy']:.4f} auc={m['auc']:.4f} fit={secs:.0f}s", flush=True)
    best = max(results, key=lambda r: (r["f1"], r["accuracy"]))["name"]
    return results, best


def load_test(spark, path):
    """Raw test CSV -> label 0/1, text. Only invalid/empty rows are dropped: no dedup or outlier removal."""
    df = (spark.read.option("header", True).option("escape", '"').option("quote", '"').csv(path)
          .toDF("label", "title", "text"))
    return (df.filter(F.col("label").isin("1", "2") & F.col("text").isNotNull() & (F.trim("text") != ""))
            .withColumn("label", F.col("label").cast("int") - 1.0))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--input", default="hdfs:///data/clean/reviews")
    p.add_argument("--preproc", default="hdfs:///models/preproc")
    p.add_argument("--test", default="hdfs:///data/raw/test.csv")
    p.add_argument("--model-out", default="hdfs:///models/sentiment")
    p.add_argument("--report", default="results/train_report.json", help="local path")
    p.add_argument("--sample-frac", type=float, default=0.1, help="share of training data used for model selection")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--hdfs", default="hdfs://namenode:9000")
    p.add_argument("--replication", default="1")
    a = p.parse_args()

    t0 = time.time()
    spark = (SparkSession.builder.appName("train")
             .config("spark.hadoop.fs.defaultFS", a.hdfs)
             .config("spark.hadoop.dfs.replication", a.replication).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    data = spark.read.parquet(a.input).select("label", "features")

    # 1. model selection on a sample (validation only)
    sample = data.sample(False, a.sample_frac, a.seed).persist(StorageLevel.DISK_ONLY)
    train_s, val_s = sample.randomSplit([0.8, 0.2], a.seed)
    n_sample = sample.count()
    print(f"[train] model selection on {n_sample} sampled rows", flush=True)
    results, best = select_model(train_s, val_s)
    sample.unpersist()
    est = dict(candidates())[best]
    print(f"[train] best on validation: {best}", flush=True)

    # 2. refit the winner on the full cleaned training set
    full = data.persist(StorageLevel.DISK_ONLY)
    n_train = full.count()
    t1 = time.time()
    clf = est.fit(full)
    final_fit = time.time() - t1
    print(f"[train] refit {best} on {n_train} rows in {final_fit:.0f}s", flush=True)
    train_metrics = evaluate(clf, full.sample(False, 0.05, a.seed))  # 5% sample: train-set sanity check
    full.unpersist()

    # 3. full pipeline: raw text in, prediction out
    preproc = PipelineModel.load(a.preproc)
    final = PipelineModel(stages=preproc.stages + [clf])
    final.write().overwrite().save(a.model_out)

    # 4. held-out test evaluation through the saved-format pipeline
    test = load_test(spark, a.test)
    scored = final.transform(test).persist(StorageLevel.DISK_ONLY)
    counts = {(r["label"], r["prediction"]): r["count"]
              for r in scored.groupBy("label", "prediction").count().collect()}
    test_m = metrics_from_confusion(counts.get((1.0, 1.0), 0), counts.get((0.0, 1.0), 0),
                                    counts.get((1.0, 0.0), 0), counts.get((0.0, 0.0), 0))
    test_m["auc"] = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(scored)
    test_m = {k: (round(v, 6) if isinstance(v, float) else v) for k, v in test_m.items()}
    rows = (scored.select("label", positive_score("rawPrediction").alias("score"))
            .sample(False, min(1.0, 100000 / max(test_m["rows"], 1)), a.seed).collect())
    fpr, tpr = roc_points(np.array([r["label"] for r in rows]), np.array([r["score"] for r in rows]))
    scored.unpersist()
    print(f"[train] TEST acc={test_m['accuracy']:.4f} f1={test_m['f1']:.4f} auc={test_m['auc']:.4f} rows={test_m['rows']}", flush=True)

    report = {"input": a.input, "model": a.model_out, "seed": a.seed,
              "selection": {"sample_rows": n_sample, "split": "80/20 train/validation", "candidates": results,
                            "best": best},
              "final": {"estimator": best, "train_rows": n_train, "fit_seconds": round(final_fit, 1),
                        "train_sample_metrics": train_metrics},
              "test": test_m, "roc": {"fpr": fpr, "tpr": tpr},
              "seconds": round(time.time() - t0, 1)}
    with open(a.report, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(f"[train] done in {report['seconds']}s, report -> {a.report}", flush=True)


if __name__ == "__main__":
    main()
