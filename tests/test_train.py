"""Tests for spark/train.py: metric maths, ROC, model selection and the saved text-only pipeline."""
import pathlib
import random
import sys

import numpy as np
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "spark"))

pytest.importorskip("pyspark")
import train  # noqa: E402


def test_metrics_from_confusion():
    m = train.metrics_from_confusion(tp=40, fp=10, fn=20, tn=30)
    assert m["rows"] == 100
    assert m["accuracy"] == pytest.approx(0.7)
    assert m["precision"] == pytest.approx(0.8)
    assert m["recall"] == pytest.approx(2 / 3)
    assert m["f1"] == pytest.approx(2 * 0.8 * (2 / 3) / (0.8 + 2 / 3))


def test_metrics_no_predicted_positives_does_not_divide_by_zero():
    m = train.metrics_from_confusion(tp=0, fp=0, fn=5, tn=5)
    assert m["precision"] == 0.0 and m["f1"] == 0.0


def test_roc_points_perfect_and_random():
    y = np.array([1.0] * 50 + [0.0] * 50)
    fpr, tpr = train.roc_points(y, np.array([1.0] * 50 + [0.0] * 50))
    assert fpr[0] == 0.0 and tpr[0] == 0.0 and tpr[-1] == 1.0
    assert max(t for f, t in zip(fpr, tpr) if f == 0.0) == 1.0      # perfect: TPR 1 at FPR 0
    assert all(b >= a for a, b in zip(fpr, fpr[1:]))                  # monotone
    scores = np.random.default_rng(0).random(2000)
    labels = (np.random.default_rng(1).random(2000) > 0.5).astype(float)
    f2, t2 = train.roc_points(labels, scores)
    auc = np.trapz(t2, f2)
    assert 0.4 < auc < 0.6                                            # random scores: AUC near 0.5


from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

import preprocess  # noqa: E402

POS = "great love excellent perfect amazing works wonderful".split()
NEG = "terrible hate broken awful waste poor disappointing".split()


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("t").config("spark.ui.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    yield s
    s.stop()


def make_df(spark, n, seed):
    rnd = random.Random(seed)
    rows = []
    for i in range(n):
        label = float(i % 2)
        words = rnd.choices(POS if label else NEG, k=6) + rnd.choices(["the", "item", "box", "it"], k=4)
        rnd.shuffle(words)
        rows.append((label, " ".join(words)))
    return spark.createDataFrame(rows, ["label", "text"])


def test_select_fit_save_and_text_only_prediction(spark, tmp_path):
    df = make_df(spark, 400, 0)
    preproc = preprocess.build_pipeline(1 << 10).fit(df)
    feats = preproc.transform(df).select("label", "features")
    tr, va = feats.randomSplit([0.8, 0.2], 1)

    results, best = train.select_model(tr, va)
    assert {r["name"] for r in results} == {n for n, _ in train.candidates()}
    assert best in {r["name"] for r in results}
    assert max(r["accuracy"] for r in results) > 0.9                  # separable synthetic data

    clf = dict(train.candidates())[best].fit(tr)
    final = PipelineModel(stages=preproc.stages + [clf])
    path = str(tmp_path / "model")
    final.write().overwrite().save(path)

    # the stream's contract: load, feed only a text column, read prediction
    loaded = PipelineModel.load(path)
    new = spark.createDataFrame([("great love it works perfect",), ("terrible awful broken waste",)], ["text"])
    preds = [r["prediction"] for r in loaded.transform(new).select("prediction").collect()]
    assert preds == [1.0, 0.0]


def test_load_test_maps_labels_and_drops_invalid(spark, tmp_path):
    p = tmp_path / "t.csv"
    p.write_text('class_index,review_title,review_text\n1,a,"bad, really"\n2,b,good\n3,c,wrong label\n2,d,\n',
                 encoding="utf-8")
    df = train.load_test(spark, str(p))
    got = sorted((r["label"], r["text"]) for r in df.collect())
    assert got == [(0.0, "bad, really"), (1.0, "good")]
