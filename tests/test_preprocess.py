"""preprocess.py on a SYNTHETIC 100-row CSV with known defects (not real Amazon data).

Run inside the Spark image: python3 -m pytest tests/test_preprocess.py
"""
import csv
import pathlib
import random
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "spark"))
pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

import preprocess  # noqa: E402

WORDS = "great poor product quality works broke love hate price battery screen sound fast slow cheap".split()
HTML_ROW = ["2", "Nice", "Great <br />product!! It works.\\nReally &amp; truly"]  # literal backslash-n like the dataset


def make_rows():
    rnd = random.Random(0)
    normal = [[str(1 + i % 2), f"title {i}", " ".join(rnd.choices(WORDS, k=rnd.randint(6, 12))) + f" item{i}"]
              for i in range(74)]
    rows = normal + [HTML_ROW]
    rows += [normal[0]] * 8                       # 8 exact duplicates
    rows += [["1", "empty", ""]] * 5              # 5 empty texts
    rows += [["3", "bad label", "this label is invalid"]] * 3
    rows += [["2", f"long {i}", "word " * 1000] for i in range(2)]  # 2 length outliers (distinct titles)
    assert len(rows) == 74 + 1 + 8 + 5 + 3 + 2 == 93
    rows += [["2", f"extra {i}", "decent product works " + str(i)] for i in range(7)]  # 100 total
    return rows


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("t").config("spark.ui.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    yield s
    s.stop()


@pytest.fixture(scope="module")
def csv_path(tmp_path_factory):
    p = tmp_path_factory.mktemp("d") / "sample.csv"
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["class_index", "review_title", "review_text"])
        w.writerows(make_rows())
    return str(p)


def test_filter_rows_counts(spark, csv_path):
    steps = []
    df = preprocess.filter_rows(preprocess.read_csv(spark, csv_path), steps)
    rows = {s["step"]: s["rows"] for s in steps if "rows" in s}
    assert rows["raw rows"] == 100
    assert rows["after dropping null/empty label or text"] == 95
    assert rows["after dropping invalid labels"] == 92
    assert rows["after dropping duplicates (title+text)"] == 84
    assert rows["after dropping length outliers (IQR)"] == 82
    assert {r["label"] for r in df.select("label").distinct().collect()} == {0.0, 1.0}


def test_inspect_columns(spark, csv_path):
    got = preprocess.inspect_columns(preprocess.read_csv(spark, csv_path).toDF("label", "title", "text"))
    assert [(c["name"], c["type"]) for c in got["schema"]] == [(c, "string") for c in ("label", "title", "text")]
    stats = got["column_stats"]
    assert stats["label"]["non_null"] == 100 and stats["label"]["nulls"] == 0
    assert stats["text"]["nulls"] == 5  # Spark reads the 5 empty texts as null
    assert stats["text"]["max_chars"] == 5000  # "word " * 1000


def test_pipeline_cleans_and_vectorizes(spark, csv_path):
    df = preprocess.filter_rows(preprocess.read_csv(spark, csv_path), [])
    n = 64
    model = preprocess.build_pipeline(n).fit(df)
    out = model.transform(df)
    clean = out.filter(out.title == "Nice").select("clean").first()["clean"]
    assert clean == "great product it works really truly"
    assert out.select("features").first()["features"].size == n


def test_saved_pipeline_accepts_text_only(spark, csv_path, tmp_path):
    """Streaming contract: the fitted pipeline must run on a frame that only has a `text` column."""
    df = preprocess.filter_rows(preprocess.read_csv(spark, csv_path), [])
    model = preprocess.build_pipeline(64).fit(df)
    model.write().overwrite().save(str(tmp_path / "m"))
    from pyspark.ml import PipelineModel
    loaded = PipelineModel.load(str(tmp_path / "m"))
    got = loaded.transform(spark.createDataFrame([("Awesome!! <b>Buy</b> it",)], ["text"]))
    assert got.first()["clean"] == "awesome buy it"
