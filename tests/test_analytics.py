"""analytics.py on a tiny hand-made frame (SYNTHETIC). Run inside the Spark image."""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "spark"))
pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

import analytics  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[2]").appName("t").config("spark.ui.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    yield s
    s.stop()


def test_length_and_top_terms(spark):
    rows = [(1.0, ["love", "love", "great"]), (1.0, ["love"]), (0.0, ["broke", "bad"]), (0.0, ["bad"])]
    spark.createDataFrame(rows, ["label", "words"]).createOrReplaceTempView("reviews")
    length, top = analytics.run(spark, top_n=1)
    by = {r["label"]: r for r in length.collect()}
    assert by[1.0]["reviews"] == 2 and by[1.0]["mean_tokens"] == 2.0 and by[1.0]["max_tokens"] == 3
    assert by[0.0]["mean_tokens"] == 1.5
    best = {r["label"]: (r["term"], r["cnt"]) for r in top.collect()}
    assert best == {1.0: ("love", 3), 0.0: ("bad", 2)}
