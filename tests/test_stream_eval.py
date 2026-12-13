"""Tests for scripts/stream_eval.py helpers (no Mongo or Spark needed)."""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "scripts"))

import stream_eval  # noqa: E402

LOG = """noise line
[batch 0] rows=0 write_time=0.10s throughput=0.0 rows/s total=0
[batch 1] rows=1000 write_time=2.00s throughput=500.0 rows/s total=1000
[batch 2] rows=500 write_time=1.00s throughput=300.0 rows/s total=1500
"""


def test_parse_batches_skips_empty_batches():
    b = stream_eval.parse_batches(LOG)
    assert [x["batch"] for x in b] == [1, 2]
    assert b[0] == {"batch": 1, "rows": 1000, "seconds": 2.0, "rows_per_s": 500.0}


def test_throughput_summary():
    s = stream_eval.throughput_summary(stream_eval.parse_batches(LOG))
    assert s["rows"] == 1500 and s["batches"] == 2
    assert s["overall_rows_per_s"] == 500.0            # 1500 rows / 3 s
    assert s["median_batch_rows_per_s"] == 400.0
    assert stream_eval.throughput_summary([]) == {"batches": 0}


def test_accuracy_shifts_raw_labels():
    # raw label "2" = positive (prediction 1.0), "1" = negative (prediction 0.0)
    a = stream_eval.accuracy_from_counts({("2", 1.0): 40, ("1", 1.0): 10, ("2", 0.0): 20, ("1", 0.0): 30})
    assert a["rows"] == 100 and a["accuracy"] == pytest.approx(0.7)
    assert a["precision"] == pytest.approx(0.8) and a["recall"] == pytest.approx(2 / 3)
