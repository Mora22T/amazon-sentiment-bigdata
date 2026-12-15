import importlib.util
import pathlib

# Load by path: the repo folder "kafka/" would clash with the kafka-python package name.
_p = pathlib.Path(__file__).resolve().parents[1] / "kafka" / "producer.py"
_spec = importlib.util.spec_from_file_location("producer", _p)
producer = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(producer)


def test_rows_parses_headerless_csv_and_respects_limit(tmp_path):
    f = tmp_path / "t.csv"
    f.write_text('2,"Great","love it, works"\n1,Bad,broke\nshort\n2,x,y\n', encoding="utf-8")
    out = list(producer.rows(str(f), limit=3))
    assert [r["label"] for r in out] == ["2", "1", "2"]  # 'short' row skipped and not counted toward limit
    assert out[0] == {"id": 0, "label": "2", "title": "Great", "text": "love it, works"}


def test_rows_skips_header_line(tmp_path):
    f = tmp_path / "h.csv"
    f.write_text("class_index,review_title,review_text\n2,Great,fine\n1,Bad,broke\n", encoding="utf-8")
    out = list(producer.rows(str(f), limit=10))
    assert [r["label"] for r in out] == ["2", "1"]   # header is not sent as a review
    assert "class_index" not in [r["label"] for r in out]


def test_limit_counts_reviews_not_the_header(tmp_path):
    f = tmp_path / "l.csv"
    f.write_text("class_index,review_title,review_text\n2,a,b\n1,c,d\n2,e,f\n", encoding="utf-8")
    assert len(list(producer.rows(str(f), limit=2))) == 2   # header skipped, still 2 reviews sent
