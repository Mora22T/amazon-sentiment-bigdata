import pathlib
import subprocess
import sys

MR = pathlib.Path(__file__).resolve().parents[1] / "mapreduce"

CSV = (
    "class_index,review_title,review_text\n"
    '2,Great,"Love it, love it!"\n'
    "1,Bad,Hated it\n"
    "bogus\n"
)


def run(script, text):
    return subprocess.run([sys.executable, str(MR / script)], input=text,
                          capture_output=True, text=True, check=True).stdout


def test_wordcount_per_class():
    mapped = run("mapper.py", CSV)
    assert "pos love\t1" in mapped and "neg hated\t1" in mapped
    assert "class_index" not in mapped  # header skipped
    counts = dict(l.split("\t") for l in run("reducer.py", "".join(sorted(mapped.splitlines(True)))).splitlines())
    assert counts["pos love"] == "2"
    assert counts["pos it"] == "2"
    assert counts["neg it"] == "1"
