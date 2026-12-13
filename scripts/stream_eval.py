"""Evaluate the streaming run: accuracy of the predictions stored in Mongo and throughput from the stream log.

Mongo holds the raw Kaggle label ("1" negative, "2" positive) and the model prediction (0.0 / 1.0), so the
label is shifted by one before comparing. Throughput is taken from the "[batch N] rows=.. throughput=.." lines
printed by spark/stream_predict.py (rows divided by count + write time of each micro-batch).

Run inside the Spark image on the compose network (it has pymongo); credentials come from the environment:
  python scripts/stream_eval.py --log stream.log --out results/stream_report.json
"""
import argparse
import json
import os
import re
import statistics

BATCH = re.compile(r"\[batch (\d+)\] rows=(\d+) write_time=([\d.]+)s throughput=([\d.]+) rows/s")


def parse_batches(text):
    """[{batch, rows, seconds, rows_per_s}] for every micro-batch line, empty batches skipped."""
    out = []
    for m in BATCH.finditer(text):
        rows = int(m.group(2))
        if rows:
            out.append({"batch": int(m.group(1)), "rows": rows, "seconds": float(m.group(3)),
                        "rows_per_s": float(m.group(4))})
    return out


def throughput_summary(batches):
    if not batches:
        return {"batches": 0}
    rates = [b["rows_per_s"] for b in batches]
    rows, secs = sum(b["rows"] for b in batches), sum(b["seconds"] for b in batches)
    return {"batches": len(batches), "rows": rows, "overall_rows_per_s": round(rows / secs, 1) if secs else 0.0,
            "median_batch_rows_per_s": round(statistics.median(rates), 1),
            "min_batch_rows_per_s": round(min(rates), 1), "max_batch_rows_per_s": round(max(rates), 1)}


def accuracy_from_counts(counts):
    """counts: {(label_str, prediction_float): n}. Returns confusion metrics for the positive class."""
    tp = counts.get(("2", 1.0), 0)
    fp = counts.get(("1", 1.0), 0)
    fn = counts.get(("2", 0.0), 0)
    tn = counts.get(("1", 0.0), 0)
    total = tp + fp + fn + tn
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    return {"rows": total, "accuracy": round((tp + tn) / total, 6) if total else 0.0,
            "precision": round(prec, 6), "recall": round(rec, 6),
            "f1": round(2 * prec * rec / (prec + rec), 6) if prec + rec else 0.0,
            "tp": tp, "fp": fp, "fn": fn, "tn": tn}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--log", required=True, help="stream_predict.py stdout saved to a file")
    p.add_argument("--out", default="results/stream_report.json")
    p.add_argument("--mongo-host", default="mongo:27017")
    p.add_argument("--db", default="sentiment")
    p.add_argument("--collection", default="predictions")
    p.add_argument("--model", default="", help="model path, recorded in the report")
    p.add_argument("--rate", type=float, default=0.0, help="producer rate used, recorded in the report")
    a = p.parse_args()

    from pymongo import MongoClient  # imported here so the pure helpers are testable without pymongo
    user, pwd = os.environ["MONGO_APP_USER"], os.environ["MONGO_APP_PASSWORD"]
    coll = MongoClient(f"mongodb://{user}:{pwd}@{a.mongo_host}/{a.db}?authSource={a.db}")[a.db][a.collection]
    counts = {(r["_id"]["label"], r["_id"]["prediction"]): r["n"] for r in coll.aggregate(
        [{"$group": {"_id": {"label": "$label", "prediction": "$prediction"}, "n": {"$sum": 1}}}])}
    stored = coll.count_documents({})
    distinct = len(coll.distinct("id"))

    with open(a.log, encoding="utf-8", errors="replace") as f:
        batches = parse_batches(f.read())
    acc = accuracy_from_counts(counts)
    report = {"model": a.model, "producer_rate_rows_per_s": a.rate, "stored_rows": stored,
              "distinct_ids": distinct, "accuracy": acc,
              # rows whose label is not "1"/"2" (e.g. a CSV header replayed as a review) are excluded from accuracy
              "ignored_rows": stored - acc["rows"],
              "throughput": throughput_summary(batches), "batches": batches}
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print(json.dumps({k: report[k] for k in ("stored_rows", "distinct_ids", "ignored_rows", "accuracy", "throughput")}, indent=2))


if __name__ == "__main__":
    main()
