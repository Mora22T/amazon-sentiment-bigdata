#!/usr/bin/env python3
"""Hadoop Streaming mapper: emit "<label> <word>\t1" for every word of every review.

Input lines: class_index,review_title,review_text (CSV, class 1 = negative, 2 = positive).
Newlines inside reviews are already escaped as \\n in this dataset, so one line = one review.
Local test: python mapreduce/mapper.py < data/sample/train_100k.csv | sort | python mapreduce/reducer.py
"""
import csv
import re
import sys

WORD = re.compile(r"[a-z]+")
NAMES = {"1": "neg", "2": "pos"}


def main():
    for row in csv.reader(sys.stdin):
        if len(row) < 3 or row[0] not in NAMES:  # skips the header line and malformed rows
            continue
        for w in WORD.findall(row[2].lower()):
            print(f"{NAMES[row[0]]} {w}\t1")


if __name__ == "__main__":
    main()
