#!/usr/bin/env python3
"""Hadoop Streaming reducer: sum the counts per key. Input arrives sorted by key."""
import sys


def main():
    key, total = None, 0
    for line in sys.stdin:
        k, _, v = line.rstrip("\n").rpartition("\t")
        if k != key:
            if key is not None:
                print(f"{key}\t{total}")
            key, total = k, 0
        total += int(v)
    if key is not None:
        print(f"{key}\t{total}")


if __name__ == "__main__":
    main()
