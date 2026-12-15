#!/usr/bin/env bash
# Recreate data/sample/train_100k.csv, the development sample used by the MapReduce run and the
# 100k preprocessing report: a "label,title,text" header line followed by the first 100,000 lines of
# train.csv (its own header plus 99,999 reviews). The second header line is the "invalid label" row
# that preprocess.py drops. The original file was saved with CRLF line endings; content is identical.
# Usage: bash data/make_sample.sh [train.csv]
set -euo pipefail
SRC="${1:-data/raw/amazon_review_sa_binary_csv/train.csv}"
mkdir -p data/sample
{ echo "label,title,text"; head -n 100000 "$SRC"; } > data/sample/train_100k.csv
wc -l data/sample/train_100k.csv
