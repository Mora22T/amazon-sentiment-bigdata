#!/usr/bin/env bash
# Download the Kaggle dataset (never committed; see .gitignore).
# Needs: pip install kaggle, and a token in ~/.kaggle/kaggle.json (Kaggle > Settings > Create New Token).
# Usage: bash data/download.sh [dest_dir]     default: data/raw
set -euo pipefail
DEST="${1:-data/raw}"
mkdir -p "$DEST"
kaggle datasets download -d yacharki/amazon-reviews-for-sa-binary-negative-positive-csv -p "$DEST" --unzip
ls -lh "$DEST"
# Files: train.csv (3.6M rows), test.csv (400k rows); header class_index,review_title,review_text;
# class 1 = negative, 2 = positive; newlines inside reviews are escaped as the two characters \n.
# License: confirm on the Kaggle dataset page before reuse (not verified here).
