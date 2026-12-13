#!/usr/bin/env bash
# Copy CSVs into HDFS (streamed through stdin, so the namenode container needs no volume) and lock down permissions.
# Usage: bash scripts/hdfs_load.sh data/raw/amazon_review_sa_binary_csv   (dir with train.csv, test.csv)
#        NAMENODE=<container> overrides the container name.
set -euo pipefail
export MSYS_NO_PATHCONV=1
SRC="${1:?directory containing train.csv and test.csv}"
NN="${NAMENODE:-bigdataproject-namenode-1}"

docker exec "$NN" hdfs dfs -mkdir -p /data/raw /data/clean /models
for f in train.csv test.csv; do
  [ -f "$SRC/$f" ] || { echo "missing $SRC/$f"; exit 1; }
  docker exec -i "$NN" hdfs dfs -put -f - "/data/raw/$f" < "$SRC/$f"
done
# Security: owner rwx, group r-x, others nothing. Raw reviews are not public.
docker exec "$NN" hdfs dfs -chmod -R 750 /data /models
docker exec "$NN" hdfs dfs -ls -R /data/raw
