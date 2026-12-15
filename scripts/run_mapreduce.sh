#!/usr/bin/env bash
# Run the MapReduce baseline (mapreduce/mapper.py + reducer.py) as a Hadoop Streaming job on YARN,
# then save the output and job counters to results/mapreduce/.
#
# The YARN NodeManager image (bde2020, Debian 9) has no Python, so a standalone CPython build is shipped
# to the tasks through the distributed cache (-archives); nothing is installed in the containers.
#
# Usage: bash scripts/run_mapreduce.sh [input_csv]      default: data/sample/train_100k.csv
#        NAMENODE=<container> overrides the container that runs the hadoop client (default: namenode).
set -euo pipefail
export MSYS_NO_PATHCONV=1
IN="${1:-data/sample/train_100k.csv}"
NN="${NAMENODE:-namenode}"
PY_URL="https://github.com/astral-sh/python-build-standalone/releases/download/20241016/cpython-3.12.7+20241016-x86_64-unknown-linux-gnu-install_only.tar.gz"
OUT=results/mapreduce
mkdir -p "$OUT"

[ -f /tmp/py-standalone.tar.gz ] || curl -sSL -o /tmp/py-standalone.tar.gz "$PY_URL"
docker exec "$NN" mkdir -p /tmp/mr
docker cp /tmp/py-standalone.tar.gz "$NN":/tmp/mr/py.tar.gz
docker cp mapreduce/mapper.py "$NN":/tmp/mr/
docker cp mapreduce/reducer.py "$NN":/tmp/mr/
docker cp "$IN" "$NN":/tmp/mr/input.csv

docker exec "$NN" sh -c 'hdfs dfs -mkdir -p /project/mr/input /project/tools \
  && hdfs dfs -put -f /tmp/mr/input.csv /project/mr/input/ \
  && hdfs dfs -put -f /tmp/mr/py.tar.gz /project/tools/ \
  && hdfs dfs -rm -r -f /project/mr/output'

docker exec -w /tmp/mr "$NN" sh -c 'hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar \
  -D mapreduce.job.name=sentiment-wordcount-per-class \
  -files mapper.py,reducer.py -archives hdfs:///project/tools/py.tar.gz#py \
  -mapper "py/python/bin/python3 mapper.py" -reducer "py/python/bin/python3 reducer.py" \
  -input /project/mr/input -output /project/mr/output' 2>&1 | tee "$OUT/job.log"

docker exec "$NN" hdfs dfs -ls /project/mr/input /project/mr/output | tee "$OUT/hdfs_ls.txt"
docker exec "$NN" sh -c 'hdfs dfs -cat /project/mr/output/part-*' > "$OUT/wordcount.tsv"
echo "saved $(wc -l < "$OUT/wordcount.tsv") (class word, count) pairs to $OUT/wordcount.tsv"
