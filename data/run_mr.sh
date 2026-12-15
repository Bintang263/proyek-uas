#!/usr/bin/env bash
set -e

STREAMING_JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming*.jar | head -n 1)

hdfs dfs -rm -r -f /user/hadoop/output_mapreduce_bahasa

hadoop jar "$STREAMING_JAR" \
  -files /data/mapper.py,/data/reducer.py \
  -input /user/hadoop/raw/books.csv \
  -output /user/hadoop/output_mapreduce_bahasa \
  -mapper "python mapper.py" \
  -reducer "python reducer.py"