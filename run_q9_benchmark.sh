#!/usr/bin/env bash
set -euo pipefail

HADOOP_HOME="${HADOOP_HOME:-/home/hadoop/hadoop-3.3.6}"
STREAM_JAR=$(find "$HADOOP_HOME/share/hadoop/tools/lib" -name "hadoop-streaming-*.jar" | head -n 1)
INPUT="/user/hadoop/a2/input/satellite_measurements.csv"
TASKS=(2 4 8 16)

echo "map_tasks,reduce_tasks,total_sec,job_id,output_path" > results/q9_results.csv

for M in "${TASKS[@]}"; do
  for R in "${TASKS[@]}"; do
    OUT="/user/hadoop/a2/q9/output_m${M}_r${R}"
    LOG="q9_m${M}_r${R}.log"

    hdfs dfs -rm -r -f "$OUT" >/dev/null 2>&1 || true

    START_MS=$(date +%s%3N)

    hadoop jar "$STREAM_JAR" \
      -D mapreduce.framework.name=yarn \
      -D mapreduce.job.name="a2_q9_m${M}_r${R}" \
      -D yarn.app.mapreduce.am.resource.mb=256 \
      -D yarn.app.mapreduce.am.command-opts="-Xmx192m" \
      -D mapreduce.map.memory.mb=384 \
      -D mapreduce.map.java.opts="-Xmx256m" \
      -D mapreduce.reduce.memory.mb=384 \
      -D mapreduce.reduce.java.opts="-Xmx256m" \
      -D mapreduce.job.reduce.slowstart.completedmaps=1.0 \
      -D mapreduce.job.maps="$M" \
      -D mapreduce.job.reduces="$R" \
      -input "$INPUT" \
      -output "$OUT" \
      -mapper "python3 mapper_q0.py" \
      -reducer "python3 reducer_q0.py" \
      -file mapper_q0.py \
      -file reducer_q0.py > "$LOG" 2>&1

    END_MS=$(date +%s%3N)
    ELAPSED=$(awk -v s="$START_MS" -v e="$END_MS" 'BEGIN{printf "%.3f", (e-s)/1000.0}')
    JOB_ID=$(grep -m1 "Running job:" "$LOG" | awk '{print $NF}')

    echo "${M},${R},${ELAPSED},${JOB_ID},${OUT}" >> results/q9_results.csv
    echo "Done: tasks=m${M}r${R}, time=${ELAPSED}s"
  done
done

echo
echo "Q9 benchmark complete. Results:"
column -s, -t results/q9_results.csv
