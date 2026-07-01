#!/usr/bin/env bash
set -euo pipefail

HADOOP_HOME="${HADOOP_HOME:-/home/hadoop/hadoop-3.3.6}"
STREAM_JAR=$(find "$HADOOP_HOME/share/hadoop/tools/lib" -name "hadoop-streaming-*.jar" | head -n 1)
INPUT="/user/hadoop/a2/input/satellite_measurements.csv"
MAPPERS=(2 4 8 16)

# "Block variation" simulated via split size in bytes
declare -A SPLIT_MAP=( ["4"]=4096 ["8"]=8192 ["16"]=16384 ["32"]=32768 ["Default"]=0 )

echo "mapper_tasks,block_kb,total_sec,job_id,output_path" > results/q7_results.csv

for M in "${MAPPERS[@]}"; do
  for BLK in 4 8 16 32 Default; do
    OUT="/user/hadoop/a2/q7/output_m${M}_b${BLK}"
    LOG="q7_m${M}_b${BLK}.log"

    hdfs dfs -rm -r -f "$OUT" >/dev/null 2>&1 || true

    START_MS=$(date +%s%3N)

    if [[ "$BLK" == "Default" ]]; then
      hadoop jar "$STREAM_JAR" \
        -D mapreduce.framework.name=yarn \
        -D mapreduce.job.name="a2_q7_m${M}_b${BLK}" \
        -D yarn.app.mapreduce.am.resource.mb=256 \
        -D yarn.app.mapreduce.am.command-opts="-Xmx192m" \
        -D mapreduce.map.memory.mb=384 \
        -D mapreduce.map.java.opts="-Xmx256m" \
        -D mapreduce.reduce.memory.mb=384 \
        -D mapreduce.reduce.java.opts="-Xmx256m" \
        -D mapreduce.job.reduce.slowstart.completedmaps=1.0 \
        -D mapreduce.job.maps="$M" \
        -D mapreduce.job.reduces=1 \
        -input "$INPUT" \
        -output "$OUT" \
        -mapper "python3 mapper_q0.py" \
        -reducer "python3 reducer_q0.py" \
        -file mapper_q0.py \
        -file reducer_q0.py > "$LOG" 2>&1
    else
      S="${SPLIT_MAP[$BLK]}"
      hadoop jar "$STREAM_JAR" \
        -D mapreduce.framework.name=yarn \
        -D mapreduce.job.name="a2_q7_m${M}_b${BLK}" \
        -D yarn.app.mapreduce.am.resource.mb=256 \
        -D yarn.app.mapreduce.am.command-opts="-Xmx192m" \
        -D mapreduce.map.memory.mb=384 \
        -D mapreduce.map.java.opts="-Xmx256m" \
        -D mapreduce.reduce.memory.mb=384 \
        -D mapreduce.reduce.java.opts="-Xmx256m" \
        -D mapreduce.job.reduce.slowstart.completedmaps=1.0 \
        -D mapreduce.job.maps="$M" \
        -D mapreduce.job.reduces=1 \
        -D mapreduce.input.fileinputformat.split.maxsize="$S" \
        -D mapreduce.input.fileinputformat.split.minsize="$S" \
        -input "$INPUT" \
        -output "$OUT" \
        -mapper "python3 mapper_q0.py" \
        -reducer "python3 reducer_q0.py" \
        -file mapper_q0.py \
        -file reducer_q0.py > "$LOG" 2>&1
    fi

    END_MS=$(date +%s%3N)
    ELAPSED=$(awk -v s="$START_MS" -v e="$END_MS" 'BEGIN{printf "%.3f", (e-s)/1000.0}')
    JOB_ID=$(grep -m1 "Running job:" "$LOG" | awk '{print $NF}')

    echo "${M},${BLK},${ELAPSED},${JOB_ID},${OUT}" >> results/q7_results.csv
    echo "Done: mapper=${M}, block=${BLK}, time=${ELAPSED}s"
  done
done

echo
echo "Q7 benchmark complete. Results:"
column -s, -t results/q7_results.csv
