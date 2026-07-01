# Satellite Telemetry Analytics with Hadoop MapReduce

A hands-on big data project I built to collect **real satellite telemetry** from the SatNOGS network, process it on **Apache Hadoop YARN**, and run both performance benchmarks and domain-specific analytics on orbital sensor data.

I set this up on a single-node Linux cluster and documented every step so anyone can reproduce the pipeline on their own machine.

[![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-yellow)](https://hadoop.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.12-blue)](https://www.python.org/)
[![YARN](https://img.shields.io/badge/Cluster-YARN-green)](https://hadoop.apache.org/docs/current/hadoop-yarn/hadoop-yarn-site/YARN.html)
[![Data](https://img.shields.io/badge/Source-SatNOGS%20API-orange)](https://db.satnogs.org/)

---

## What This Project Does

Most Hadoop tutorials use synthetic word-count data. This project goes further:

1. **Pulls live telemetry** from [SatNOGS DB](https://db.satnogs.org/) — a global open-source satellite ground station network
2. **Decodes binary satellite frames** into structured CSV rows (ISS, METEOR-M2, NOAA-15, METOP-B, CO-65, and more)
3. **Runs MapReduce jobs on YARN** to count, aggregate, and benchmark distributed processing
4. **Tunes parallelism** across 56 different mapper/reducer configurations and measures the impact
5. **Answers real analytics questions** — sensor inventories, sea surface temperature averages, temperature histograms, cross-sensor correlation

**Dataset used:** 16,228 measurements · 8 columns · ~1.4 MB CSV · 9 satellites

---

## Architecture

```mermaid
flowchart TB
    subgraph ingest ["Data Ingestion"]
        A[SatNOGS REST API] --> B[satellite_data_builder.py]
        B --> C[satellite_measurements.csv]
    end

    subgraph hadoop ["Hadoop Cluster"]
        C --> D[HDFS Upload]
        D --> E[MapReduce via Hadoop Streaming]
        E --> F[YARN Job Scheduler]
        F --> G[part-00000 output files]
    end

    subgraph analytics ["Analytics Layer"]
        C --> H[task2_queries.py]
        E --> I[Benchmark Suites Q7/Q8/Q9]
        I --> J[results/*.csv]
    end
```

### CSV Schema

| Column | Type | Description |
|--------|------|-------------|
| `Timestamp` | ISO-8601 UTC | When the ground station received the frame |
| `Sat_ID` | Integer (NORAD) | Satellite catalog ID, e.g. `25544` for ISS |
| `Sat_Name` | String | Human-readable name |
| `Observer_ID` | String | Ground station that captured the signal |
| `Latitude` | Float | Sub-satellite latitude (SGP4 propagation) |
| `Longitude` | Float | Sub-satellite longitude |
| `Sensor_Type` | String | Decoded measurement name |
| `Value` | Float | Numeric reading |

---

## Satellites Supported

The data builder includes decoders for these spacecraft:

| Sat ID | Name | Sensors / Payload |
|--------|------|-------------------|
| 32785 | CO-65 | V3_3, V5_0, V_Batt, Temp_COM, I_Batt, S_Meter_144, Antenna_Deployed, … |
| 25544 | ISS | Radio_Temp, Internal_Pressure, Oxygen_Level, Battery_Status, Solar_Array_Orientation |
| 57166 | METEOR-M2-3 | Ice_Cover, Sea_Surface_Temp, Cloud_Distribution |
| 59051 | METEOR-M2-4 | Ice_Cover, Sea_Surface_Temp, Cloud_Distribution |
| 25338 | NOAA-15 | Atmos_Temp, Moisture, NDVI |
| 39086 | SARAL | Ocean_Topography, Wave_Height, Wind_Speed |
| 38771 | METOP-B | Humidity, Temperature, Ozone_Level |
| 48274 | CSS-TIANHE | Internal_Pressure, Oxygen_Level, Battery_Status, Solar_Array_Orientation |

Decoding logic is ported from SatNOGS Kaitai Struct (`.ksy`) definitions — including ISS APRS Mic-E temperature extraction and METEOR byte-slice payload formulas.

---

## Repository Structure

```
.
├── README.md                    # You are here
├── satellite_data_builder.py    # API ingestion + frame decoding
├── base_csv_reader.py           # CSV tokenizer (validates schema)
├── mapper_q0.py                 # MapReduce mapper — emits (all, 1)
├── reducer_q0.py                # MapReduce reducer — sums counts
├── task2_queries.py             # Custom telemetry analytics
├── extract_q3_q4.py             # Parses YARN logs for mapper/reducer timing
├── run_q7_benchmark.sh          # Mapper × block-size benchmark (20 runs)
├── run_q8_benchmark.sh          # Reducer × block-size benchmark (20 runs)
├── run_q9_benchmark.sh          # Map × reduce task matrix (16 runs)
├── images/                      # Screenshots for visual evidence
├── results/                     # Benchmark CSV outputs + sample job log
├── docs/                        # Full technical report (PDF + LaTeX)
└── .gitignore
```

---

## Prerequisites

| Requirement | Version tested |
|-------------|----------------|
| Linux | Ubuntu (single-node cluster) |
| Apache Hadoop | 3.3.6 |
| Python | 3.12.3 |
| Java | JDK 8+ (required by Hadoop) |

**Python packages** (for data ingestion only):

```bash
pip install requests pandas skyfield Pillow
```

**Hadoop services** that must be running (`jps` output):

- NameNode
- DataNode
- SecondaryNameNode
- ResourceManager
- NodeManager

![Hadoop cluster running](images/hadoop-cluster-startup.png)

---

## Step-by-Step: Run It Yourself

### Step 1 — Get a SatNOGS API token

1. Create an account at [db.satnogs.org](https://db.satnogs.org/)
2. Go to **Settings → API Token** and copy your token
3. Export it — never hardcode it in source files:

```bash
export SATNOGS_API_TOKEN="your_token_here"
```

### Step 2 — Build the dataset

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install requests pandas skyfield Pillow

python3 satellite_data_builder.py
```

The interactive menu lets you:
- **Mode 1:** Fetch historical data across a date range (recommended — pull 50+ pages per satellite)
- **Mode 2:** Live streaming mode (polls API continuously)

Output file: `satellite_measurements.csv`

**Validate your dataset:**

```bash
ls -lh satellite_measurements.csv
head -n 1 satellite_measurements.csv
wc -l satellite_measurements.csv
```

Expected: header with 8 columns, thousands of data rows.

![Dataset validation](images/dataset-validation.png)

### Step 3 — Verify CSV parsing

Before touching Hadoop, confirm the file tokenizes correctly:

```bash
python3 base_csv_reader.py satellite_measurements.csv
```

This prints the header, first 3 rows with token counts, and total row count.

![CSV reader output](images/csv-reader-output.png)

### Step 4 — Set up Hadoop workspace

I ran jobs from a dedicated `hadoop` Linux user. If your project lives in a different home directory, copy it over and fix ownership:

```bash
sudo cp -r /path/to/this/repo /home/hadoop/satellite-analytics
sudo chown -R hadoop:hadoop /home/hadoop/satellite-analytics
```

Set your Hadoop home (adjust path to your install):

```bash
export HADOOP_HOME=/home/hadoop/hadoop-3.3.6
export PATH=$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH
```

Start the cluster:

```bash
start-dfs.sh
start-yarn.sh
jps
```

### Step 5 — Upload data to HDFS

```bash
hdfs dfs -mkdir -p /user/hadoop/a2/input
hdfs dfs -put satellite_measurements.csv /user/hadoop/a2/input/
hdfs dfs -ls /user/hadoop/a2/input/
```

### Step 6 — Run the baseline MapReduce job (total count)

**Key-value design:** Mapper emits `(all, 1)` for every data row. Reducer sums all values.

```bash
STREAM_JAR=$(find $HADOOP_HOME/share/hadoop/tools/lib -name "hadoop-streaming-*.jar" | head -n 1)

hdfs dfs -rm -r -f /user/hadoop/a2/output_q0_yarn

hadoop jar $STREAM_JAR \
  -D mapreduce.framework.name=yarn \
  -D mapreduce.job.name=a2_q0_count \
  -input /user/hadoop/a2/input/satellite_measurements.csv \
  -output /user/hadoop/a2/output_q0_yarn \
  -mapper "python3 mapper_q0.py" \
  -reducer "python3 reducer_q0.py" \
  -file mapper_q0.py \
  -file reducer_q0.py
```

**Read the result:**

```bash
hdfs dfs -cat /user/hadoop/a2/output_q0_yarn/part-00000
# Expected output:  all    16228
```

![MapReduce YARN job output](images/mapreduce-yarn-job.png)

**Baseline job metrics** (from YARN logs):

| Metric | Value |
|--------|-------|
| Mapper threads | 1 |
| Reducer threads | 1 |
| Mapper time | 0.450 sec |
| Reducer time | 0.492 sec |
| Output path | `/user/hadoop/a2/output_q0_yarn/part-00000` |

To extract Q3/Q4 timing from a job log:

```bash
python3 extract_q3_q4.py   # reads results/sample_q0_job.log
```

### Step 7 — Performance benchmarks

> **Note on block size:** My HDFS minimum block size was 1 MB, so I simulated 4 KB / 8 KB / 16 KB / 32 KB variations using Hadoop split-size properties:
> - `mapreduce.input.fileinputformat.split.maxsize`
> - `mapreduce.input.fileinputformat.split.minsize`

Each benchmark script runs automatically and saves CSV results to `results/`.

```bash
chmod +x run_q7_benchmark.sh run_q8_benchmark.sh run_q9_benchmark.sh

./run_q7_benchmark.sh   # 20 runs: 4 mapper counts × 5 block sizes
./run_q8_benchmark.sh   # 20 runs: 4 reducer counts × 5 block sizes
./run_q9_benchmark.sh   # 16 runs: 4×4 map×reduce matrix
```

#### Q7 — Mapper tasks vs block size (seconds)

| Mappers ↓ / Block → | 4 KB | 8 KB | 16 KB | 32 KB | Default |
|---------------------|------|------|-------|-------|---------|
| **2** | 30.614 | 32.607 | 35.044 | 30.295 | **30.171** |
| **4** | 38.678 | 37.377 | **37.247** | 38.333 | 41.019 |
| **8** | 58.062 | 61.599 | 54.852 | 54.796 | **54.217** |
| **16** | 87.516 | 88.487 | 89.652 | 89.682 | **86.852** |

![Mapper benchmark](images/benchmark-mapper-blocksize.png)

#### Q8 — Reducer tasks vs block size (seconds)

| Reducers ↓ / Block → | 4 KB | 8 KB | 16 KB | 32 KB | Default |
|----------------------|------|------|-------|-------|---------|
| **2** | 34.619 | 35.651 | 35.797 | 31.487 | **29.679** |
| **4** | 35.769 | 45.900 | 36.726 | 37.149 | 35.803 |
| **8** | 46.166 | 49.042 | 45.452 | 46.092 | 55.129 |
| **16** | 85.021 | 89.587 | 85.552 | 90.259 | 115.475 |

![Reducer benchmark](images/benchmark-reducer-blocksize.png)

#### Q9 — Map tasks vs reduce tasks (seconds)

| Map ↓ / Reduce → | **2** | **4** | **8** | **16** |
|------------------|-------|-------|-------|--------|
| **2** | **37.4** | 47.4 | 76.9 | 130.0 |
| **4** | 59.4 | 70.9 | 97.2 | 145.2 |
| **8** | 82.0 | 94.3 | 122.8 | 170.0 |
| **16** | 133.1 | 143.7 | 169.8 | 215.0 |

![Map×Reduce benchmark](images/benchmark-map-reduce-tasks.png)

![Combined results](images/combined-benchmark-results.png)

**What I learned:** On a single-node cluster, throwing more mappers and reducers at a ~1.4 MB file does not make it faster. Scheduling overhead and context switching dominate. The sweet spot was **2 mappers with default split size (~30s)**. This is a useful reminder that parallelism only helps when the data and hardware justify it.

Full machine-readable results: [`results/q7_results.csv`](results/q7_results.csv), [`results/q8_results.csv`](results/q8_results.csv), [`results/q9_results.csv`](results/q9_results.csv)

### Step 8 — Run telemetry analytics

```bash
python3 task2_queries.py | tee results/task2_output.txt
```

![Analytics output](images/telemetry-analytics-output.png)

---

## MapReduce Key-Value Designs (Analytics)

For each analytic question, here is the pattern I used (or would use in a full MapReduce implementation):

### Query 1 — Unique ISS sensors (Sat_ID 25544)

```
Mapper:  if Sat_ID == 25544 → emit (Sensor_Type, 1)
Reducer: deduplicate keys → count unique sensors
Result:  6 sensors
         Battery_Status, Internal_Pressure, Oxygen_Level,
         Radio_Temp, Raw, Solar_Array_Orientation
```

### Query 2 — Unique METEOR sensors (57166 + 59051)

```
Mapper:  if Sat_ID in {57166, 59051} → emit (Sensor_Type, 1)
Reducer: deduplicate → count
Result:  5 sensors
         Cloud_Distribution, Extracted_Asset, Ice_Cover, Raw, Sea_Surface_Temp
```

### Query 3 — Average Sea Surface Temperature

```
Mapper:  if Sensor_Type == "Sea_Surface_Temp" → emit ("SST", (value, 1))
Reducer: sum(values) / sum(counts)
Result:  8.1678 °C
```

### Query 4 — Northern hemisphere alert count

```
Condition: Latitude > 0 AND Humidity > 80 AND Internal_Pressure < 900

Mapper:  group by observation event key (Timestamp, Sat_ID, Observer, Lat, Lon)
         emit humidity and pressure fields per event
Reducer: join fields per event, apply filters, count matches
Result:  0 occurrences
```

### Query 5 — Southern hemisphere alert count

Same as Query 4 with `Latitude < 0`. **Result: 0**

### Query 6 — Temperature histogram (10° bins)

```
Mapper:  for any sensor containing "temp" → bin = floor(value/10)*10
         emit ("[bin, bin+10)", 1)
Reducer: sum counts per bin
Result:  High-frequency bins at [-10,0), [30,40), [60,70), [90,100)
         Full distribution printed in task2_queries.py output
```

### Query 7 — Ozone vs Sea Surface Temperature correlation

```
Mapper:  emit daily (Ozone_Level, value) and (Sea_Surface_Temp, value)
Reducer: compute daily averages, then Pearson correlation on overlapping days
Result:  NaN — 0 overlapping days between the two sensors in this dataset
```

---

## How the MapReduce Code Works

### `mapper_q0.py`

Skips the CSV header, emits one `(all, 1)` pair per data row:

```python
for line in sys.stdin:
    if line.startswith("Timestamp,"):
        continue
    print("all\t1")
```

### `reducer_q0.py`

Sums all values for the `all` key:

```python
total = 0
for line in sys.stdin:
    total += int(line.split("\t")[1])
print(f"all\t{total}")
```

### Benchmark scripts

Each shell script loops through configurations, submits a YARN streaming job, captures elapsed time with millisecond precision, and records the YARN job ID for traceability. Memory limits are set conservatively for single-node runs:

```
yarn.app.mapreduce.am.resource.mb=256
mapreduce.map.memory.mb=384
mapreduce.reduce.memory.mb=384
```

---

## Environment I Used

| Component | Detail |
|-----------|--------|
| Hadoop version | 3.3.6 |
| Python | 3.12.3 (`python3 --version`) |
| Cluster type | Single-node pseudo-distributed |
| HDFS input path | `/user/hadoop/a2/input/satellite_measurements.csv` |
| File size | 1.4 MB · 16,229 lines (16,228 data + header) |
| Execution user | `hadoop` (separate Linux account) |

---

## What I Would Improve Next

I'm sharing this as a learning project, and there are clear next steps I'd take in a production setting:

- Move to a **multi-node cluster** to see real parallelism gains from Q7–Q9 tuning
- Implement Task 2 queries as **actual MapReduce jobs** (currently validated in Python for correctness, with MR key-value designs documented)
- Add **Apache Spark** as a comparison layer for the same analytics
- Use **Git LFS** or a data registry for larger datasets (SatNOGS can produce millions of rows)
- Containerize with Docker for one-command cluster setup

---

## Skills This Project Demonstrates

- **Big Data:** HDFS, YARN, Hadoop Streaming, MapReduce job design and tuning
- **Data Engineering:** REST API pipelines, ETL, schema normalization, rate-limited ingestion
- **Domain Knowledge:** Satellite telemetry decoding, SGP4 orbit propagation, sensor physics
- **Performance Engineering:** Systematic benchmarking across 56 job configurations
- **Linux / DevOps:** Multi-user setup, service orchestration, permission management
- **Documentation:** Reproducible commands, evidence screenshots, technical report

---

## Documentation

| File | Description |
|------|-------------|
| [`docs/technical_report.tex`](docs/technical_report.tex) | LaTeX source — compile with `pdflatex` to generate PDF |
| [`results/`](results/) | Benchmark CSV outputs and sample YARN job log |

---

## Author

**Muhammad Taha**  
Computer Science · FAST NUCES

If you're reviewing this for hiring — I'm happy to walk through any part of the pipeline live.

---

## License

Shared for portfolio and educational purposes. Satellite telemetry data is sourced from the [SatNOGS](https://satnogs.org/) open community network.
