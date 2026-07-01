import re
from datetime import datetime

log_file = "results/sample_q0_job.log"
ts_re = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})")

map_start = {}
map_end = {}
red_start = {}
red_end = {}

with open(log_file, "r", encoding="utf-8") as f:
    for line in f:
        m = ts_re.match(line)
        if not m:
            continue
        t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S,%f")

        ms = re.search(r"Starting task: (attempt_[^ ]+_m_[0-9]+_[0-9]+)", line)
        rs = re.search(r"Starting task: (attempt_[^ ]+_r_[0-9]+_[0-9]+)", line)
        md = re.search(r"Task '?((attempt_[^']+_m_[0-9]+_[0-9]+))'? done\.", line)
        rd = re.search(r"Task '?((attempt_[^']+_r_[0-9]+_[0-9]+))'? done\.", line)

        if ms:
            map_start[ms.group(1)] = t
        if rs:
            red_start[rs.group(1)] = t
        if md:
            map_end[md.group(1)] = t
        if rd:
            red_end[rd.group(1)] = t

map_total = 0.0
for k in map_start:
    if k in map_end:
        map_total += (map_end[k] - map_start[k]).total_seconds()

red_total = 0.0
for k in red_start:
    if k in red_end:
        red_total += (red_end[k] - red_start[k]).total_seconds()

print("Q3 Mapper total time (sec):", round(map_total, 3))
print("Q4 Reducer total time (sec):", round(red_total, 3))
print("Mapper tasks counted:", len(map_start))
print("Reducer tasks counted:", len(red_start))
