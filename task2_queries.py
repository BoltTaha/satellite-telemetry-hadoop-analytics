#!/usr/bin/env python3
import csv
import math
from collections import defaultdict

CSV_FILE = "satellite_measurements.csv"

# Helpers
def f(x, default=None):
    try:
        return float(x)
    except:
        return default

def pearson(x, y):
    n = len(x)
    if n < 2:
        return float("nan")
    mx = sum(x) / n
    my = sum(y) / n
    num = sum((a - mx) * (b - my) for a, b in zip(x, y))
    denx = math.sqrt(sum((a - mx) ** 2 for a in x))
    deny = math.sqrt(sum((b - my) ** 2 for b in y))
    if denx == 0 or deny == 0:
        return float("nan")
    return num / (denx * deny)

rows = []
with open(CSV_FILE, "r", encoding="utf-8", newline="") as fcsv:
    r = csv.DictReader(fcsv)
    for row in r:
        rows.append(row)

# Q1: unique sensor readings for ISS
iss_sensors = set()
for r in rows:
    if r["Sat_ID"] == "25544":
        iss_sensors.add(r["Sensor_Type"])

# Q2: unique sensors for both METEOR satellites (union)
meteor_sensors = set()
for r in rows:
    if r["Sat_ID"] in ("57166", "59051"):
        meteor_sensors.add(r["Sensor_Type"])

# Q3: average Sea_Surface_Temp
sst_vals = [f(r["Value"]) for r in rows if r["Sensor_Type"] == "Sea_Surface_Temp" and f(r["Value"]) is not None]
avg_sst = sum(sst_vals) / len(sst_vals) if sst_vals else float("nan")

# Q4 & Q5: co-occurrence count by observation event
# event key assumes same frame expansion has same metadata
events = defaultdict(dict)
for r in rows:
    k = (r["Timestamp"], r["Sat_ID"], r["Observer_ID"], r["Latitude"], r["Longitude"])
    sensor = r["Sensor_Type"]
    val = f(r["Value"])
    if val is None:
        continue
    if sensor == "Humidity":
        events[k]["Humidity"] = val
    elif sensor == "Internal_Pressure":
        events[k]["Internal_Pressure"] = val

north_count = 0
south_count = 0
for k, m in events.items():
    lat = f(k[3], 0.0)
    if "Humidity" in m and "Internal_Pressure" in m and m["Humidity"] > 80 and m["Internal_Pressure"] < 900:
        if lat > 0:
            north_count += 1
        elif lat < 0:
            south_count += 1

# Q6: histogram of temperature occurrences in 10-degree bins
# include any sensor name containing "temp" (Temp_COM, Temperature, etc.)
temp_vals = []
for r in rows:
    s = r["Sensor_Type"].lower()
    if "temp" in s:
        v = f(r["Value"])
        if v is not None:
            temp_vals.append(v)

hist = defaultdict(int)
for v in temp_vals:
    b0 = math.floor(v / 10.0) * 10
    b1 = b0 + 10
    label = f"[{int(b0)},{int(b1)})"
    hist[label] += 1

# sort bins numerically
def bin_start(label):
    return int(label.split(",")[0][1:])

hist_sorted = sorted(hist.items(), key=lambda kv: bin_start(kv[0]))

# Q7: correlation between Ozone_Level and Sea_Surface_Temp
# Build daily averages and correlate on overlapping dates
ozone_by_day = defaultdict(list)
sst_by_day = defaultdict(list)

for r in rows:
    day = r["Timestamp"][:10]  # YYYY-MM-DD
    v = f(r["Value"])
    if v is None:
        continue
    if r["Sensor_Type"] == "Ozone_Level":
        ozone_by_day[day].append(v)
    elif r["Sensor_Type"] == "Sea_Surface_Temp":
        sst_by_day[day].append(v)

common_days = sorted(set(ozone_by_day.keys()) & set(sst_by_day.keys()))
x = [sum(ozone_by_day[d]) / len(ozone_by_day[d]) for d in common_days]
y = [sum(sst_by_day[d]) / len(sst_by_day[d]) for d in common_days]
corr = pearson(x, y)

# Print concise results
print("Q1 Unique ISS Sensors:", len(iss_sensors))
print("Q1 Sensor List:", ", ".join(sorted(iss_sensors)))
print("Q2 Unique METEOR Sensors (57166 + 59051):", len(meteor_sensors))
print("Q2 Sensor List:", ", ".join(sorted(meteor_sensors)))
print("Q3 Average Sea_Surface_Temp:", round(avg_sst, 4) if not math.isnan(avg_sst) else "NaN")
print("Q4 Count (North lat>0, Humidity>80 & Internal_Pressure<900):", north_count)
print("Q5 Count (South lat<0, Humidity>80 & Internal_Pressure<900):", south_count)
print("Q6 Temperature Histogram (10-degree bins):")
for k, v in hist_sorted:
    print(f"  {k}: {v}")
print("Q7 Correlation (daily avg Ozone_Level vs Sea_Surface_Temp):", round(corr, 6) if not math.isnan(corr) else "NaN")
print("Q7 Overlapping days used:", len(common_days))
