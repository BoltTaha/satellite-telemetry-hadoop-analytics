#!/usr/bin/env python3
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    if line.startswith("Timestamp,"):
        continue
    print("all\t1")
