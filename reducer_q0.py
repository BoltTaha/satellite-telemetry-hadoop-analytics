#!/usr/bin/env python3
import sys

total = 0
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    parts = line.split("\t", 1)
    if len(parts) != 2:
        continue
    total += int(parts[1])

print(f"all\t{total}")
