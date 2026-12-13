#!/usr/bin/env python3
"""Hadoop Streaming mapper: emits  airline <TAB> arrival_delay,1  for every completed flight."""
import sys

for line in sys.stdin:
    fields = line.rstrip("\n").split(",")
    if len(fields) < 23 or fields[0] == "YEAR" or fields[22] == "":   # header, short line, or no arrival (cancelled/diverted)
        continue
    try:
        delay = int(fields[22])
    except ValueError:
        continue
    print(f"{fields[4]}\t{delay},1")
