#!/usr/bin/env python3
"""Task 2 combiner: adds up the 7 numbers (arrival delay, 5 causes, count) of each key inside one map task."""
import sys

current, totals = None, None
for line in sys.stdin:
    key, value = line.rstrip("\n").split("\t")
    numbers = [int(x) for x in value.split(",")]
    if key != current:
        if current is not None:
            print(current + "\t" + ",".join(str(v) for v in totals))
        current, totals = key, numbers
    else:
        totals = [a + b for a, b in zip(totals, numbers)]
if current is not None:
    print(current + "\t" + ",".join(str(v) for v in totals))
