#!/usr/bin/env python3
"""Task 2 reducer: per key prints  key, number of flights, average arrival delay, average of each of the 5 delay causes."""
import sys


def emit(key, totals):
    count = totals[6]
    print(key + "\t" + str(count) + "\t" + "\t".join(str(v / count) for v in totals[:6]))


current, totals = None, None
for line in sys.stdin:
    key, value = line.rstrip("\n").split("\t")
    numbers = [int(x) for x in value.split(",")]
    if key != current:
        if current is not None:
            emit(current, totals)
        current, totals = key, numbers
    else:
        totals = [a + b for a, b in zip(totals, numbers)]
if current is not None:
    emit(current, totals)
