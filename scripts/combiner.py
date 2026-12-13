#!/usr/bin/env python3
"""Hadoop Streaming combiner: adds up  sum,count  per airline on the mapper side."""
import sys

current, total, count = None, 0, 0
for line in sys.stdin:
    airline, value = line.rstrip("\n").split("\t")
    s, n = value.split(",")
    if airline != current:
        if current is not None:
            print(f"{current}\t{total},{count}")
        current, total, count = airline, 0, 0
    total += int(s)
    count += int(n)
if current is not None:
    print(f"{current}\t{total},{count}")
