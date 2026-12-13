#!/usr/bin/env python3
"""Task 2 mapper: key = airline|origin airport|month, value = arrival delay and the 5 delay causes (sums), count 1.
Skips the header, short lines and flights without an arrival delay (cancelled / diverted).
An empty delay-cause field means that cause did not apply, so it counts as 0."""
import sys

for line in sys.stdin:
    f = line.rstrip("\n").split(",")
    if len(f) < 31 or f[0] == "YEAR" or f[22] == "":
        continue
    causes = [int(float(x)) if x != "" else 0 for x in f[26:31]]
    key = f"{f[4]}|{f[7]}|{f[1]}"
    print(key + "\t" + ",".join(str(v) for v in [int(float(f[22]))] + causes + [1]))
