#!/usr/bin/env python3
"""Hadoop Streaming word-count reducer (also used as combiner)."""
import sys

current, total = None, 0
for line in sys.stdin:
    word, _, count = line.rstrip("\n").partition("\t")
    try:
        count = int(count)
    except ValueError:
        continue
    if word == current:
        total += count
    else:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = word, count
if current is not None:
    print(f"{current}\t{total}")
