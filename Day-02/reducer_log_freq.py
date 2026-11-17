#!/usr/bin/env python3
"""Hadoop Streaming reducer/combiner: sums counts for each sorted key."""
import sys
from itertools import groupby


def parse(stream):
    for line in stream:
        key, _, value = line.rstrip("\n").partition("\t")
        try:
            yield key, int(value)
        except ValueError:
            sys.stderr.write("reporter:counter:LogReducer,BadValues,1\n")


def main():
    for key, group in groupby(parse(sys.stdin), key=lambda kv: kv[0]):
        print(f"{key}\t{sum(v for _, v in group)}")


if __name__ == "__main__":
    main()
