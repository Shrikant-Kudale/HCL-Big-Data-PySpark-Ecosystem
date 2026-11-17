#!/usr/bin/env python3
"""Hadoop Streaming mapper: emits STATUS_<code>, CLASS_<Nxx>, URL_<path> counters from access logs.
Input CSV columns: ip,timestamp,method,url,status,bytes"""
import sys


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line or line.startswith("ip,"):
            continue
        parts = line.split(",")
        if len(parts) != 6:
            sys.stderr.write("reporter:counter:LogParser,MalformedLines,1\n")
            continue
        _, _, _, url, status, _ = parts
        if not status.isdigit():
            sys.stderr.write("reporter:counter:LogParser,BadStatus,1\n")
            continue
        path = url.split("?", 1)[0]
        print(f"STATUS_{status}\t1")
        print(f"CLASS_{status[0]}xx\t1")
        print(f"URL_{path}\t1")


if __name__ == "__main__":
    main()
