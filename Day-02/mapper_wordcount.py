#!/usr/bin/env python3
"""Hadoop Streaming word-count mapper for support-ticket text."""
import re
import sys

TOKEN = re.compile(r"[a-z0-9']+")
STOP = {"the", "a", "an", "and", "or", "to", "of", "in", "is", "it", "for", "on", "my", "i"}

for raw in sys.stdin:
    for tok in TOKEN.findall(raw.lower()):
        if tok not in STOP and len(tok) > 1:
            print(f"{tok}\t1")
