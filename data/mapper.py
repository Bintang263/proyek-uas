#!/usr/bin/env python
import csv
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        row = next(csv.reader([line]))
    except Exception:
        continue

    if len(row) < 5:
        continue

    lang = row[4].strip().lower()
    if lang == "language":
        continue
    if not lang or lang in ("-", "null", "none", "nan"):
        lang = "unknown"

    if len(lang) <= 25 and "\t" not in lang:
        print("%s\t1" % lang)