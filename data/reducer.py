#!/usr/bin/env python
import sys

current_lang = None
current_count = 0

for line in sys.stdin:
    line = line.strip()
    if not line or "\t" not in line:
        continue

    lang, count_str = line.split("\t", 1)
    try:
        count = int(count_str)
    except ValueError:
        continue

    if current_lang == lang:
        current_count += count
    else:
        if current_lang is not None:
            print("%s\t%d" % (current_lang, current_count))
        current_lang = lang
        current_count = count

if current_lang is not None:
    print("%s\t%d" % (current_lang, current_count))