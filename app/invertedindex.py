"""
Inverted index: for every word, produce the list of documents it appears in.
This is the actual data structure search engines are built on.

We treat each LINE of an input shard as one "document" (doc_id = filename:line
number). In a real corpus you'd have one file per document instead — this is
a simplification so we can reuse the same sample.txt from wordcount.
"""

import re


def map_fn(filename, contents):
    for line_num, line in enumerate(contents.splitlines()):
        doc_id = f"{filename}:{line_num}"
        # set() so a word appearing twice in the same line only registers
        # once for that doc — we care about presence, not frequency, here.
        words = set(re.findall(r"[a-zA-Z']+", line.lower()))
        for w in words:
            yield (w, doc_id)


def reduce_fn(key, values):
    # values is every doc_id this word showed up in, across all map tasks.
    # Dedup + sort so the output is stable and readable.
    return ",".join(sorted(set(values)))