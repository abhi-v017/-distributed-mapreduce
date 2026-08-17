"""The user-defined job. A worker imports map_fn and reduce_fn and has no
idea what job it's running — this is what makes the framework generic."""

import re


def map_fn(filename, contents):
    """Yield (word, "1") for every word in the shard. Returning strings for
    both key and value keeps intermediate-file serialization trivial."""
    words = re.findall(r"[a-zA-Z']+", contents.lower())
    for w in words:
        yield (w, "1")


def reduce_fn(key, values):
    """values is the full list of "1"s collected for this word across every
    map task's output. Sum them."""
    return str(len(values))
