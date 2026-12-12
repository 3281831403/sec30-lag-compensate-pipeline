"""Probe answering: turn validated canonical probes into counted answers.

A probe is served from the cache when its cell is warm; a cold cell reads the
counters once and caches the snapshot.  The work accounting mirrors that:
every probe costs one cell of work, and a cache miss adds two more cells plus
one counter read.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one canonical probe from cache or counters."""
    kind = request["facet"]
    value = request["key"]
    want = request["want"]
    bump(meter, "query_ops")

    stat = cache.lookup(kind, value, meter)
    if stat is None:
        # Cold path: one counter read and two extra cells of work.
        bump(meter, "index_reads")
        bump(meter, "query_ops", 2)
        stat = index.examine(kind, value, meter)
        cache.store(kind, value, stat, meter)

    return {
        "rid": request["rid"],
        "total": int(stat["n"]),
        "head": list(stat["top"][:want]),
    }


def answer_all(index, cache, requests, meter=None):
    """Answer every validated probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
