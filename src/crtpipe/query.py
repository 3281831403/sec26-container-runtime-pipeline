"""Probe answering: turn canonical probes into counted answers.

The answer never scans the event stream: a probe resolves one
``(family, value)`` cell.  The cache serves repeated cells; on a miss the
main table is examined once and the resulting counters are cached.

Cost accounting (``query_ops``)
-------------------------------
Each probe costs one lookup unit.  A cache miss additionally costs
:data:`MISS_WEIGHT` indexed-read units (the main-table examination and the
head copy).  A warm re-run therefore costs strictly less than the first
pass.
"""

from __future__ import annotations

from .ingest import bump

#: Extra query units charged for a cold main-table read on top of the lookup.
MISS_WEIGHT = 2


def answer(index, cache, request, meter=None):
    """Answer one canonical probe via the cache/index cell."""
    kind = request["facet"]
    value = request["key"]
    want = int(request["want"])

    stat = cache.lookup(kind, value, meter)
    if stat is None:
        stat = index.examine(kind, value, meter)
        bump(meter, "query_ops", MISS_WEIGHT)
        cache.store(kind, value, stat, meter)

    total = int(stat["n"])
    head = list(stat["top"])[:want]
    return {"rid": request["rid"], "total": total, "head": head}


def answer_all(index, cache, requests, meter=None):
    """Answer every canonical probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
