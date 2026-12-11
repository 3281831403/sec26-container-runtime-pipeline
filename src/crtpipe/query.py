"""Probe answering: turn probes into counted answers.

Contract
--------
``answer(index, cache, request, meter=None) -> {"rid": str, "total": int,
"head": [str, ...]}``
    One answer for one probe.
``answer_all(index, cache, requests, meter=None) -> [answer, ...]``
    One answer per probe, in input order.

Cost model
----------
Every scanned record costs one ``query_ops`` unit.
"""

from __future__ import annotations

from .ingest import bump


def answer(index, cache, request, meter=None):
    """Answer one probe by walking the stored records."""
    field = request["facet"]
    value = request["key"]
    want = int(request["want"])
    total = 0
    heads = []
    for record in getattr(index, "records", []):
        bump(meter, "query_ops")
        if record.get(field) == value:
            total += 1
            heads.append(record["eid"])
    heads.sort()
    return {"rid": request["rid"], "total": total, "head": heads[:want]}


def answer_all(index, cache, requests, meter=None):
    """Answer every probe in input order."""
    return [answer(index, cache, request, meter) for request in requests]
