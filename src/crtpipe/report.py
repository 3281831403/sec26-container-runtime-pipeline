"""Reporting: fold answers and counters into the one summary mapping.

Contract
--------
``FIELDS``
    The exactly eighteen summary columns, in the published order.  A summary
    carries no other keys (the public checks assert the key set equality).
``build(answers, truth=None, metrics=None, state_bytes=0) -> dict``
    Build the operational summary for the last answer pass and the cumulative
    pipeline meters.
"""

from __future__ import annotations

FIELDS = (
    'events_seen',      # raw rows presented to intake
    'kept',             # rows accepted into the main table
    'dropped',          # rows refused
    'drop_reasons',     # refusal-category -> count (sums to dropped)
    'probes',           # raw probes in the last query batch
    'served',           # answers returned for that batch
    'refused',          # probes refused in that batch
    'exact',            # answers matching the independent truth
    'accuracy',         # exact / graded answers
    'intake_cost',      # meter: ingest_ops
    'index_cost',       # meter: index_ops
    'probe_cost',       # meter: query_ops for the answer pass(es)
    'index_reads',      # main-table examinations (cache misses)
    'warm_hits',        # cache hits
    'cold_reads',       # cache misses
    'keys',             # distinct (family, value) cells in the table
    'seal',             # schema seal constant
    'bytes',            # actual length of the exported snapshot
)

SEAL = 1


def _score(answers, truth):
    """Return ``(exact, accuracy)`` against the independent truth mapping."""
    if truth is None:
        return 0, 0.0
    exact = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer["rid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            exact += 1
    accuracy = (float(exact) / seen) if seen else 0.0
    return exact, accuracy


def build(answers, truth=None, metrics=None, state_bytes=0):
    """Build the eighteen-column summary for ``answers``."""
    metrics = metrics or {}
    answers = answers or []
    exact, accuracy = _score(answers, truth)
    reasons = metrics.get("drop_reasons") or {}

    return {
        "events_seen": int(metrics.get("rows_seen", 0)),
        "kept": int(metrics.get("accepted", 0)),
        "dropped": int(metrics.get("rejected", 0)),
        "drop_reasons": {str(code): int(count) for code, count in reasons.items()},
        "probes": int(metrics.get("last_requests", len(answers))),
        "served": len(answers),
        "refused": int(metrics.get("last_refused", 0)),
        "exact": int(exact),
        "accuracy": accuracy,
        "intake_cost": int(metrics.get("ingest_ops", 0)),
        "index_cost": int(metrics.get("index_ops", 0)),
        "probe_cost": int(metrics.get("query_ops", 0)),
        "index_reads": int(metrics.get("index_reads", 0)),
        "warm_hits": int(metrics.get("cache_hits", 0)),
        "cold_reads": int(metrics.get("cache_misses", 0)),
        "keys": int(metrics.get("keys", 0)),
        "seal": SEAL,
        "bytes": int(state_bytes),
    }
