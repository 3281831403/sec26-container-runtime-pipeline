"""Reporting: fold answers and counters into one summary mapping.

Contract
--------
``FIELDS``
    The names a summary normally carries.
``build(answers, truth=None, metrics=None) -> dict``
    Build a short summary for ``answers``.
"""

from __future__ import annotations

import hashlib

FIELDS = ('events_seen', 'kept', 'dropped', 'drop_reasons', 'probes', 'served', 'refused', 'exact', 'accuracy', 'intake_cost', 'index_cost', 'probe_cost', 'index_reads', 'warm_hits', 'cold_reads', 'keys', 'seal', 'bytes')


def build(answers, truth=None, metrics=None):
    """Build the operational summary for ``answers``."""
    metrics = metrics or {}
    return {
        "events_seen": len(answers),
        "kept": int(metrics.get("accepted", 0)),
        "warm_hits": int(metrics.get("cache_hits", 0)),
        "cold_reads": int(metrics.get("cache_misses", 0)),
        "seal": 1,
        "bytes": 0,
    }
