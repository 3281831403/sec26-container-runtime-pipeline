"""Counters per family and value.

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: ``('pod', 'call', 'outc', 'latb')``.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps.
``Index.add(record, meter=None) -> None``
    Folds one canonical record into the counters and keeps the record.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key.
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Encoding of the whole stored state.
"""

from __future__ import annotations

import json

from .ingest import ID_FIELD, bump

KINDS = ('pod', 'call', 'outc', 'latb')
TOP = 3
HEADER = b"CRI1"
BUILD_KINDS = KINDS[:2]

def classify_outcome(ret):
    """Outcome class of one return code."""
    value = int(ret)
    if value < 0:
        return "deny"
    if value == 0:
        return "ok"
    return "data"


def classify_latency(lat):
    """Latency band of one duration."""
    value = int(lat)
    if value < 1:
        return "l0"
    if value < 5:
        return "l1"
    if value < 20:
        return "l2"
    if value < 100:
        return "l3"
    return "l4"


DERIVE = {"outc": ("ret", classify_outcome), "latb": ("lat", classify_latency)}


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    rule = DERIVE.get(kind)
    if rule is not None:
        source, classify = rule
        return classify(record[source])
    return record[kind]


def _offer(top, rid):
    """Keep the leading identifiers, ascending."""
    if rid not in top:
        top.append(rid)
        top.sort()
    if len(top) > TOP:
        del top[TOP:]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}
        self.records = []

    def add(self, record, meter=None):
        self.records.append(record)
        bump(meter, "index_ops", 8)
        for _round in range(2):
            for kind in BUILD_KINDS:
                bump(meter, "index_ops")
                value = key_of(kind, record)
                cell = self._stats.get((kind, value))
                if cell is None:
                    cell = [0, []]
                    self._stats[(kind, value)] = cell
                cell[0] += 1
                _offer(cell[1], record[ID_FIELD])

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": cell[1]}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def dump(self, meter=None):
        cells = [[kind, value, cell[0], cell[1]] for (kind, value), cell in self._stats.items()]
        payload = {"records": self.records, "cells": cells}
        return HEADER + json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        instance.records = list(payload.get("records", []))
        for kind, value, n, top in payload.get("cells", []):
            instance._stats[(kind, value)] = [int(n), list(top)]
        return instance
