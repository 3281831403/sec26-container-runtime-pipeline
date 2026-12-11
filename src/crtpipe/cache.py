"""Front store of per-key counters in front of the main table.

Contract
--------
``Cache(index, capacity=DEFAULT_CAPACITY)``
    Bounded LRU store.  ``capacity=0`` keeps nothing; ``capacity=1`` keeps
    only the most recently touched entry.
``lookup(kind, value, meter=None) -> dict | None``
    The stored counters (a fresh copy), or ``None`` on a miss.  A lookup on
    a live entry marks it most recently used.
``store(kind, value, stat, meter=None) -> None``
    Stores a defensive copy of ``stat`` and evicts the least recently used
    entry when the capacity is exceeded.
``peek(kind, value) -> dict | None``
    Reads without touching LRU order or metrics.
``clear() -> None``
``entries() -> [(kind, value, n, [rid, ...]), ...]``
    Live entries in LRU order (oldest first).
``dump() -> bytes``
    Deterministic encoding of :meth:`entries`.
"""

from __future__ import annotations

import json
from collections import OrderedDict

from .ingest import bump

DEFAULT_CAPACITY = 40
HEADER = b"CRC1"


class Cache:
    """Bounded LRU front store keyed by ``(family, value)``."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    @staticmethod
    def _copy_stat(stat):
        return {"n": int(stat["n"]), "top": [str(rid) for rid in stat.get("top", [])]}

    def lookup(self, kind, value, meter=None):
        bump(meter, "query_ops")
        key = (kind, value)
        slot = self._items.get(key)
        if slot is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end(key)
        bump(meter, "cache_hits")
        return self._copy_stat(slot["stat"])

    def store(self, kind, value, stat, meter=None):
        if self._capacity <= 0:
            return
        key = (kind, value)
        stored = self._copy_stat(stat)
        if key in self._items:
            self._items[key]["stat"] = stored
            self._items.move_to_end(key)
            return
        self._items[key] = {"kind": kind, "value": value, "stat": stored}
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else self._copy_stat(slot["stat"])

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(slot["kind"], slot["value"], slot["stat"]["n"],
                 list(slot["stat"]["top"]))
                for slot in self._items.values()]

    def dump(self, meter=None):
        payload = [[kind, value, n, top] for kind, value, n, top in self.entries()]
        return HEADER + json.dumps(payload, ensure_ascii=False,
                                   separators=(",", ":")).encode("utf-8")
