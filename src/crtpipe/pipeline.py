"""Pipeline: entry point wiring intake, index, cache, answering, summary.

Contract
--------
``Pipeline(capacity=40)``
    Empty model with a bounded LRU front store.
``Pipeline.ingest(rows) -> {"accepted": int, "rejected": int}``
    Canonicalises one batch streaming row by row, refuses every dirty row and
    folds only the accepted records into the index.
``Pipeline.query(requests) -> [answer, ...]``
    Returns one answer per *accepted* probe, in input order; malformed,
    unknown-cell and duplicate-rid probes are refused (counted in the
    summary) without affecting the other answers.
``Pipeline.snapshot() -> bytes``
    One deterministic, order-independent byte string for the main-table state.
``Pipeline.metrics() -> dict``
    Counter mapping (cumulative operation meters plus last-batch counts).
``Pipeline.report(truth=None) -> dict``
    The eighteen-column summary over the last answers and the live state.
``run(rows, requests, truth=None)``
    One-shot helper used by the checks and by ``tools/bench.py``.
"""

from __future__ import annotations

from . import cache as cache_module
from . import index as index_module
from . import ingest
from . import query as query_module
from . import report as report_module

SNAPSHOT_HEADER = b"CRS1"


class Pipeline:
    """Model state for one or more batches."""

    def __init__(self, capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, capacity)
        self._meter = {}
        self._answers = []
        self._row_reasons = {}
        self._last_refusals = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    @property
    def last_refusals(self):
        """Refusal records of the most recent ``query`` call."""
        return list(self._last_refusals)

    def ingest(self, rows):
        rows = list(rows)
        accepted = 0
        rejected = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected as exc:
                rejected += 1
                code = exc.code or ingest.NOT_MAPPING
                self._row_reasons[code] = self._row_reasons.get(code, 0) + 1
                continue
            self._index.add(record, self._meter)
            accepted += 1

        # Cumulative row counters (ingest may be called several times, e.g. a
        # full batch followed by an appended batch).
        ingest.bump(self._meter, "rows_seen", len(rows))
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rejected", rejected)
        self._meter["drop_reasons"] = dict(self._row_reasons)
        self._meter["keys"] = self._index.entries()

        # The derived front store can only go stale after new rows land.
        self._cache.clear()
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        raw_requests = list(requests)

        # Stage 1: per-probe structural validation.
        parsed = []
        refusals = []
        for position, raw in enumerate(raw_requests):
            try:
                canonical = ingest.normalize_request(raw, self._meter)
            except ingest.Rejected as exc:
                refusals.append({"index": position, "rid": None,
                                 "code": exc.code, "reason": str(exc)})
                continue
            parsed.append((position, canonical))

        # Stage 2: duplicate rids (first occurrence wins; later repeats are
        # refused) and existence of the queried cell in the main table.
        valid = []
        seen_rids = set()
        for position, request in parsed:
            rid = request["rid"]
            if rid in seen_rids:
                refusals.append({"index": position, "rid": rid,
                                 "code": ingest.DUPLICATE_RID,
                                 "reason": "duplicate_rid:" + rid})
                continue
            seen_rids.add(rid)
            if not self._index.contains(request["facet"], request["key"]):
                refusals.append({"index": position, "rid": rid,
                                 "code": ingest.UNKNOWN_KEY,
                                 "reason": "unknown_key:%s:%s"
                                 % (request["facet"], request["key"])})
                continue
            valid.append(request)

        self._last_refusals = refusals
        self._answers = query_module.answer_all(
            self._index, self._cache, valid, self._meter)

        # Last-batch bookkeeping for the summary (operation counters above
        # stay cumulative so repeated passes can be compared).
        self._meter["last_requests"] = len(raw_requests)
        self._meter["last_refused"] = len(refusals)
        self._meter["answered"] = len(self._answers)
        self._meter["refused"] = len(refusals)
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        cells = self._index.sorted_cells()
        return SNAPSHOT_HEADER + index_module.encode_cells(cells)

    def report(self, truth=None, snapshot_bytes=None):
        if snapshot_bytes is None:
            snapshot_bytes = len(self.snapshot())
        self._meter["keys"] = self._index.entries()
        return report_module.build(
            self._answers, truth, self._meter, snapshot_bytes)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth, snapshot_bytes=len(snapshot))
    return {"answers": answers, "report": summary,
            "snapshot": snapshot, "bytes": len(snapshot)}
