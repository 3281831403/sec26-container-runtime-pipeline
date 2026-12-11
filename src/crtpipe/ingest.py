"""Intake: read raw rows and raw probes field by field, strictly.

Contract
--------
``SCHEMA``
    Record fields, in order: ``('eid', 'pod', 'call', 'ret', 'lat')``.
``FACETS``
    The queryable families: ``('pod', 'call', 'outc', 'latb')``.
``normalize_record(raw, meter=None) -> dict``
    Canonical, validated copy of one raw row with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Canonical, validated copy of one raw probe with ``rid``, ``facet``,
    ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the accepted canonical items and the refusals,
    keeping the position of every refusal.

Cost model
----------
Every field that is read and checked costs one ``ingest_ops`` unit.  The
pipeline is indexed, so intake work is linear in the number of fields rather
than in the length of the raw payload.
"""

from __future__ import annotations

import string

SCHEMA = ('eid', 'pod', 'call', 'ret', 'lat')
FACETS = ('pod', 'call', 'outc', 'latb')
MAX_HEAD = 5
MAX_ID = 24
ID_FIELD = 'eid'

#: Canonical identifier alphabet (the corpus ids and workload names use it).
TOKEN_CHARS = frozenset(string.ascii_letters + string.digits + "_-")

#: Numeric envelopes for the two integer fields.  The deterministic feed only
#: ever produces ret in [-13, 64] and lat in [0, 300]; the dirty pool pushes
#: ret to -9000 and lat to 200000, both of which must be refused.
RET_MIN, RET_MAX = -4095, 4095
LAT_MIN, LAT_MAX = 0, 100_000

#: Stable refusal categories (the summary sums their counts).
NOT_MAPPING = "not_mapping"
MISSING_FIELD = "missing_field"
BAD_TYPE = "bad_type"
OUT_OF_RANGE = "out_of_range"
INVALID_TOKEN = "invalid_token"
ID_TOO_LONG = "id_too_long"
EMPTY_FIELD = "empty_field"
BAD_FACET = "bad_facet"
BAD_WANT = "bad_want"
UNKNOWN_KEY = "unknown_key"
DUPLICATE_RID = "duplicate_rid"


class Rejected(ValueError):
    """Raised when a raw row or a raw probe cannot be read."""

    def __init__(self, message, code=None):
        super().__init__(message)
        self.code = code or message.split(":", 1)[0]


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _canonical_token(value, name, *, lower):
    """Strip and (optionally) lower-case a textual identifier and validate it."""
    if not isinstance(value, str):
        raise Rejected("type:" + name, BAD_TYPE)
    canon = value.strip()
    if lower:
        canon = canon.lower()
    if not canon:
        raise Rejected("empty:" + name, EMPTY_FIELD)
    if len(canon) > MAX_ID:
        raise Rejected("too_long:%s:%d" % (name, len(canon)), ID_TOO_LONG)
    for ch in canon:
        if ch not in TOKEN_CHARS:
            raise Rejected("bad_token:" + name, INVALID_TOKEN)
    return canon


def normalize_record(raw, meter=None):
    """Copy one raw row field by field, canonicalising and validating it."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping", NOT_MAPPING)
    out = {}
    for name in SCHEMA:
        # One unit per field read; the bump happens before the presence check
        # so a row that fails part-way still accounts for the fields it read.
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name, MISSING_FIELD)
        value = raw[name]
        if name == "eid":
            out[name] = _canonical_token(value, name, lower=False)
        elif name in ("pod", "call"):
            out[name] = _canonical_token(value, name, lower=True)
        elif name == "ret":
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected("type:ret", BAD_TYPE)
            if not (RET_MIN <= value <= RET_MAX):
                raise Rejected("range:ret:%d" % value, OUT_OF_RANGE)
            out[name] = value
        else:  # lat
            if isinstance(value, bool) or not isinstance(value, int):
                raise Rejected("type:lat", BAD_TYPE)
            if not (LAT_MIN <= value <= LAT_MAX):
                raise Rejected("range:lat:%d" % value, OUT_OF_RANGE)
            out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe into its canonical, validated form.

    Structural and value checks only; whether the queried cell exists in the
    index is decided by the query layer (it needs the main table).
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping", NOT_MAPPING)
    for name in ("rid", "facet", "key", "want"):
        if name not in raw:
            raise Rejected("missing:" + name, MISSING_FIELD)

    rid = raw["rid"]
    if not isinstance(rid, str):
        raise Rejected("type:rid", BAD_TYPE)
    rid = rid.strip()
    if not rid:
        raise Rejected("empty:rid", EMPTY_FIELD)

    facet = raw["facet"]
    if not isinstance(facet, str):
        raise Rejected("type:facet", BAD_TYPE)
    facet = facet.strip().lower()
    if facet not in FACETS:
        # e.g. the raw row field name ``lat`` instead of the family ``latb``.
        raise Rejected("bad_facet:" + facet, BAD_FACET)

    key = raw["key"]
    if not isinstance(key, str):
        raise Rejected("type:key", BAD_TYPE)
    key = key.strip().lower()
    if not key:
        raise Rejected("empty:key", EMPTY_FIELD)

    want = raw["want"]
    if isinstance(want, bool) or not isinstance(want, int):
        raise Rejected("type:want", BAD_TYPE)
    if not (1 <= want <= MAX_HEAD):
        raise Rejected("want_range:%d" % want, BAD_WANT)

    return {"rid": rid, "facet": facet, "key": key, "want": want}


def ingest_batch(rows, meter=None):
    """Read a batch of rows, keeping the ones that pass every check."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc), "code": exc.code})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the structurally valid ones."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc), "code": exc.code})
    return {"accepted": accepted, "rejected": rejected}
