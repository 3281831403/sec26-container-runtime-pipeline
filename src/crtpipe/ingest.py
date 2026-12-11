"""Intake: read raw rows and raw probes field by field.

Contract
--------
``SCHEMA``
    Record fields, in order: ``('eid', 'pod', 'call', 'ret', 'lat')``.
``FACETS``
    The queryable families: ``('pod', 'call', 'outc', 'latb')``.
``normalize_record(raw, meter=None) -> dict``
    Copied record with the keys in :data:`SCHEMA`.
``normalize_request(raw, meter=None) -> dict``
    Copied probe with ``rid``, ``facet``, ``key`` and ``want``.
``ingest_batch(rows, meter=None)`` / ``request_batch(requests, meter=None)``
    Split one batch into the rows that carry every field and the ones that do
    not, keeping the position of every refusal.

Cost model
----------
A field costs one ``ingest_ops`` unit and a text field costs one more per
character.
"""

from __future__ import annotations

import string

SCHEMA = ('eid', 'pod', 'call', 'ret', 'lat')
FACETS = ('pod', 'call', 'outc', 'latb')
MAX_HEAD = 5
MAX_ID = 24
ID_FIELD = 'eid'

TOKEN_CHARS = frozenset(string.ascii_letters + string.digits + "_-")


class Rejected(ValueError):
    """Raised when a raw row or a raw probe cannot be read."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def normalize_record(raw, meter=None):
    """Copy one raw row field by field."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops", len(SCHEMA))
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if isinstance(value, str):
            value = value.strip().lower()
            bump(meter, "ingest_ops", len(value))
        out[name] = value
    return out


def normalize_request(raw, meter=None):
    """Copy one raw probe field by field."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    return {
        "rid": raw.get("rid"),
        "facet": raw.get("facet"),
        "key": raw.get("key"),
        "want": raw.get("want"),
    }


def ingest_batch(rows, meter=None):
    """Read a batch of rows, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def request_batch(requests, meter=None):
    """Read a batch of probes, keeping the ones that carry every field."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_request(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
