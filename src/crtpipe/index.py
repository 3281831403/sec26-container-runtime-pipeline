"""Counters per family and value (the main table).

Contract
--------
``KINDS``
    Ordered tuple of the queryable families: ``('pod', 'call', 'outc',
    'latb')``.
``key_of(kind, record) -> str``
    The value one canonical record contributes to one family.
``TOP``
    Number of leading identifiers a key keeps (the largest probe ``want``).
``Index.add(record, meter=None) -> None``
    Folds one canonical record into every family's counter and leading ids.
``Index.examine(kind, value, meter=None) -> {"n": int, "top": [str, ...]}``
    Hit count and leading identifiers for that key (fresh copies).
``Index.entries() -> int`` / ``Index.keys() -> list``
    Number of stored keys and the sorted key list.
``Index.dump() -> bytes`` / ``Index.load(data) -> Index``
    Deterministic, order-independent compact encoding of the whole table.

The table keeps only aggregate cells: a count and the leading identifiers
per ``(family, value)``.  Raw rows are never retained, which is what keeps
the exported state bounded as the feed grows.
"""

from __future__ import annotations

from .ingest import ID_FIELD, MAX_HEAD, bump

KINDS = ('pod', 'call', 'outc', 'latb')
TOP = MAX_HEAD
HEADER = b"CRI1"
KIND_CODE = {kind: index for index, kind in enumerate(KINDS)}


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
    if rid in top:
        return
    top.append(rid)
    top.sort()
    if len(top) > TOP:
        del top[TOP:]


# ---------------------------------------------------------------------------
# Compact deterministic codec (unsigned LEB128 varints + length framed text).
#
# Cells are emitted in the canonical order (family order, then value lexical
# order), so the bytes never depend on ingestion order.  Event ids produced by
# the corpus have the shape ``e<digits>`` (and, for the append scenario,
# ``be<digits>``); those are packed as a tag plus one varint.  Anything else is
# carried as length-framed UTF-8.
# ---------------------------------------------------------------------------

def _varint(number):
    if number < 0:
        raise ValueError("varint needs a non-negative integer")
    out = bytearray()
    while True:
        byte = number & 0x7F
        number >>= 7
        if number:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


class _Reader:
    def __init__(self, data, offset=0):
        self.data = data
        self.pos = offset

    def byte(self):
        if self.pos >= len(self.data):
            raise ValueError("truncated encoding")
        value = self.data[self.pos]
        self.pos += 1
        return value

    def varint(self):
        shift = 0
        result = 0
        while True:
            byte = self.byte()
            result |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return result
            shift += 7
            if shift > 63:
                raise ValueError("varint too long")

    def text(self):
        length = self.varint()
        if self.pos + length > len(self.data):
            raise ValueError("truncated text")
        chunk = self.data[self.pos:self.pos + length]
        self.pos += length
        return chunk.decode("utf-8")


def _structured_form(rid):
    """Return ``(mode, number)`` for the corpus id shapes, else ``None``.

    mode 0: ``e<digits>``; mode 1: ``be<digits>``.
    """
    if rid.startswith("be") and rid[2:].isdigit():
        return 1, int(rid[2:])
    if rid.startswith("e") and rid[1:].isdigit():
        return 0, int(rid[1:])
    return None


def _encode_rid_list(top):
    """Encode leading ids using one compact mode per cell."""
    forms = [_structured_form(rid) for rid in top]
    if top and all(form is not None for form in forms):
        mode = forms[0][0]
        if all(form[0] == mode for form in forms):
            # 0/1: every id shares one structured prefix -> bare varints.
            return bytes((mode,)) + b"".join(_varint(number) for _, number in forms)
    # 2: generic length-framed UTF-8 ids.
    out = bytearray((2,))
    for rid in top:
        raw = rid.encode("utf-8")
        out += _varint(len(raw)) + raw
    return bytes(out)


def _decode_rid_list(reader, count):
    mode = reader.byte()
    if mode in (0, 1):
        prefix = "e" if mode == 0 else "be"
        return [prefix + str(reader.varint()) for _ in range(count)]
    if mode == 2:
        return [reader.text() for _ in range(count)]
    raise ValueError("unknown rid mode %d" % mode)


def sorted_cells(stats):
    """Return ``[(kind, value, n, top), ...]`` in canonical byte order."""
    return [(kind, value, cell[0], list(cell[1]))
            for (kind, value), cell in sorted(
                stats.items(), key=lambda item: (KIND_CODE[item[0][0]], item[0][1]))]


def encode_cells(cells):
    """Encode a canonical cell list into the body of a table/snapshot."""
    out = bytearray()
    out += _varint(len(cells))
    for kind, value, count, top in cells:
        out.append(KIND_CODE[kind])
        value_bytes = value.encode("utf-8")
        out += _varint(len(value_bytes))
        out += value_bytes
        out += _varint(int(count))
        out += _varint(len(top))
        out += _encode_rid_list(top)
    return bytes(out)


def decode_cells(body):
    """Inverse of :func:`encode_cells`."""
    reader = _Reader(body)
    count = reader.varint()
    cells = []
    for _ in range(count):
        kind_code = reader.byte()
        if kind_code >= len(KINDS):
            raise ValueError("bad family code %d" % kind_code)
        kind = KINDS[kind_code]
        value = reader.text()
        total = reader.varint()
        top_count = reader.varint()
        top = _decode_rid_list(reader, top_count)
        cells.append((kind, value, total, top))
    return cells


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._stats = {}

    def add(self, record, meter=None):
        for kind in KINDS:
            # One indexed fold unit per family per record.
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            _offer(cell[1], record[ID_FIELD])

    def contains(self, kind, value):
        """Membership test that does not touch the read meter."""
        return (kind, value) in self._stats

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads", 1)
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": cell[0], "top": list(cell[1])}

    def entries(self):
        return len(self._stats)

    def keys(self):
        return sorted(self._stats)

    def sorted_cells(self):
        return sorted_cells(self._stats)

    def dump(self, meter=None):
        return HEADER + encode_cells(self.sorted_cells())

    @classmethod
    def load(cls, data):
        if not isinstance(data, (bytes, bytearray)) or not data.startswith(HEADER):
            raise ValueError("bad index header")
        cells = decode_cells(bytes(data[len(HEADER):]))
        instance = cls()
        for kind, value, total, top in cells:
            instance._stats[(kind, value)] = [int(total), list(top)]
        return instance
