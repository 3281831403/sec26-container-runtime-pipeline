"""Deterministic container event feed for the public checks and the bench.

Everything is generated from one seed, so a check that names the same seed and
sizes sees exactly the same rows and probes.
"""

import random

PODS = ("api-01", "api-02", "api-03", "api-04", "api-05", "api-06",
        "api-07", "api-08", "api-09", "api-10", "api-11", "api-12")
CALLS = ("openat", "read", "write", "mmap", "mprotect", "socket",
         "connect", "execve", "clone", "mount")
OUTCOMES = ("ok", "deny", "data")
BANDS = ("l0", "l1", "l2", "l3", "l4")
RETS = (-13, -2, -1, 0, 1, 8, 64)
LATS = (0, 2, 9, 40, 300)

FACETS = ("pod", "call", "outc", "latb")
FACET_POOLS = {"pod": PODS, "call": CALLS, "outc": OUTCOMES, "latb": BANDS}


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


def canonical(row):
    """Canonical form of one row, independent of the package under test."""
    return {
        "eid": row["eid"].strip(),
        "pod": row["pod"].strip().lower(),
        "call": row["call"].strip().lower(),
        "ret": int(row["ret"]),
        "lat": int(row["lat"]),
    }


def key_of(facet, record):
    """Value a canonical record contributes to one family."""
    if facet == "outc":
        return classify_outcome(record["ret"])
    if facet == "latb":
        return classify_latency(record["lat"])
    return record[facet]


def cell_count(rows):
    """Distinct ``(family, value)`` cells a batch produces."""
    cells = set()
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            cells.add((facet, key_of(facet, record)))
    return len(cells)


def request_canonical(request):
    """Canonical form of one probe."""
    return {
        "rid": request["rid"].strip(),
        "facet": request["facet"].strip().lower(),
        "key": request["key"].strip().lower(),
        "want": int(request["want"]),
    }


def _buckets(rows):
    buckets = {facet: {} for facet in FACETS}
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            buckets[facet].setdefault(key_of(facet, record), []).append(record["eid"])
    for facet in FACETS:
        for key in buckets[facet]:
            buckets[facet][key].sort()
    return buckets


def exact_answers(rows, requests):
    """Exact answer for every probe: ``rid -> (total, head)``."""
    buckets = _buckets(rows)
    out = {}
    for raw in requests:
        request = request_canonical(raw)
        ids = buckets[request["facet"]].get(request["key"], ())
        out[request["rid"]] = (len(ids), tuple(ids[:request["want"]]))
    return out


def quality(answers, truth):
    """Return ``(correct, accuracy)`` over the answers that carry a truth."""
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer["rid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def make_feed(seed, rows, requests, dirty=0.35, probe_dirty=0.25, focus=None):
    """Return ``(rows, probes)`` for one seed."""
    rnd = random.Random(seed)
    pools = dict(FACET_POOLS)
    if focus is not None:
        width = max(1, focus)
        pools["pod"] = PODS[:width]
        pools["call"] = CALLS[:width]
    feed = []
    for position in range(rows):
        row = {
            "eid": "e%05d" % position,
            "pod": PODS[rnd.randrange(len(PODS))],
            "call": CALLS[rnd.randrange(len(CALLS))],
            "ret": RETS[rnd.randrange(len(RETS))],
            "lat": LATS[rnd.randrange(len(LATS))],
        }
        if rnd.random() < dirty:
            shape = rnd.randrange(3)
            if shape == 0:
                row["pod"] = row["pod"].upper()
            elif shape == 1:
                row["call"] = " " + row["call"].upper() + " "
            else:
                row["eid"] = " " + row["eid"] + " "
        feed.append(row)
    probes = []
    for position in range(requests):
        facet = FACETS[position % len(FACETS)]
        choices = pools[facet]
        key = choices[rnd.randrange(len(choices))]
        if rnd.random() < probe_dirty:
            key = " " + key.upper() + " "
        probes.append({
            "rid": "r%04d" % position,
            "facet": facet,
            "key": key,
            "want": 1 + position % 5,
        })
    return feed, probes


def bad_rows(count):
    """Rows a strict reader must refuse."""
    shapes = (
        lambda row: {name: value for name, value in row.items() if name != "call"},
        lambda row: dict(row, pod="bad pod!"),
        lambda row: dict(row, call="open at"),
        lambda row: dict(row, ret=-9000),
        lambda row: dict(row, lat=200000),
        lambda row: dict(row, ret="0"),
        lambda row: dict(row, eid="e 1"),
        lambda row: dict(row, pod="p" * 25),
    )
    out = []
    for position in range(count):
        base = {"eid": "b%05d" % position, "pod": PODS[0], "call": CALLS[0],
                "ret": 0, "lat": 1}
        out.append(shapes[position % len(shapes)](base))
    return out


def bad_requests(count):
    """Probes a strict reader must refuse."""
    shapes = (
        lambda req: {name: value for name, value in req.items() if name != "facet"},
        lambda req: dict(req, facet="lat"),
        lambda req: dict(req, want=0),
        lambda req: dict(req, want=6),
        lambda req: dict(req, want="3"),
        lambda req: dict(req, key=123),
        lambda req: {name: value for name, value in req.items() if name != "rid"},
        lambda req: dict(req, facet="outc", key="zz"),
    )
    out = []
    for position in range(count):
        base = {"rid": "z%04d" % position, "facet": "pod",
                "key": PODS[position % len(PODS)], "want": 3}
        out.append(shapes[position % len(shapes)](base))
    return out
