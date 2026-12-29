"""Share repeated support lists in memory. Keep the version 1 file and ID.

One component can cover thousands of markets. Repeating its full list for
each package in each market makes both the JSON result and the decoded
lists quadratic in the number of markets. The compact representation is
private to the reader. See the #2574 ledger, §§3–5.
"""
from ._frames import _canonical


def _columns(table):
    return [i for i, name in enumerate(table["columns"])
            if name.endswith(("_places", "_periods"))]


def freeze(body):
    """Own the fresh table rows. Each distinct tuple gets one dictionary slot."""
    pool = {}
    seen = {}
    for key in ("prices", "conversions"):
        table = body[key]
        fields = _columns(table)
        for row in table["data"]:
            for i in fields:
                value = row[i]
                # Hash a long, shared tuple just once. Retain the object
                # while using its identity as a key.
                if id(value) not in seen:
                    seen[id(value)] = value, pool.setdefault(value, len(pool))
                row[i] = seen[id(value)][1]
    body["_support"] = list(pool)
    return _canonical(body)


def expand(doc):
    """Restore immutable tuples, sharing them only within this query."""
    if "_support" in doc:
        pool = [tuple(ids) for ids in doc.pop("_support")]
        for key in ("prices", "conversions"):
            table = doc[key]
            fields = _columns(table)
            for row in table["data"]:
                for i in fields:
                    row[i] = pool[row[i]]
    return doc


def archive(doc):
    """Yield the original canonical result in sorted key order, one row at a time."""
    if "_support" not in doc:
        yield _canonical(doc)
        return
    pool = [_canonical(ids) for ids in doc["_support"]]
    for j, key in enumerate(sorted(doc.keys() - {"_support"})):
        yield (b"," if j else b"{") + _canonical(key) + b":"
        section = doc[key]
        if key not in ("prices", "conversions"):
            yield _canonical(section)
            continue
        yield b'{"columns":' + _canonical(section["columns"]) + b',"data":['
        fields = _columns(section)
        for n, row in enumerate(section["data"]):
            # Encode the intervening scalar fields together and reuse the
            # support bytes. Only the enclosing list brackets are removed.
            parts = []
            start = 0
            for i in fields:
                if start < i:
                    parts.append(_canonical(row[start:i])[1:-1])
                parts.append(pool[row[i]])
                start = i + 1
            if start < len(row):
                parts.append(_canonical(row[start:])[1:-1])
            yield (b",[" if n else b"[") + b",".join(parts) + b"]"
        yield b"]}"
    yield b"}"
