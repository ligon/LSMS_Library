"""Witness default country L2 hits in a fresh runner process, without row output."""
from collections import Counter
from pathlib import Path
import os
import sys

import lsms_library as ll
from lsms_library.paths import data_root

assert Path(ll.__file__).resolve() == Path.cwd() / "lsms_library/__init__.py"
assert data_root().resolve() == Path(os.environ["LSMS_SHADOW_EXPECT_DATA"]).resolve()
assert not any(k in os.environ for k in ("LSMS_NO_CACHE", "LSMS_BUILD_BACKEND"))
countries = ("Ethiopia", "Mali", "Tanzania")
tables = ("sample", "interview_date")
watched = {(country, table): data_root(country) / "var" / f"{table}.parquet"
           for country in countries for table in tables}
gate = ll.Country._read_l2_country_cache.__code__
def stamp(p):
    s = p.stat()
    return s.st_ino, s.st_mtime_ns, s.st_size
prior = {name: stamp(p) for name, p in watched.items()}
hits, misses = Counter(), Counter()

def profile(frame, event, result):
    if event != "return" or frame.f_code is not gate:
        return
    args = frame.f_locals
    p = args.get("cache_path")
    if p is None:
        return
    p = Path(p)
    key = (p.parent.parent.name, args.get("method_name"))
    if key not in watched or p != watched[key]:
        return
    if (isinstance(result, tuple) and len(result) == 3
            and result[0] is not None and result[2] is None):
        hits[key] += 1
    else:
        misses[key] += 1

sys.setprofile(profile)
try:
    for country in countries:
        c = ll.Country(country, preload_panel_ids=False)
        for table in tables:
            assert not getattr(c, table)().empty
finally:
    sys.setprofile(None)
assert set(hits) == set(watched) and not misses
assert {name: stamp(p) for name, p in watched.items()} == prior
