"""Recipe for a future approved protected runner only. Not executed in the review."""
from pathlib import Path
import os
import sys

import lsms_library as ll
from lsms_library.local_tools import (
    read_parquet_cache_hash,
    read_parquet_cache_waves,
    read_parquet_datetime_audit,
)
from lsms_library.paths import data_root

assert Path(ll.__file__).resolve() == Path.cwd() / "lsms_library/__init__.py"
assert not any(k in os.environ for k in ("LSMS_NO_CACHE", "LSMS_BUILD_BACKEND"))
assert data_root().resolve() == Path(os.environ["LSMS_SHADOW_EXPECT_DATA"]).resolve()
arms = {
    "dates": (("Ethiopia", "interview_date"), ("Mali", "interview_date"),
              ("Tanzania", "interview_date")),
    "food": (("GhanaLSS", "food_acquired"), ("Malawi", "food_acquired")),
}
pairs = arms[sys.argv[1]]
checked = 0
for country, table in pairs:
    c = ll.Country(country, preload_panel_ids=False)
    waves = [str(w) for w in c.waves]
    targets = ("sample", table)
    for target in targets:
        path = data_root(country) / "var" / f"{target}.parquet"
        assert not path.exists(), f"not a fresh named L2 slot for {country}/{target}"
    for target in targets:
        df = getattr(c, target)()
        assert not df.empty
        p = data_root(country) / "var" / f"{target}.parquet"
        pin = c._table_cache_hash(target, waves)
        assert pin and read_parquet_cache_hash(p) == pin
        cover = read_parquet_cache_waves(p)
        assert cover is not None and set(cover) == set(waves)
        checked += 1
    if country == "Ethiopia":
        for wave in ("2018-19", "2021-22"):
            w = c[wave]
            actual = data_root(country) / str(w.wave_folder) / "_/interview_date.parquet"
            expected = w._input_hash("interview_date")
            assert expected and read_parquet_cache_hash(actual) == expected
        assert read_parquet_datetime_audit(data_root(country) / "var/interview_date.parquet")
print(f"Private warm prep checked {checked} exact country cache slots", flush=True)
