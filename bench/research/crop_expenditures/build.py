"""Cold served frames for the plan of GH #2395.   python build.py COUNTRY DIR [TABLE ...]"""
import sys
import time
import warnings
from pathlib import Path

import lsms_library as ll

country, out = sys.argv[1], Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
c = ll.Country(country)
for table in sys.argv[3:] or ("plot_inputs", "crop_production", "sample", "cluster_features"):
    start = time.time()
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        df = getattr(c, table)()
    text = "\n---\n".join(f"{w.category.__name__}: {str(w.message)[:1500]}" for w in seen)
    (out / f"{country}__{table}.warnings.txt").write_text(text)
    print(country, table, len(df), list(df.index.names), list(df.columns), f"{time.time() - start:.0f}s", flush=True)
    df = df.copy()
    df.attrs = {}
    df.to_parquet(out / f"{country}__{table}.parquet")
