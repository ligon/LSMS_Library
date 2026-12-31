"""Concatenate wave-level crop_production for Senegal (GH #2747; EHCVM cluster).

Each EHCVM wave's ``Senegal/<wave>/_/crop_production.py`` writes a parquet
indexed by ``(t, i, plot_id, crop, u, condition)`` with the canonical
crop_production columns.  This script concatenates every wave whose own
metadata declares the table (2018-19 and 2021-22).  ``v`` is NOT baked in —
the framework joins it from ``sample()`` at API time.

This Make producer keeps raw household keys. The Country reader applies
the panel map before joining clusters, including when it reads this file
with ``assume_cache_fresh=True``. The ordinary wave aggregation route can
already supply mapped keys and mark them as converted (#2748).

The build fails if a declared wave lacks its parquet (#1287). It skips
waves without a crop_production declaration.
"""
import pandas as pd

from lsms_library import Country
from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.paths import data_root


country = Country('Senegal')
pieces = []
for t in country.waves:
    wave = country[t]
    # Wave.data_scheme includes both native scripts and YAML declarations.
    # A parquet's presence is never a table declaration.
    if 'crop_production' not in wave.data_scheme:
        continue
    fn = data_root(country.name) / wave.wave_folder / '_' / 'crop_production.parquet'
    if not fn.exists():
        raise FileNotFoundError(
            f'Senegal crop_production: wave {t} declares crop_production '
            f'but its parquet was not built; refusing to concatenate the '
            f'other waves without it (GH #1287). Run that wave script and '
            f'read its error.')
    pieces.append(get_dataframe(fn))

assert pieces, "crop_production: no wave-level parquets found"

p = pd.concat(pieces)

assert p.index.is_unique, "Non-unique (t, i, plot_id, crop, u, condition) after concat"

to_parquet(p, '../var/crop_production.parquet')
