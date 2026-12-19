"""Concatenate wave-level plot_features for Benin (GH #167; EHCVM cluster).

Each wave's ``Benin/{wave}/_/plot_features.py`` writes a parquet indexed
by ``(t, i, plot_id)`` with the canonical plot_features columns; this
script concatenates the waves whose own metadata declares the table
(2018-19, 2021-22).  ``v`` is NOT baked in — the framework joins it from
``sample()`` at API time.

Like the Mali concatenator, this does NOT apply ``id_walk`` here.
Cached parquets store pre-transformation data; the framework runs
``id_walk`` in ``_finalize_result`` on every read.  (Benin's 2021-22 ids
are walked to their 2018-19 baselines since GH #1705; left pre-walk, the
index stays globally unique.)

A declared wave is REFUSED, not skipped, when its parquet is absent (GH
#1736, Senegal's form of the GH #1287 refusal).  Until 2026-12-18 this
script read a hardcoded wave list through ``try: ... except Exception:
continue``, so once 2021-22 was wired (GH #1697) a declared wave whose
script failed or never ran was dropped and the other wave served alone;
``assert pieces`` fired only when both were missing.  Only a wave whose
metadata declares no plot_features (no wave script and no YAML entry) is
skipped, before any read.  This checks absence, not the freshness of an
existing output.
"""
import pandas as pd

from lsms_library import Country
from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.paths import data_root


country = Country('Benin')
pieces = []
for t in country.waves:
    wave = country[t]
    # Wave.data_scheme includes both native scripts and YAML declarations.
    # A parquet's presence is never a table declaration.
    if 'plot_features' not in wave.data_scheme:
        continue
    fn = data_root(country.name) / wave.wave_folder / '_' / 'plot_features.parquet'
    if not fn.exists():
        raise FileNotFoundError(
            f'Benin plot_features: wave {t} declares plot_features '
            f'but its parquet was not built; refusing to concatenate the '
            f'other waves without it (GH #1736). Run that wave script and '
            f'read its error.')
    pieces.append(get_dataframe(fn))

assert pieces, "plot_features: no wave-level parquets found"

p = pd.concat(pieces)

assert p.index.is_unique, "Non-unique (t, i, plot_id) after concat"

to_parquet(p, '../var/plot_features.parquet')
