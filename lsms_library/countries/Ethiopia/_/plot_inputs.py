#!/usr/bin/env python
"""Concatenate wave-level plot_inputs data for Ethiopia (GAP 2).

Each wave's ``Ethiopia/<wave>/_/plot_inputs.py`` produces a parquet with
index ``(t, i, plot_id, input, j)`` and the canonical plot_inputs columns
(Quantity, u, Purchased, Quantity_purchased, Value_purchased, Improved,
Applied, Derivation).  This script concatenates them across the five ESS
waves and applies the cross-wave ``id_walk`` so the household index uses the
panel canonical id scheme (the same conversion ``sample()`` receives at API
time, keeping the ``_join_v_from_sample`` join aligned).

``id_walk`` is idempotent (it sets ``attrs['id_converted']``), so the
framework's ``_finalize_result`` will skip re-applying it.  The wave
parquets emit the wave-native household id that matches ``sample().i``
(``household_id2`` for W2/W3, ``household_id`` elsewhere) -- identical to
plot_features / crop_production, so the three features join on
``(t, i, plot_id)`` (and plot_inputs.j joins crop_production.j on the
shared harmonize_crop labels for crop-specific seed / pesticide rows).
"""
import json

import pandas as pd

from lsms_library import Country
from lsms_library.local_tools import get_dataframe, id_walk, to_parquet


country = Country('Ethiopia', preload_panel_ids=False)
pieces = []
seen_folders = set()
for t in country.waves:
    wave = country[t]
    folder = wave.wave_folder
    if folder in seen_folders:
        continue
    seen_folders.add(folder)
    if 'plot_inputs' not in wave.data_scheme:
        continue
    # A failed declared output is not a legitimate table retirement.
    fn = f'../{folder}/_/plot_inputs.parquet'
    df = get_dataframe(fn)
    pieces.append(df)

assert pieces, "plot_inputs: no wave-level parquets found"

p = pd.concat(pieces)

updated_ids = json.load(open('updated_ids.json'))
p = id_walk(p, updated_ids)

to_parquet(p, '../var/plot_inputs.parquet')
