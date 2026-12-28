#!/usr/bin/env python
"""Build item-level plot_inputs for Nigeria GHS-Panel (GAP 2).

Natural grain (t, i, plot_id, input, crop, input_obs): one row per seed line
of the planting roster, one per W3 e-wallet purchase and one per other input,
in the post-planting / post-harvest input modules.
Stores REPORTED item-level fields ONLY -- no seed_kg / nitrogen_kg
conversion, no inorganic/organic any-use flags, no fertilizer totals
(those are transformations over these rows).

`input` (index) is a harmonized input-type label registered in the
harmonize_input categorical table:
  Seed / NPK / Urea / Other Inorganic Fertilizer / Organic Fertilizer /
  Pesticide / Herbicide / Animal Traction
`crop` (index) is the seed's crop (harmonize_food labels) for seed rows;
non-seed (crop-agnostic) inputs carry crop = '(not crop-specific)'.
Constructors carry this source classification separately from legacy keys;
assembly relabels only after sorting.
`input_obs` (index, GH #2351) names the seed line, because harmonize_food folds
several codes onto one label (the yams) and the W1-W3 roster can repeat a code on
a plot: the roster's `cropid` in W1-W3, the crop code in W4/W5, which ship no line
id.  W3 e-wallet purchases name a source row and quantity field (GH #2390).
Other inputs have one row per plot and carry `unresolved_observation`.  A
repeated key raises; no line is selected.  See nigeria._crop_line_observations.
W1-W3 fertilizer is grouped by (plot, type) before that check, which would sum
a plot that appeared twice in its file, so fert_rows_long_typed refuses such a
file itself (GH #2351 review, note 3; no file has one).

An input can have a bill without a usable quantity. Chemicals carry a
reported quantity and unit. Animal traction carries reported days
(own + rented). The plain
"did you use a tractor/machine?" question (W1-W5) records no per-input
quantity at this grain and is left to a transformation (used_machinery),
not stored as a flag-only row.

Columns (reported): Quantity + u (native unit), Purchased (bool) +
Quantity_purchased, Improved (bool, seed rows). Constructions carry
`Derivation` keys. The 2012-13 free fertilizer amount is read in hundredths
of a kilogram (GH #2373, Nigeria::plot_inputs::w2-free-fertilizer-hundredths).
Three seed rows in 2010Q3 use the crop name written beside a blank code
to assign Other Crop (GH #2374, Nigeria::plot_inputs::seed-named-crop-blank-code).
W1-W3 fertilizer purchases add Unit_purchased and Value_purchased in
naira. Complete two-source bills carry a key of their own (GH #2390,
Nigeria::plot_inputs::fertilizer-payment-sum). The e-wallet payment
is reported separately.

Per-wave source structure
-------------------------
The Nigeria GHS input modules organise each input by ACQUISITION CHANNEL
(left-over / free / commercial-1 / commercial-2).  Fertilizer / pesticide
move from the post-planting round (W1/W2: sect11d/sect11c2) to the
post-harvest round (W3-W5: secta11d / secta11c2), and the fertilizer
recording switches from one-type-code-per-channel (W1-W3) to
one-column-per-type (W4/W5: NPK / Urea / other / organic).  Seeds stay in
post-planting throughout (W1-W3 sect11e per-channel; W4/W5 sect11f
plot-crop planting roster with a single quantity + improved/certified
flags).  Each wave maps to a single t = PP_QUARTER[wave] (matching
plot_features; plot_id aligns via format_id with crop_production too).

  W1 2010-11  seeds  sect11e_plantingw1   ferts sect11d  pest sect11c
  W2 2012-13  seeds  sect11e_plantingw2   ferts sect11d  pest sect11c2
  W3 2015-16  seeds  sect11e_plantingw3   ferts secta11d_harvest pest secta11c2_harvest
  W4 2018-19  seeds  sect11f_plantingw4   ferts secta11c2_harvest (wide-typed)
  W5 2023-24  seeds  sect11f_plantingw5   ferts secta11c2_harvest (wide-typed)

In 2023Q3, the m answers have an inferred shorter reference period
(GH #2435, Nigeria::plot_inputs::w5-inputs-since-last-phone-call).
"""
import sys

sys.path.append('../../_/')
import pandas as pd
from nigeria import derive_w5_phone_inputs

# LSMS_COUNTRY_FALLBACK: owned-output-v1
from lsms_library.local_tools import (country_script_output, get_dataframe,
                                      source_fingerprint, to_parquet)
from nigeria import (PP_QUARTER, _crop_labels, seed_rows_for_wave,
                     fert_rows_long_typed, fert_rows_wide_typed, chem_rows,
                     assemble_plot_inputs, INPUT_NPK, INPUT_UREA,
                     INPUT_FERT_OTHER, INPUT_ORGANIC, INPUT_PESTICIDE,
                     INPUT_HERBICIDE, INPUT_ANIMAL, FERT_TYPE_LABELS,
                     FERT_LONG_SOURCES, w3_ewallet_rows)

crop_labels = _crop_labels()

# W1-W3 fertilizer: the file, its channels (left over, free, first and second
# purchase, one type answer and one amount each) and the type labels live in
# nigeria.py (FERT_LONG_SOURCES, FERT_TYPE_LABELS), where the derivation inputs
# read the same columns (GH #2373).


def _read(f):
    raw = get_dataframe(f, convert_categoricals=False)
    dec = get_dataframe(f, convert_categoricals=True)
    return raw, dec


def _fert_file(wave, path):
    """The W1-W3 fertilizer file, and its channels.  *path* is written out in
    full at the call: the cache hash takes a source's DVC sidecar only from a
    string literal in this script (local_tools.scan_script_data_refs), so a
    path built from FERT_LONG_SOURCES would let a new release of the file go
    unnoticed.  It must be the file FERT_LONG_SOURCES gives the wave."""
    file, channels = FERT_LONG_SOURCES[wave]
    if path != f'../{wave}/Data/{file}':
        raise RuntimeError(f'Nigeria plot_inputs {wave}: the script reads {path!r}, '
                           f'nigeria.FERT_LONG_SOURCES names {file!r} (GH #2373)')
    return path, channels


pieces = []

# ============================ W1 2010-11 =============================
t = PP_QUARTER['2010-11']
parts = []

# -- seeds (sect11e): leftover/free/commercial-1/commercial-2 channels.
sraw, sdec = _read('../2010-11/Data/Post Planting Wave 1/Agriculture/'
                   'sect11e_plantingw1.dta')
parts.append(seed_rows_for_wave(
    sraw, sdec, 'hhid', 'plotid', 's11eq2',
    channels=[
        dict(qty='s11eq6a', unit='s11eq6b', purchased=False),    # leftover
        dict(qty='s11eq10a', unit='s11eq10b', purchased=False),  # free
        dict(qty='s11eq17a', unit='s11eq17b', purchased=True),   # commercial 1
        dict(qty='s11eq28a', unit='s11eq28b', purchased=True),   # commercial 2
    ], crop_labels=crop_labels, improved=None,
    purchase_screen=sraw['s11eq14'],    # GH #2273: 1 yes / 2 no; blank -> NA
    seed_used=sraw['s11eq3'],           # yes keeps a line with nothing else
    line='cropid',                      # GH #2351: the roster's own line id
    crop_name='s11eq1'))                # GH #2374: three named trees have no code

# -- fertilizer (sect11d): leftover/free/comm-1/comm-2, type-per-channel.
path, channels = _fert_file('2010-11', '../2010-11/Data/Post Planting Wave 1/'
                                       'Agriculture/sect11d_plantingw1.dta')
fraw, fdec = _read(path)
parts.append(fert_rows_long_typed(fraw, fdec, 'hhid', 'plotid', channels=channels,
                                  type_labels=FERT_TYPE_LABELS))

# -- pesticide / herbicide / traction (sect11c).
praw, pdec = _read('../2010-11/Data/Post Planting Wave 1/Agriculture/'
                   'sect11c_plantingw1.dta')
parts.append(chem_rows(praw, pdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_PESTICIDE, qty='s11cq2a', unit='s11cq2b'),
    dict(input=INPUT_HERBICIDE, qty='s11cq11a', unit='s11cq11b'),
    dict(input=INPUT_ANIMAL, qty_cols=['s11cq20', 's11cq21'], u_label='days'),
]))
pieces.append(assemble_plot_inputs(t, parts))

# ============================ W2 2012-13 =============================
t = PP_QUARTER['2012-13']
parts = []
sraw, sdec = _read('../2012-13/Data/Post Planting Wave 2/Agriculture/'
                   'sect11e_plantingw2.dta')
parts.append(seed_rows_for_wave(
    sraw, sdec, 'hhid', 'plotid', 'cropcode',
    channels=[
        dict(qty='s11eq6a', unit='s11eq6b', purchased=False),
        dict(qty='s11eq10a', unit='s11eq10b', purchased=False),
        dict(qty='s11eq18a', unit='s11eq18b', purchased=True),
        dict(qty='s11eq30a', unit='s11eq30b', purchased=True),
    ], crop_labels=crop_labels, improved=None,
    purchase_screen=sraw['s11eq14'], seed_used=sraw['s11eq3'],
    line='cropid'))

# W2's purchase questions sit later than W1's (Q15/Q16, Q27/Q28), and its free
# amount is read in hundredths of a kilogram, a registered derivation stamped on
# the rows it reaches (Nigeria::plot_inputs::w2-free-fertilizer-hundredths).
path, channels = _fert_file('2012-13', '../2012-13/Data/Post Planting Wave 2/'
                                       'Agriculture/sect11d_plantingw2.dta')
fraw, fdec = _read(path)
parts.append(fert_rows_long_typed(fraw, fdec, 'hhid', 'plotid', channels=channels,
                                  type_labels=FERT_TYPE_LABELS))

praw, pdec = _read('../2012-13/Data/Post Planting Wave 2/Agriculture/'
                   'sect11c2_plantingw2.dta')
parts.append(chem_rows(praw, pdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_PESTICIDE, qty='s11c2q2a', unit='s11c2q2b'),
    dict(input=INPUT_HERBICIDE, qty='s11c2q11a', unit='s11c2q11b'),
    dict(input=INPUT_ANIMAL, qty_cols=['s11c2q20', 's11c2q21'], u_label='days'),
]))
pieces.append(assemble_plot_inputs(t, parts))

# ============================ W3 2015-16 =============================
t = PP_QUARTER['2015-16']
parts = []
# Seeds: PP round.  Improved from s11eq3b (1 HYBRID/2 IMPROVED -> True;
# 3 TRADITIONAL/4 LOCAL -> False).
sraw, sdec = _read('../2015-16/Data/sect11e_plantingw3.dta')
imp = pd.to_numeric(sraw['s11eq3b'], errors='coerce')
improved = pd.Series(pd.NA, index=sraw.index, dtype='boolean')
improved = improved.where(~imp.isin([1, 2]), True)
improved = improved.where(~imp.isin([3, 4]), False)
parts.append(seed_rows_for_wave(
    sraw, sdec, 'hhid', 'plotid', 'cropcode',
    channels=[
        dict(qty='s11eq6a', unit='s11eq6b', purchased=False),
        dict(qty='s11eq10a', unit='s11eq10b', purchased=False),
        dict(qty='s11eq18a', unit='s11eq18b', purchased=True),
        dict(qty='s11eq30a', unit='s11eq30b', purchased=True),
    ], crop_labels=crop_labels, improved=improved,
    purchase_screen=sraw['s11eq14'], seed_used=sraw['s11eq3'],
    line='cropid'))

# Fertilizer: post-harvest secta11d.  leftover/free/purch-1/purch-2 +
# organic.  Organic recorded with its own qty/unit (s11dq37a/b).
path, channels = _fert_file('2015-16', '../2015-16/Data/secta11d_harvestw3.dta')
fraw, fdec = _read(path)
parts.append(fert_rows_long_typed(fraw, fdec, 'hhid', 'plotid', channels=channels,
                                  type_labels=FERT_TYPE_LABELS))
# Both commercial screens exclude the subsidy. Q5d is the payment,
# Q5e the hypothetical unsubsidized cost. Keep Q5 separate.
parts.append(w3_ewallet_rows(fraw, fdec, source_fingerprint(path)))
# Organic fertilizer. Q37 is use, Q38 is the purchased part and Q39
# its payment. Q41 covers transport.
parts.append(fert_rows_wide_typed(
    fraw, fdec, 'hhid', 'plotid',
    specs=[dict(input=INPUT_ORGANIC, qty='s11dq37a', unit='s11dq37b',
                purchase_qty='s11dq38a', purchase_unit='s11dq38b', value='s11dq39')]))

# Pesticide / herbicide / traction: post-harvest secta11c2.
praw, pdec = _read('../2015-16/Data/secta11c2_harvestw3.dta')
parts.append(chem_rows(praw, pdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_PESTICIDE, qty='s11c2q2a', unit='s11c2q2b'),
    dict(input=INPUT_HERBICIDE, qty='s11c2q11a', unit='s11c2q11b'),
    dict(input=INPUT_ANIMAL, qty_cols=['s11c2q20', 's11c2q21'], u_label='days'),
]))
pieces.append(assemble_plot_inputs(t, parts))

# ============================ W4 2018-19 =============================
t = PP_QUARTER['2018-19']
parts = []
# Seeds: sect11f planting roster (one row per plot-crop).  Quantity
# planted s11fq3d_1/_2; improved s11fq3b (1 Improved -> True, 2 Local ->
# False); certified s11fq3aa.  No purchase channel here (the W4/W5 seed
# acquisition/cost detail lives in sect11e1/e2 at a different grain), so
# Purchased is NA on every W4/W5 seed row (GH #2273).  Nor is there a
# seed-use question (W1-W3 s11eq3) at this grain, so a tree-crop line with no
# planting quantity has no payload here and is not served; the trees it
# planted this season (W4 s11fq7, W5 s11fq17) are not read (CONTENTS.org).
sraw, sdec = _read('../2018-19/Data/sect11f_plantingw4.dta')
imp = pd.to_numeric(sraw['s11fq3b'], errors='coerce')
improved = pd.Series(pd.NA, index=sraw.index, dtype='boolean')
improved = improved.where(~(imp == 1), True)
improved = improved.where(~(imp == 2), False)
# certified strengthens improved=True (a certified seed is improved).
cert = pd.to_numeric(sraw['s11fq3aa'], errors='coerce')
improved = improved.where(~(cert == 1), True)
parts.append(seed_rows_for_wave(
    sraw, sdec, 'hhid', 'plotid', 'cropcode',
    channels=[dict(qty='s11fq3d_1', unit='s11fq3d_2', purchased=False)],
    crop_labels=crop_labels, improved=improved))

# Fertilizer: secta11c2 wide-typed (NPK / Urea / other inorganic /
# organic each its own qty+unit).
fraw, fdec = _read('../2018-19/Data/secta11c2_harvestw4.dta')
parts.append(fert_rows_wide_typed(fraw, fdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_NPK, qty='s11c2q37a', unit='s11c2q37b'),
    dict(input=INPUT_UREA, qty='s11c2q38a', unit='s11c2q38b'),
    dict(input=INPUT_FERT_OTHER, qty='s11c2q39a', unit='s11c2q39b'),
    dict(input=INPUT_ORGANIC, qty='s11dq37a', unit='s11dq37b'),
]))
# Pesticide / herbicide / traction in the same secta11c2 file.
parts.append(chem_rows(fraw, fdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_PESTICIDE, qty='s11c2q2a', unit='s11c2q2b'),
    dict(input=INPUT_HERBICIDE, qty='s11c2q11a', unit='s11c2q11b'),
    dict(input=INPUT_ANIMAL, qty_cols=['s11c2q20', 's11c2q21'], u_label='days'),
]))
pieces.append(assemble_plot_inputs(t, parts))

# ============================ W5 2023-24 =============================
t = PP_QUARTER['2023-24']
parts = []
sraw, sdec = _read('../2023-24/Data/Post Planting Wave 5/Agriculture/'
                   'sect11f_plantingw5.dta')
imp = pd.to_numeric(sraw['s11fq7'], errors='coerce')
improved = pd.Series(pd.NA, index=sraw.index, dtype='boolean')
improved = improved.where(~(imp == 1), True)
improved = improved.where(~(imp == 2), False)
cert = pd.to_numeric(sraw['s11fq6'], errors='coerce')
improved = improved.where(~(cert == 1), True)
parts.append(seed_rows_for_wave(
    sraw, sdec, 'hhid', 'plotid', 'cropcode',
    channels=[dict(qty='s11fq5a', unit='s11fq5b', purchased=False)],
    crop_labels=crop_labels, improved=improved))

# Fertilizer: secta11c2 wide-typed (NPK s11c2q7a/b, Urea s11c2q11a/b,
# other s11c2q9a/b, organic s11c2q16a/b).
fraw, fdec = _read('../2023-24/Data/Post Harvest Wave 5/Agriculture/'
                   'secta11c2_harvestw5.dta')
parts.append(fert_rows_wide_typed(fraw, fdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_NPK, qty='s11c2q7a', unit='s11c2q7b'),
    dict(input=INPUT_UREA, qty='s11c2q11a', unit='s11c2q11b'),
    dict(input=INPUT_FERT_OTHER, qty='s11c2q9a', unit='s11c2q9b'),
    dict(input=INPUT_ORGANIC, qty='s11c2q16a', unit='s11c2q16b'),
]))
# Pesticide / herbicide / traction.  W5 swapped the question order:
# herbicide s11c2q1/2a/2b, pesticide s11c2q3/4a/4b.
parts.append(chem_rows(fraw, fdec, 'hhid', 'plotid', specs=[
    dict(input=INPUT_HERBICIDE, qty='s11c2q2a', unit='s11c2q2b'),
    dict(input=INPUT_PESTICIDE, qty='s11c2q4a', unit='s11c2q4b'),
    dict(input=INPUT_ANIMAL, qty_cols=['s11c2q15', 's11c2q16'], u_label='days'),
]))
parts.append(derive_w5_phone_inputs(fraw, fdec))
pieces.append(assemble_plot_inputs(t, parts))

# ============================== combine =============================
df = pd.concat(pieces, axis=0)
df['Derivation'] = df['Derivation'].astype('string')   # NA where no rule ran
df = df.sort_index()

to_parquet(df, country_script_output('../var/plot_inputs.parquet', sys.argv))
