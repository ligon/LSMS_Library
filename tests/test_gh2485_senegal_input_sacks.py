"""Senegal 2021-22 ``plot_inputs``: the other input sacks (GH #2485, #2848).

Maintainer ruling of 2026-12-31:

1. Mineral fertiliser in a medium sack is 50 kg and in a small sack 25 kg.
2. Seed on use code 2 that the #2485 classifier does not call kilograms:
   Section 16C's seed kilograms for the crop decide, as kilograms or as sacks
   weighed by those kilograms.
3. Seed lines 16C does not settle: the crop's planted area classifies
   kilograms against sacks.  A sack called that way has no weight.
4. The 16 groundnut seed lines the classifier calls likely sacks are served at
   78 kg, the mean of two estimates (100 kg and 56 kg).

Rulings of 2027-01-01 on what the first build left open:

a. The guard on probable kilograms covers medium and small sacks (188001 and
   192011 are left unstated).
b. Groundnut: where 16C records the seed kilograms they are served; 78 kg is
   for the one line 16C does not cover.
c. Rule 2 also weighs seed in medium and small sacks.  A kilogram line keeps
   the 16B number.  16C kilograms outside both bands decide nothing: the line
   stays unweighed, is flagged, and the planted area is not asked.

Each rule has its own registry key.  ``Quantity`` is never changed and
``u_native`` keeps the card's label.

Two tiers: invented frames (no data), and ``requires_s3`` checks that re-measure
the released files and pin every count.
"""
import re
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _senegal_2021_sac_gros_audit as aud
from lsms_library import transformations
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.countries.Senegal._ import s16b_2021 as adapter

PREFIX = 'Senegal::plot_inputs::'
MEDIUM = PREFIX + 'fertiliser-medium-sack-stated-50kg'
SMALL = PREFIX + 'fertiliser-small-sack-stated-25kg'
C_KG = PREFIX + 'seed-read-as-kilogram-by-16c'
C_SACK = PREFIX + 'seed-sack-weighed-by-16c'
AREA_KG = PREFIX + 'seed-read-as-kilogram-by-planted-area'
AREA_SACK = PREFIX + 'seed-sack-by-planted-area-unweighed'
GROUNDNUT = PREFIX + 'groundnut-seed-sack-mean-78kg'
LARGE = PREFIX + 'fertiliser-sack-stated-50kg'
DOUBT = PREFIX + 'fertiliser-sack-probable-kilograms'
OVER = PREFIX + 'seed-16c-kilograms-above-rate-ceiling'
NEITHER = PREFIX + 'seed-16c-fits-neither-reading'
INDEX = ['t', 'i', 'input', 'crop', 'u']
# Rows each key serves, 2021-22.  Before the rulings of 2027-01-01: 393, 10,
# 360, 44, 24, 8 and 16.
ROWS = {MEDIUM: 391, SMALL: 10, C_KG: 360, C_SACK: 137, AREA_KG: 11, AREA_SACK: 3, GROUNDNUT: 1}
# Flags: they change nothing served.
FLAGS = {OVER: 28, NEITHER: 32}


# ---------------------------------------------------------------------------
# Invented frames
# ---------------------------------------------------------------------------

def test_keys_labels_and_weights():
    assert (adapter.MEDIUM_SACK_50KG_KEY, adapter.SMALL_SACK_25KG_KEY) == (MEDIUM, SMALL)
    assert (adapter.SEED_16C_KG_KEY, adapter.SEED_16C_SACK_KEY) == (C_KG, C_SACK)
    assert (adapter.SEED_AREA_KG_KEY, adapter.SEED_AREA_SACK_KEY) == (AREA_KG, AREA_SACK)
    assert adapter.GROUNDNUT_SACK_KEY == GROUNDNUT
    assert (adapter.SEED_16C_OVERSIZE_KEY, adapter.SEED_16C_NEITHER_KEY) == (OVER, NEITHER)
    assert not set(FLAGS) & set(adapter._UNIT_DECISION_KEYS)
    assert len(set(adapter._UNIT_DECISION_KEYS)) == 9 and set(ROWS) < set(adapter._UNIT_DECISION_KEYS)
    # The transforms read the weight off the label.
    assert adapter.SACK_25KG_UNIT == 'Sac (25 kg)' and adapter.GROUNDNUT_SACK_UNIT == 'Sac (78 kg)'
    for weight, label in ((50, 'Sac (50 kg)'), (37.5, 'Sac (37.5 kg)'), (500 / 3, 'Sac (166.67 kg)'),
                          (500 / 15, 'Sac (33.33 kg)'), (78.0, 'Sac (78 kg)')):
        assert adapter.sack_unit(weight) == label
        assert transformations._parse_explicit_metric(label) == pytest.approx(round(weight, 2))
    # 78 is the mean of the two estimates, and nothing else.
    assert adapter.GROUNDNUT_SACK_SOURCES_KG == (100.0, 56.0)
    assert sum(adapter.GROUNDNUT_SACK_SOURCES_KG) / 2 == 78.0
    assert adapter.GROUNDNUT_SEED_CODE == 19 and adapter.SACK_CARD_VAGUE == 2


def test_the_crop_map_is_one_to_one_and_the_bands_name_mapped_crops():
    crops = [crop for group in adapter.SEED_CROPS_16C.values() for crop in group]
    assert len(crops) == len(set(crops)) == len(adapter.SEED_CROPS_16C) == 22
    # Other cereals, tuber cuttings, 21 and other seed have no 16C crop.
    assert not {15, 20, 21, 36} & set(adapter.SEED_CROPS_16C)
    # Gombo (16B code 25, spelled Combo) and squash, which the study missed.
    assert adapter.SEED_CROPS_16C[25] == (11,) and adapter.SEED_CROPS_16C[29] == (35,)
    assert set(adapter.SEED_RATE_BAND_KG_HA) == {11, 12, 13, 14, 16, 17, 18, 19}
    assert set(adapter.SEED_RATE_BAND_KG_HA) < set(adapter.SEED_CROPS_16C)
    assert adapter.SEED_RATE_BAND_KG_HA[19] == (20.0, 250.0)
    assert adapter.SEED_16C_KG_RATIO == (0.5, 2.0) and adapter.SEED_16C_SACK_RATIO == (25.0, 200.0)
    assert adapter.SEED_SACK_SIZES_KG == (50.0, 100.0)


def _crops(rows):
    columns = ['grappe', 'menage', 's16cq02', 's16cq03', 's16cq04', 's16cq07', 's16cq08',
               's16cq10a', 's16cq10b']
    return pd.DataFrame(rows, columns=columns)


def _parcels(rows):
    return pd.DataFrame(rows, columns=['grappe', 'menage', 's16aq02', 's16aq03', 's16aq09a',
                                       's16aq09b', 's16aq47'])


def test_16c_evidence_sums_kilograms_and_planted_area_by_household_and_crop():
    crops = _crops([
        (1, 1, 1, 1, 1, 1, np.nan, 4., 2),        # millet, pure stand, 4 kg
        (1, 1, 1, 2, 1, 2, 50., 2000., 1),        # millet, half a parcel, 2,000 g
        (1, 1, 1, 2, 10, 2, 50., 9999., np.nan),  # groundnut: the no-answer code
        (1, 2, 1, 1, 10, 1, np.nan, 100., 2),     # groundnut, 100 kg
        (1, 2, 1, 1, 37, 1, np.nan, 5., 2),       # a crop no seed code maps to
        (1, 3, 1, 1, 4, 1, np.nan, 9999., 2),     # 9999 with a unit is still no answer
        (1, 3, 1, 2, 4, 1, np.nan, 7., 3),        # an unknown unit is no answer
    ])
    parcels = _parcels([
        (1, 1, 1, 1, 2.0, 1, np.nan),             # 2 ha by estimate
        (1, 1, 1, 2, 5000., 2, 1.0),              # GPS 1 ha beats 5,000 m2
        (1, 2, 1, 1, 8000., 2, 0.0),              # GPS 0 is no GPS: 0.8 ha
        (1, 3, 1, 1, np.nan, np.nan, np.nan),
        (1, 3, 1, 2, 1.0, 1, np.nan),
    ])
    got = adapter.seed_evidence_16c(crops, parcels)
    assert got.index.tolist() == [(1, 1, 11), (1, 1, 19), (1, 2, 19), (1, 3, 13)]
    assert got['kg16c'].tolist()[:3:2] == [6.0, 100.0]
    assert got['kg16c'].isna().tolist() == [False, True, False, True]
    assert got['rows_without_kg'].tolist() == [0, 1, 0, 2]
    assert got['planted_ha'].tolist() == pytest.approx([2.5, 0.5, 0.8, 1.0])
    with pytest.raises(adapter.S16b2021Error, match='repeats a parcel'):
        adapter.seed_evidence_16c(crops, pd.concat([parcels, parcels.iloc[[0]]]))


def _uses(rows):
    frame = pd.DataFrame(rows, columns=['menage', 's16bq01', 'classification', 's16bq03a'])
    frame.insert(0, 'grappe', 1)
    frame['input_group'] = np.where(frame['s16bq01'].between(11, 36), 'seed', 'mineral_fertilizer')
    frame['farm_area_ha'] = 1.0
    return frame


def _evidence(rows):
    frame = pd.DataFrame(rows, columns=['menage', 's16bq01', 'kg16c', 'rows_without_kg',
                                        'planted_ha'])
    frame.insert(0, 'grappe', 1)
    return frame.set_index(['grappe', 'menage', 's16bq01'])


CASES = [
    # menage, seed code, class, 16B number | 16C kg, parcels unanswered, planted ha | decision
    ((1, 19, 'likely_sacks', 2.), (60., 0, 1.), 'seed16c_sack'),      # groundnut: own 16C first
    ((2, 19, 'likely_sacks', 2.), None, 'groundnut78'),               # no 16C at all: the mean
    ((3, 19, 'open_ambiguous', 2.), (200., 0, 1.), 'seed16c_sack'),   # groundnut, ambiguous: 16C
    ((4, 11, 'open_ambiguous', 10.), (10., 0, 1.), 'seed16c_kg'),     # equal
    ((5, 11, 'open_ambiguous', 10.), (5., 3, 1.), 'seed16c_kg'),      # ratio 0.5, parcels missing
    ((6, 11, 'open_ambiguous', 10.), (20., 0, 1.), 'seed16c_kg'),     # ratio 2
    ((7, 11, 'open_ambiguous', 10.), (21., 0, np.nan), None),         # 2.1: neither band
    ((8, 14, 'open_ambiguous', 4.), (100., 0, 1.), 'seed16c_sack'),   # 25 kg a sack
    ((9, 14, 'open_ambiguous', 4.), (800., 0, 1.), 'seed16c_sack'),   # 200 kg a sack
    ((10, 14, 'open_ambiguous', 4.), (804., 0, 100.), None),          # 201 kg: neither band
    ((11, 14, 'open_ambiguous', 4.), (400., 1, 100.), None),          # a sack needs every parcel
    ((12, 11, 'likely_sacks', 3.), (3., 0, 1.), 'seed16c_kg'),        # 16C overrides a likely sack
    ((13, 14, 'likely_sacks', 3.), (150., 0, 1.), 'seed16c_sack'),
    ((14, 14, 'likely_sacks', 3.), (np.nan, 1, 0.5), None),           # likely sack: no area test
    ((15, 11, 'likely_kilograms', 10.), (500., 0, 1.), None),         # the classifier's kilograms
    ((16, 13, 'open_ambiguous', 30.), (np.nan, 1, 1.), 'seedarea_kg'),     # 30 kg/ha maize
    ((17, 13, 'open_ambiguous', 1.), (np.nan, 1, 1.), 'seedarea_sack'),    # 1/ha; 50 kg fits
    ((18, 13, 'open_ambiguous', 1.), (np.nan, 1, 20.), 'seedarea_sack'),   # 0.05/ha; only 100 kg fits
    ((19, 12, 'open_ambiguous', 1.), (np.nan, 1, 100.), None),             # too little even as sacks
    ((20, 13, 'open_ambiguous', 100.), (np.nan, 1, 1.), None),             # nothing fits
    ((21, 13, 'open_ambiguous', 30.), (np.nan, 1, np.nan), None),          # no planted area
    ((22, 22, 'open_ambiguous', 30.), (np.nan, 1, 1.), None),              # a crop with no band
    ((23, 15, 'open_ambiguous', 30.), None, None),                         # a crop with no 16C
    ((24, 5, 'likely_sacks', 2.), None, None),                             # fertiliser: not seed
    # 16C kilograms in neither band: unweighed, though the planted area fits kilograms.
    ((25, 13, 'open_ambiguous', 30.), (150., 0, 1.), None),
    ((26, 19, 'likely_sacks', 2.), (10., 0, 1.), None),               # groundnut too: not the mean
    ((27, 11, 'open_ambiguous', 80.), (80., 0, 1.), 'seed16c_kg'),    # kilograms, 80 per hectare
]
# Flags.  Neither band (a sack with an unanswered parcel included); kilograms
# above the ceiling (millet: 50 kg per hectare of farm).
NEITHER_CASES = {7, 10, 11, 25, 26}
OVERSIZE_CASES = {27}


def _case_frames(cases=CASES):
    uses = _uses([use for use, _, _ in cases])
    evidence = _evidence([(use[0], use[1]) + found for use, found, _ in cases if found])
    return uses, evidence


def test_seed_lines_are_decided_by_16c_then_the_mean_then_planted_area():
    uses, evidence = _case_frames()
    got = adapter.classify_seed_sack_lines(uses, evidence)
    expected = [decision for _, _, decision in CASES]
    assert [None if pd.isna(value) else value for value in got['decision']] == expected
    weights = got.loc[got['decision'].eq('seed16c_sack'), 'sack_kg'].tolist()
    assert weights == [30.0, 100.0, 25.0, 200.0, 50.0]
    assert got.loc[~got['decision'].eq('seed16c_sack').fillna(False), 'sack_kg'].isna().all()
    assert set(uses.loc[got['neither'].to_numpy(), 'menage']) == NEITHER_CASES
    assert set(uses.loc[got['oversize'].to_numpy(), 'menage']) == OVERSIZE_CASES
    # A flagged line has no decision; an oversize line is a kilogram line.
    assert got.loc[got['neither'], 'decision'].isna().all()
    assert got.loc[got['oversize'], 'decision'].eq('seed16c_kg').all()
    # A farm with no area is above any ceiling; a farm of unknown area is not.
    for area, flagged in ((0.0, OVERSIZE_CASES | {4}), (np.nan, OVERSIZE_CASES)):
        other = uses.copy()
        other.loc[other['menage'].eq(4), 'farm_area_ha'] = area
        again = adapter.classify_seed_sack_lines(other, evidence)
        assert set(other.loc[again['oversize'].to_numpy(), 'menage']) == flagged
    empty = adapter.classify_seed_sack_lines(uses.iloc[:0], evidence)
    assert empty.empty and list(empty.columns) == ['decision', 'sack_kg', 'oversize', 'neither']


@pytest.mark.parametrize('name, value, moved', [
    # Undo a rule and a case moves.
    ('GROUNDNUT_SEED_CODE', 99, {2: None}),
    ('SEED_16C_KG_RATIO', (0.9, 1.1), {5: None, 6: None}),
    ('SEED_16C_SACK_RATIO', (40.0, 100.0), {1: None, 8: None, 9: None}),
    ('SEED_RATE_BAND_KG_HA', {}, {16: None, 17: None, 18: None}),
    ('SEED_SACK_SIZES_KG', (50.0,), {18: None}),
])
def test_each_rule_moves_its_own_cases(monkeypatch, name, value, moved):
    monkeypatch.setattr(adapter, name, value)
    uses, evidence = _case_frames()
    got = adapter.classify_seed_sack_lines(uses, evidence)
    for (use, _, decision), served in zip(CASES, got['decision']):
        served = None if pd.isna(served) else served
        assert served == moved.get(use[0], decision), use


def test_the_planted_area_is_asked_only_where_16c_records_no_kilograms():
    # Case 25: 30 units of maize on 1 ha fit the band as kilograms, but 16C
    # records 150 kg (5 a unit).  Ruling of 2027-01-01: unweighed.
    uses, evidence = _case_frames()
    got = adapter.classify_seed_sack_lines(uses, evidence)
    line = uses['menage'].eq(25).to_numpy()
    assert got.loc[line, 'decision'].isna().all() and got.loc[line, 'neither'].all()
    # Without the 16C answer the same line is kilograms by planted area.
    silent = evidence.copy()
    silent.loc[(1, 25, 13), 'kg16c'] = np.nan
    again = adapter.classify_seed_sack_lines(uses, silent)
    assert again.loc[line, 'decision'].tolist() == ['seedarea_kg']
    assert not again.loc[line, 'neither'].any()


def _frame(units, quantities=None, derivation=None):
    count = len(units)
    index = pd.MultiIndex.from_arrays([
        ['2021-22'] * count, [str(n) for n in range(count)], ['Seed'] * count,
        [f'crop {n}' for n in range(count)], units], names=INDEX)
    return pd.DataFrame({
        'Quantity': quantities if quantities is not None else [2.0] * count,
        'u_native': units,
        'Derivation': pd.array(derivation if derivation is not None else [pd.NA] * count,
                               dtype='string')}, index=index)


DERIVATIONS = [
    ('derive_fertiliser_medium_sack_50kg', 'Sac moyen', 'Sac (50 kg)', MEDIUM),
    ('derive_fertiliser_small_sack_25kg', 'Sac Petit', 'Sac (25 kg)', SMALL),
    ('derive_seed_16c_kilograms', 'Sac Gros', 'Kg', C_KG),
    ('derive_seed_planted_area_kilograms', 'Sac Gros', 'Kg', AREA_KG),
    ('derive_seed_planted_area_sacks', 'Sac Gros', 'Sac Gros', AREA_SACK),
    ('derive_groundnut_seed_sack_78kg', 'Sac Gros', 'Sac (78 kg)', GROUNDNUT),
]


@pytest.mark.parametrize('function, recorded, served, key', DERIVATIONS)
def test_a_decision_changes_the_unit_and_the_key_and_nothing_else(function, recorded, served, key):
    derive = getattr(adapter, function)
    frame = _frame([recorded, recorded, 'Kg'], derivation=[pd.NA, '::plot_inputs::purchase-x', pd.NA])
    selected = np.array([True, True, False])
    out = derive(frame, selected)
    assert out.index.get_level_values('u').tolist() == [served, served, 'Kg']
    assert out['Derivation'].tolist()[0] == key
    assert set(out['Derivation'].tolist()[1].split('+')) == {key, '::plot_inputs::purchase-x'}
    assert pd.isna(out['Derivation'].iloc[2])
    for column in ('Quantity', 'u_native'):
        assert out[column].tolist() == frame[column].tolist()
    assert out.index.droplevel('u').equals(frame.index.droplevel('u'))
    # Nothing selected: nothing changes.
    same = derive(frame, np.zeros(3, dtype=bool))
    assert same.index.equals(frame.index) and same['Derivation'].isna().tolist() == [True, False, True]
    # Refused: another unit, no positive quantity, an earlier use correction,
    # a line this ruling or the large-sack ruling already decided, a repeat.
    refusals = [
        _frame(['Kg', recorded, 'Kg']),
        _frame([recorded] * 3, quantities=[0.0, 2.0, 2.0]),
        _frame([recorded] * 3, quantities=[np.nan, 2.0, 2.0]),
        _frame([recorded] * 3, derivation=['::plot_inputs::use-in-50kg-sacks', pd.NA, pd.NA]),
        _frame([recorded] * 3, derivation=[pd.NA, LARGE, pd.NA]),
        _frame([recorded] * 3, derivation=[DOUBT, pd.NA, pd.NA]),
        out.rename(index={served: recorded}, level='u') if served != recorded else out,
    ]
    for bad in refusals:
        with pytest.raises(adapter.S16b2021Error, match='conflicts with the served use'):
            derive(bad, selected)
    with pytest.raises(adapter.S16b2021Error, match='does not match'):
        derive(frame, selected[:2])


def test_a_16c_sack_carries_its_own_weight():
    frame = _frame(['Sac Gros'] * 4, quantities=[3.0, 15.0, 2.0, 1.0])
    selected = np.array([True, True, True, False])
    out = adapter.derive_seed_sack_weighed_by_16c(frame, selected, [500 / 3, 500 / 15, 37.5])
    assert out.index.get_level_values('u').tolist() == [
        'Sac (166.67 kg)', 'Sac (33.33 kg)', 'Sac (37.5 kg)', 'Sac Gros']
    assert out['Derivation'].tolist()[:3] == [C_SACK] * 3 and pd.isna(out['Derivation'].iloc[3])
    assert out['Quantity'].tolist() == [3.0, 15.0, 2.0, 1.0]
    for weights in ([50.0, 50.0], [50.0, np.nan, 50.0], [50.0, 0.0, 50.0]):
        with pytest.raises(adapter.S16b2021Error, match='does not match its weights'):
            adapter.derive_seed_sack_weighed_by_16c(frame, selected, weights)
    # Ruling of 2027-01-01: the card's medium and small sacks too.
    for recorded in ('Sac moyen', 'Sac Petit'):
        card = _frame([recorded, recorded, 'Sac Gros'])
        out = adapter.derive_seed_sack_weighed_by_16c(
            card, np.array([True, True, False]), [47.6, 25.0], recorded_unit=recorded)
        assert out.index.get_level_values('u').tolist() == ['Sac (47.6 kg)', 'Sac (25 kg)', 'Sac Gros']
        assert out['u_native'].tolist() == [recorded, recorded, 'Sac Gros']
        with pytest.raises(adapter.S16b2021Error, match='conflicts with the served use'):
            adapter.derive_seed_sack_weighed_by_16c(card, np.array([True, True, False]), [47.6, 25.0])
    with pytest.raises(adapter.S16b2021Error, match='not a sack'):
        adapter.derive_seed_sack_weighed_by_16c(frame, selected, [50.0] * 3, recorded_unit='Kg')


def test_flags_add_a_key_and_change_nothing_served():
    frame = _frame(['Kg', 'Sac Gros', 'Sac Gros'], derivation=[C_KG, pd.NA, AREA_SACK])
    frame['u_native'] = 'Sac Gros'
    over = adapter.derive_seed_16c_kilograms_above_ceiling(frame, np.array([True, False, False]))
    assert set(over['Derivation'].iloc[0].split('+')) == {C_KG, OVER}
    assert over.index.equals(frame.index) and over['Quantity'].equals(frame['Quantity'])
    # Only a 16C kilogram line can be above the ceiling; no line twice.
    for selected in ([False, True, False], [True, True, False]):
        with pytest.raises(adapter.S16b2021Error, match='conflicts with the served use'):
            adapter.derive_seed_16c_kilograms_above_ceiling(frame, np.array(selected))
    with pytest.raises(adapter.S16b2021Error, match='conflicts with the served use'):
        adapter.derive_seed_16c_kilograms_above_ceiling(over, np.array([True, False, False]))
    neither = adapter.derive_seed_16c_fits_neither(frame, np.array([False, True, False]))
    assert neither['Derivation'].tolist()[1] == NEITHER
    assert neither.index.equals(frame.index) and neither['Quantity'].equals(frame['Quantity'])
    # A line that was given a weight cannot also fit neither reading.
    with pytest.raises(adapter.S16b2021Error, match='given a weight'):
        adapter.derive_seed_16c_fits_neither(frame, np.array([True, False, False]))
    moved = _frame(['Kg'])
    moved['u_native'] = ['Sac moyen']
    with pytest.raises(adapter.S16b2021Error, match='off use code 2'):
        adapter.derive_seed_16c_fits_neither(moved, np.array([True]))


def _card_raw(rows):
    raw = pd.DataFrame(rows, columns=['menage', 's16bq01', 's16bq03a', 's16bq07a', 's16bq09a',
                                      's16bq09b', 's16bq09c'])
    raw.insert(0, 'grappe', 1)
    raw['s16bq02'] = 1
    return raw


def test_the_guard_on_the_cards_sacks_has_a_purchase_rule_and_a_rate_rule():
    rows = [(n, 6, 10.0, np.nan, 500.0, 2, 120000.0) for n in range(1, 7)]   # DAP at 240 a kg
    rows += [
        (7, 6, 50.0, np.nan, 50.0, 2, 10000.0),      # 50 used, 50 Kg at 200: kilograms
        (8, 6, 6.0, np.nan, 6.0, 2, 48000.0),        # 6 for 48,000: priced per sack
        (9, 6, 50.0, np.nan, 50.0, 3, 10000.0),      # bought in tonnes: silent
        (10, 6, 50.0, np.nan, 40.0, 2, 8000.0),      # another number
        (11, 6, 20.0, np.nan, np.nan, np.nan, np.nan),   # no purchase: 1,000 kg/ha on 1 ha
        (12, 6, 20.0, 5.0, np.nan, np.nan, np.nan),      # a gift votes: no rate rule
        (13, 6, 12.0, np.nan, np.nan, np.nan, np.nan),   # 600 kg/ha: at the ceiling, not above
        (14, 6, 20.0, np.nan, np.nan, np.nan, np.nan),   # no farm area
    ]
    raw = _card_raw(rows)
    raw['s16bq03b'] = 3
    parcels = pd.DataFrame({'grappe': 1, 'menage': list(range(1, 14)), 's16aq09a': 1.0,
                            's16aq09b': 1, 's16aq47': np.nan})
    by_purchase, by_rate = adapter.card_sack_doubt(raw, parcels)
    assert raw.loc[by_purchase, 'menage'].tolist() == [7]
    assert raw.loc[by_rate, 'menage'].tolist() == [11]
    # A small sack is 25 kg: 20 of them are 500 kg/ha, under the ceiling.
    small = raw.assign(s16bq03b=4)
    assert not adapter.card_sack_doubt(small, parcels)[1].any()
    # An unapplied line is never doubted.
    raw.loc[raw['menage'].isin([7, 11]), 's16bq02'] = 2
    by_purchase, by_rate = adapter.card_sack_doubt(raw, parcels)
    assert not by_purchase.any() and not by_rate.any()


def test_every_sized_sack_label_is_one_the_transforms_read():
    # The unit-sentinel sweep sees the two fixed labels; it cannot see a
    # computed one.  Every label sack_unit can write states its kilograms.
    for weight in (25.0, 26.67, 35.71, 52.86, 100.0, 166.67, 200.0):
        label = adapter.sack_unit(weight)
        assert re.fullmatch(r'Sac \([0-9.]+ kg\)', label)
        assert transformations._parse_explicit_metric(label) == pytest.approx(weight)


def test_seed_kg_reads_each_served_unit():
    units = ['Kg', 'Sac (78 kg)', 'Sac (37.5 kg)', 'Sac (166.67 kg)', 'Sac Gros']
    frame = _frame(units, quantities=[7.0, 2.0, 2.0, 3.0, 5.0])
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        seed = transformations.seed_kg(frame)['Seed_kg']
    # One household per line.  `Sac Gros` has no weight and no row.
    assert seed.droplevel('t').to_dict() == pytest.approx(
        {'0': 7.0, '1': 156.0, '2': 75.0, '3': 500.01})


def _decisions(monkeypatch, raw, uses=None):
    """Run the decision step on an invented file, accepting its digest."""
    uses = pd.DataFrame(columns=['record_1based']) if uses is None else uses
    with pytest.raises(adapter.S16b2021Error, match='review the changed 16B sack decisions') as caught:
        adapter._input_sack_decisions(raw, PARCELS_16A, CROPS_16C, uses, None)
    monkeypatch.setattr(adapter, '_SACK_DECISION_DIGEST',
                        re.search(r'digest ([0-9a-f]{64})', str(caught.value)).group(1))
    return adapter._input_sack_decisions(raw, PARCELS_16A, CROPS_16C, uses, None)


# Section 16C for the invented file below: groundnut seed (crop 10) for
# households 6, 13 and 14; a parcel each.
CROPS_16C = _crops([
    (1, 6, 1, 1, 10, 1, np.nan, 200., 2),     # 200 kg for 4 medium sacks: 50 kg a sack
    (1, 13, 1, 1, 10, 1, np.nan, 4., 2),      # 4 kg for 4 small sacks: the kilogram band
    (1, 14, 1, 1, 10, 1, np.nan, 200., 2),    # a sack weight, but round 1
    (1, 15, 1, 1, 10, 1, np.nan, 60., 2),     # 15 kg a sack: neither band
    (1, 16, 1, 1, 10, 1, np.nan, 100., 2),    # 100 kg for 4 small sacks: 25 kg a sack
])
PARCELS_16A = _parcels([(1, n, 1, 1, 1.0, 1, np.nan) for n in (6, 13, 14, 15, 16)])


def test_seed_in_a_small_sack_is_weighed_by_16c_like_a_medium_one(monkeypatch):
    raw = pd.DataFrame({'grappe': 1, 'menage': [16, 6, 16], 'vague': [2, 2, 2],
                        's16bq01': [19, 19, 5], 's16bq02': 1, 's16bq03a': 4.0,
                        's16bq03b': [4, 3, 4]})
    marks, weight, _ = _decisions(monkeypatch, raw)
    small = adapter._SACK_DECISIONS.index('seed16c_sack_small') + 1
    medium = adapter._SACK_DECISIONS.index('seed16c_sack_medium') + 1
    assert marks.tolist() == [small, medium, 2]           # the third is NPK: 25 kg stated
    assert weight.dropna().to_dict() == {1: 25.0, 2: 50.0}
    assert adapter._SEED_16C_SACK_UNITS['seed16c_sack_small'] == 'Sac Petit'


def test_medium_and_small_sacks_are_mineral_fertiliser_on_the_ten_unit_card(monkeypatch):
    rows = [
        # vague, input, used, quantity, unit
        (2, 3, 1, 4.0, 3),      # 1: urea, medium sack
        (2, 5, 1, 2.0, 4),      # 2: NPK, small sack
        (1, 3, 1, 1.0, 3),      # 3: round 1, code 3 is a tonne
        (1, 5, 1, 1.0, 4),      # 4: round 1, code 4 is a litre
        (2, 1, 1, 4.0, 3),      # 5: manure
        (2, 19, 1, 4.0, 3),     # 6: seed
        (2, 3, 1, 0.0, 3),      # 7: no positive quantity
        (2, 3, 1, np.nan, 4),   # 8
        (2, 3, 2, 4.0, 3),      # 9: not used
        (2, 6, 1, 4.0, 2),      # 10: the large sack is the classifier's
        (2, 6, 1, 4.0, 4),      # 11: DAP, small sack
        (2, 4, 1, 4.0, 3),      # 12: phosphate, medium sack
        (2, 19, 1, 4.0, 4),     # 13: seed, small sack; 16C says kilograms: not read so
        (1, 19, 1, 4.0, 3),     # 14: seed on code 3 in round 1
        (2, 19, 1, 4.0, 3),     # 15: seed, medium sack; 16C in neither band
    ]
    raw = pd.DataFrame(rows, columns=['vague', 's16bq01', 's16bq02', 's16bq03a', 's16bq03b'])
    raw.insert(0, 'menage', range(1, len(raw) + 1))
    raw.insert(0, 'grappe', 1)
    marks, weight, flags = _decisions(monkeypatch, raw)
    assert marks.index.tolist() == list(range(1, 16))
    # Line 6: seed in a medium sack, weighed by its own 16C kilograms.
    assert adapter._SACK_DECISIONS.index('seed16c_sack_medium') + 1 == 8
    assert marks.tolist() == [1, 2, 0, 0, 0, 8, 0, 0, 0, 0, 2, 1, 0, 0, 0]
    assert adapter._SACK_DECISIONS[:2] == ('medium50', 'small25')
    assert weight.dropna().to_dict() == {6: 50.0}
    assert set(flags) == {'seed16c_oversize', 'seed16c_neither'}
    assert not any(flag.any() for flag in flags.values())
    # The pinned digest covers the members: another line in, and the build stops.
    more = raw.copy()
    more.loc[2, 'vague'] = 2
    with pytest.raises(adapter.S16b2021Error, match='review the changed 16B sack decisions'):
        adapter._input_sack_decisions(more, PARCELS_16A, CROPS_16C,
                                      pd.DataFrame(columns=['record_1based']), None)
    # Undo the round gate and the tonne and the litre are read as sacks.
    monkeypatch.setattr(adapter, 'SACK_CARD_VAGUE', 1)
    marks, weight, _ = _decisions(monkeypatch, raw)
    assert marks.tolist() == [0, 0, 1, 2] + [0] * 9 + [8, 0]
    assert weight.dropna().to_dict() == {14: 50.0}


def test_the_ruling_is_applied_in_one_pass_and_needs_section_16c():
    import inspect

    source = inspect.getsource(adapter.derive_sac_gros)
    assert 'crops=None' in source and '_apply_sack_ruling(out, aligned)' in source
    applied = inspect.getsource(adapter._apply_sack_ruling)
    for function, *_ in DERIVATIONS:
        assert function + '(' in applied
    for function in ('derive_seed_sack_weighed_by_16c', 'derive_sack_probable_kilograms',
                     'derive_seed_16c_kilograms_above_ceiling', 'derive_seed_16c_fits_neither',
                     'kilogram_priced_equal_purchase'):
        assert function + '(' in applied
    decided = inspect.getsource(adapter._sac_gros_decisions)
    assert 'card_sack_doubt(raw, parcels)' in decided
    assert "decisions['medium50'] &= ~decisions['card_sack_doubt']" in decided
    assert "decisions['small25'] &= ~decisions['card_sack_doubt']" in decided
    assert "decisions['card_sack_doubt'] = carded & (by_purchase | by_rate)[selected]" in decided
    assert "decisions['card_sack_doubt_purchase'] = carded & by_purchase[selected]" in decided
    # 2018-19: the guard runs before the 50 kg statement (nothing else offline
    # covers that wave's script).
    early = (countries_root() / 'Senegal' / '2018-19' / '_' / 'plot_inputs.py').read_text()
    assert "doubt = sacks & kilogram_priced_equal_purchase(df, srcn['s16bq01'])" in early
    assert "derive_sack_probable_kilograms(df, doubt, recorded_unit='Sac')" in early
    assert "derive_fertiliser_sack_50kg(df, sacks & ~doubt, recorded_unit='Sac')" in early
    wave = (countries_root() / 'Senegal' / '2021-22' / '_' / 'plot_inputs.py').read_text()
    assert "s16c_me_sen2021.dta" in wave and 'derive_sac_gros(frame, original, s16a, s16c)' in wave


# ---------------------------------------------------------------------------
# The released files
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def served():
    country = ll.Country('Senegal')
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        frame = country.plot_inputs()
        nitrogen = transformations.nitrogen_kg(frame)
        seed = transformations.seed_kg(frame)
    return country, frame, nitrogen, seed


@pytest.fixture(scope='module')
def released():
    base = countries_root() / 'Senegal' / '2021-22' / 'Data'
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return tuple(get_dataframe(str(base / f's16{section}_me_sen2021.dta'),
                                   convert_categoricals=False) for section in 'bac')


def _late(frame):
    flat = frame.reset_index()
    return flat.loc[flat['t'].eq('2021-22')].reset_index(drop=True)


def _has(flat, key):
    return flat['Derivation'].str.contains(key, regex=False, na=False)


@pytest.mark.requires_s3
class TestReleasedFiles:
    def test_rows_by_rule(self, served):
        _, frame, _, _ = served
        flat = frame.reset_index()
        assert not flat.loc[flat['t'].eq('2018-19'), 'Derivation'].str.contains(
            '|'.join(key.rsplit('::', 1)[1] for key in {**ROWS, **FLAGS}), na=False).any()
        late = _late(frame)
        assert {key: int(_has(late, key).sum()) for key in ROWS} == ROWS
        assert {key: int(_has(late, key).sum()) for key in FLAGS} == FLAGS
        # No line carries two decisions on its unit: the seven rules, the 127
        # large sacks and the 4 probable-kilogram lines of this wave.
        decided = sum(_has(late, key).astype(int) for key in adapter._UNIT_DECISION_KEYS)
        assert decided.max() == 1 and int(decided.sum()) == sum(ROWS.values()) + 127 + 4
        sacks = late.loc[late['u_native'].isin(['Sac Gros', 'Sac moyen', 'Sac Petit'])]
        assert sacks.groupby('u_native').size().to_dict() == {
            'Sac Gros': 5487, 'Sac moyen': 592, 'Sac Petit': 333}
        got = sacks.groupby(['u_native', 'u']).size()
        fixed = {
            ('Sac Gros', 'Kg'): 4998, ('Sac Gros', 'Sac Gros'): 302,
            ('Sac Gros', 'Sac (50 kg)'): 144, ('Sac Gros', 'Sac (78 kg)'): 1,
            ('Sac moyen', 'Sac (50 kg)'): 436, ('Sac moyen', 'Sac moyen'): 134,
            ('Sac Petit', 'Sac (25 kg)'): 19, ('Sac Petit', 'Sac Petit'): 312}
        assert {pair: int(got[pair]) for pair in fixed} == fixed
        # Every other label is a 16C weight.
        rest = sacks.loc[~pd.MultiIndex.from_frame(sacks[['u_native', 'u']]).isin(list(fixed))]
        assert len(rest) == 66 and _has(rest, C_SACK).all()

    def test_units_served_by_each_rule(self, served):
        _, frame, _, _ = served
        late = _late(frame)
        units = {key: late.loc[_has(late, key), 'u'].value_counts().to_dict() for key in ROWS}
        assert units[MEDIUM] == {'Sac (50 kg)': 391} and units[SMALL] == {'Sac (25 kg)': 10}
        assert units[C_KG] == {'Kg': 360} and units[AREA_KG] == {'Kg': 11}
        assert units[AREA_SACK] == {'Sac Gros': 3} and units[GROUNDNUT] == {'Sac (78 kg)': 1}
        weighed = late.loc[_has(late, C_SACK)]
        assert weighed['u_native'].value_counts().to_dict() == {
            'Sac moyen': 67, 'Sac Gros': 59, 'Sac Petit': 11}
        assert weighed.loc[weighed['u_native'].eq('Sac Gros'), 'u'].value_counts().to_dict() == {
            'Sac (100 kg)': 22, 'Sac (50 kg)': 17, 'Sac (60 kg)': 4, 'Sac (25 kg)': 3,
            'Sac (37.5 kg)': 2, 'Sac (200 kg)': 2, 'Sac (166.67 kg)': 1, 'Sac (33.33 kg)': 1,
            'Sac (75 kg)': 1, 'Sac (56 kg)': 1, 'Sac (65 kg)': 1, 'Sac (26 kg)': 1,
            'Sac (70 kg)': 1, 'Sac (36 kg)': 1, 'Sac (160 kg)': 1}
        assert weighed.loc[weighed['u_native'].eq('Sac Petit'), 'u'].value_counts().to_dict() == {
            'Sac (25 kg)': 9, 'Sac (50 kg)': 1, 'Sac (30 kg)': 1}
        medium = weighed.loc[weighed['u_native'].eq('Sac moyen'), 'u'].value_counts()
        assert (len(medium), int(medium['Sac (50 kg)']), int(medium['Sac (25 kg)']),
                int(medium['Sac (100 kg)'])) == (18, 45, 3, 3)
        # Every sized label states kilograms the transforms read.
        labels = sorted(set(late.loc[late['u'].str.startswith('Sac ('), 'u']))
        assert len(labels) == 30
        for label in labels:
            assert transformations._parse_explicit_metric(label) > 0
        # `Sac (50 kg)` and `Sac (25 kg)` are several rules' labels: select
        # rows by key, never by label.
        fifty = late.loc[late['u'].eq('Sac (50 kg)')]
        assert {key.rsplit('::', 1)[1]: int(_has(fifty, key).sum())
                for key in (LARGE, MEDIUM, C_SACK)} == {
            'fertiliser-sack-stated-50kg': 127, 'fertiliser-medium-sack-stated-50kg': 391,
            'seed-sack-weighed-by-16c': 63} and len(fifty) == 581
        quarter = late.loc[late['u'].eq('Sac (25 kg)')]
        assert (len(quarter), int(_has(quarter, SMALL).sum()), int(_has(quarter, C_SACK).sum())) == (
            25, 10, 15)
        inputs = {key: late.loc[_has(late, key), 'input'].value_counts().to_dict()
                  for key in (MEDIUM, SMALL)}
        assert inputs[MEDIUM] == {'NPK': 200, 'Urea': 162, 'Phosphate': 6,
                                  'DAP et autres engrais inorganiques': 23}
        assert inputs[SMALL] == {'Urea': 4, 'NPK': 4, 'DAP et autres engrais inorganiques': 2}
        for key in (C_KG, C_SACK, AREA_KG, AREA_SACK, GROUNDNUT, OVER, NEITHER):
            assert late.loc[_has(late, key), 'input'].eq('Seed').all()
        assert late.loc[_has(late, GROUNDNUT), ['i', 'crop', 'Quantity']].to_numpy().tolist() == [
            ['509006', 'Arachide', 3.5]]
        assert late.loc[_has(late, AREA_SACK), 'crop'].value_counts().to_dict() == {
            'Arachide': 2, 'Maïs': 1}

    def test_quantity_and_the_recorded_unit_are_the_answers(self, served, released):
        _, frame, _, _ = served
        late = _late(frame)
        raw = released[0]
        answers = raw.loc[raw['s16bq02'].eq(1)].set_index(['grappe', 'menage', 's16bq01'])
        keys = pd.MultiIndex.from_frame(late[['grappe', 'menage', 's16bq01']])
        assert keys.is_unique and answers.index.is_unique
        filed = answers.reindex(keys)
        ruled = np.zeros(len(late), dtype=bool)
        for key in list(ROWS) + list(FLAGS) + [DOUBT]:
            ruled |= _has(late, key).to_numpy()
        assert ruled.sum() == 913 + 32 + 4          # the 28 oversize lines are 16C kilograms
        assert np.array_equal(late.loc[ruled, 'Quantity'].to_numpy(dtype=float),
                              filed.loc[ruled, 's16bq03a'].to_numpy(dtype=float))
        assert late.loc[ruled, 'u_native'].tolist() == filed.loc[ruled, 's16bq03b'].map(
            adapter.USED_UNITS).tolist()
        assert late.loc[ruled, 'u_native'].value_counts().to_dict() == {
            'Sac Gros': 434 + 32 + 2, 'Sac moyen': 458 + 2, 'Sac Petit': 21}
        # Units of each rule: sacks or kilograms as recorded.
        totals = {key.rsplit('::', 1)[1]: float(late.loc[_has(late, key), 'Quantity'].sum())
                  for key in {**ROWS, **FLAGS}}
        assert totals == pytest.approx({
            'fertiliser-medium-sack-stated-50kg': 1981.5, 'fertiliser-small-sack-stated-25kg': 28.0,
            'seed-read-as-kilogram-by-16c': 4769.55, 'seed-sack-weighed-by-16c': 416.7,
            'seed-read-as-kilogram-by-planted-area': 181.0,
            'seed-sack-by-planted-area-unweighed': 14.0, 'groundnut-seed-sack-mean-78kg': 3.5,
            'seed-16c-kilograms-above-rate-ceiling': 2089.0,
            'seed-16c-fits-neither-reading': 3397.5})
        weighed = late.loc[_has(late, C_SACK)]
        assert weighed.groupby('u_native')['Quantity'].sum().to_dict() == pytest.approx({
            'Sac Gros': 224.5, 'Sac moyen': 160.2, 'Sac Petit': 32.0})
        kilograms = weighed['Quantity'] * weighed['u'].map(transformations._parse_explicit_metric)
        assert kilograms.groupby(weighed['u_native']).sum().to_dict() == pytest.approx({
            'Sac Gros': 17040.96, 'Sac moyen': 7622.07, 'Sac Petit': 1310.0}, abs=0.01)

    def test_nitrogen_and_seed_totals(self, served):
        _, frame, nitrogen, seed = served
        # Before the ruling of 2026-12-31 (guard applied): nitrogen 121,590.49
        # and 61,464.84 kg for 1,318 and 853 households; seed 381,719.10 and
        # 300,673.39 kg for 2,430 and 2,212.  After it: 88,040.34 kg (1,129) and
        # 322,069.90 kg (2,274).  2018-19 does not move.
        n = nitrogen['Nitrogen_kg'].groupby(level='t').agg(['size', 'sum'])
        assert n['size'].to_dict() == {'2018-19': 1318, '2021-22': 1129}
        assert n['sum'].to_dict() == pytest.approx({'2018-19': 121590.49, '2021-22': 87140.34},
                                                   abs=0.02)
        s = seed['Seed_kg'].groupby(level='t').agg(['size', 'sum'])
        assert s['size'].to_dict() == {'2018-19': 2430, '2021-22': 2302}
        assert s['sum'].to_dict() == pytest.approx({'2018-19': 381719.10, '2021-22': 331869.97},
                                                   abs=0.02)
        # The changes, by rule.  Medium sacks: 600 urea, 1,316.5 NPK, 54 DAP
        # (and 11 of phosphate, which has no nitrogen).  Small: 11, 15 and 2.
        # The two guarded lines would have been 100 sacks of DAP, 900 kg.
        assert 50 * (600 * .46 + 1316.5 * .17 + 54 * .18) + 25 * (11 * .46 + 15 * .17 + 2 * .18) == (
            pytest.approx(87140.34 - 61464.84))
        assert 100 * 50 * .18 == pytest.approx(88040.34 - 87140.34)
        # Seed: 16C kilograms, 16C sacks (large, medium, small), planted area,
        # and one groundnut line at 78 kg.
        assert 4769.55 + 17040.96 + 7622.07 + 1310.0 + 181.0 + 3.5 * 78 == pytest.approx(
            331869.97 - 300673.39)
        record = nitrogen.attrs['nitrogen_partial_plots']
        assert (record['lines'], record['lines_used'], record['plots_served'],
                record['plots_partial'], record['plots_none']) == (7011, 3587, 2447, 1245, 1490)
        late = record['by_wave']['2021-22']
        assert (late['plots_partial'], late['plots_none'],
                late['lines_omitted']['no_unit_factor']) == (598, 766, 59)
        record = seed.attrs['seed_partial_plots']
        assert (record['lines'], record['lines_used'], record['plots_served'],
                record['plots_partial'], record['plots_none']) == (10174, 9647, 4732, 293, 135)
        late = record['by_wave']['2021-22']
        assert (late['plots_partial'], late['plots_none'],
                late['lines_omitted']['no_unit_factor']) == (166, 66, 281)

    def test_what_is_still_without_a_weight_is_counted(self, served):
        _, frame, _, _ = served
        late = _late(frame)
        seed = late['input'].eq('Seed')
        left = late.loc[late['u'].eq('Sac Gros')]
        assert len(left) == 302 and int(left['input'].eq('Seed').sum()) == 100
        positive = left.loc[left['input'].eq('Seed') & left['Quantity'].gt(0)]
        # 32 whose 16C kilograms fit neither reading, 3 the planted area calls
        # sacks, 5 likely sacks with no 16C answer, 50 nothing settles.
        assert len(positive) == 90
        assert (int(_has(positive, NEITHER).sum()), int(_has(positive, AREA_SACK).sum())) == (32, 3)
        assert int(positive['Derivation'].isna().sum()) == 55
        # Seed in medium and small sacks that 16C does not weigh.
        assert int((seed & late['u'].eq('Sac moyen')).sum()) == 22
        assert int((seed & late['u'].eq('Sac Petit')).sum()) == 13
        # The probable-kilogram lines of the guard keep the card's unit.
        doubt = late.loc[_has(late, DOUBT)]
        assert doubt[['i', 'u', 'u_native']].to_numpy().tolist() == [
            ['188001', 'Sac moyen', 'Sac moyen'], ['192011', 'Sac moyen', 'Sac moyen'],
            ['468011', 'Sac Gros', 'Sac Gros'], ['470012', 'Sac Gros', 'Sac Gros']]

    def test_the_mineral_sack_evidence_re_measured(self, released):
        raw = released[0]
        amount = pd.to_numeric(raw['s16bq03a'], errors='coerce')
        mineral = (raw['s16bq02'].eq(1) & raw['s16bq01'].isin(adapter.MINERAL_FERTILISER_CODES)
                   & amount.gt(0))
        bought = pd.to_numeric(raw['s16bq09a'], errors='coerce')
        for code, lines, late_round, in_kg, weight, at_weight in ((3, 395, 393, 308, 50, 264),
                                                                    (4, 20, 10, 7, 25, 7)):
            on_code = mineral & raw['s16bq03b'].eq(code)
            card = on_code & raw['vague'].eq(2)
            assert (int(on_code.sum()), int(card.sum())) == (lines, late_round)
            kg = card & raw['s16bq09b'].eq(2) & bought.gt(0)
            per_sack = (bought / amount)[kg]
            assert (int(kg.sum()), int(per_sack.eq(weight).sum())) == (in_kg, at_weight)
            assert per_sack.median() == weight
        # Every use on codes 6 to 10 is in round 2: that round saw the ten-unit card.
        assert raw.loc[raw['s16bq03b'].between(6, 10), 'vague'].value_counts().to_dict() == {2: 832}

    def test_the_guard_on_medium_and_small_sacks(self, served, released):
        # Ruling of 2027-01-01.  Of the 403 medium and small sacks of mineral
        # fertiliser, the purchase rule names two and the rate rule none.
        raw, parcels, _ = released
        amount = pd.to_numeric(raw['s16bq03a'], errors='coerce')
        card = (raw['s16bq02'].eq(1) & raw['vague'].eq(2) & amount.gt(0)
                & raw['s16bq01'].isin(adapter.MINERAL_FERTILISER_CODES)
                & raw['s16bq03b'].isin([3, 4])).to_numpy()
        by_purchase, by_rate = adapter.card_sack_doubt(raw, parcels)
        assert (int(card.sum()), int((by_purchase & card).sum()), int((by_rate & card).sum())) == (
            403, 2, 0)
        assert raw.loc[by_purchase & card, ['grappe', 'menage', 's16bq01', 's16bq03a', 's16bq03b',
                                            's16bq09a', 's16bq09c']].to_numpy().tolist() == [
            [188, 1, 6, 50, 3, 50, 30000], [192, 11, 6, 50, 3, 50, 10000]]
        # Served: the card's unit, no weight, the guard's key and not the 50 kg key.
        _, frame, nitrogen, _ = served
        late = _late(frame)
        doubt = late.loc[_has(late, DOUBT) & late['u_native'].eq('Sac moyen')]
        assert doubt[['i', 'input', 'u', 'Quantity', 'Quantity_purchased', 'Unit_purchased',
                      'Value_purchased']].to_numpy().tolist() == [
            ['188001', 'DAP et autres engrais inorganiques', 'Sac moyen', 50.0, 50.0, 'Kg', 30000.0],
            ['192011', 'DAP et autres engrais inorganiques', 'Sac moyen', 50.0, 50.0, 'Kg', 10000.0]]
        assert not _has(doubt, MEDIUM).any()
        # The rule on the served lines: it names these two and no stated line.
        rule = adapter.kilogram_priced_equal_purchase(late, late['s16bq01'])
        stated = (_has(late, MEDIUM) | _has(late, SMALL)).to_numpy()
        assert not (rule & stated).any()
        assert late.loc[rule & _has(late, DOUBT).to_numpy(), 'i'].tolist() == ['188001', '192011']

    def test_the_seed_evidence_re_measured(self, released, monkeypatch):
        raw, parcels, crops = released
        uses = aud.classify_sac_gros_lines(raw, parcels)
        seed = uses.loc[uses['input_group'].eq('seed')]
        assert seed['classification'].value_counts().to_dict() == {
            'likely_kilograms': 3393, 'open_ambiguous': 491, 'likely_sacks': 30}
        evidence = adapter.seed_evidence_16c(crops, parcels)
        got = adapter.classify_seed_sack_lines(uses, evidence)
        on_seed = uses['input_group'].eq('seed')
        assert not got.loc[~on_seed, 'decision'].notna().any()
        assert not got.loc[~on_seed, ['oversize', 'neither']].any().any()
        table = pd.crosstab(uses.loc[on_seed, 'classification'],
                            got.loc[on_seed, 'decision'].fillna('open'))
        # Ambiguous: 16C settles 395; of the other 96, 32 have 16C kilograms in
        # neither band (flagged, unweighed) and 64 have none, where the planted
        # area calls 11 kilograms and 3 sacks.
        assert table.loc['open_ambiguous'].to_dict() == {
            'groundnut78': 0, 'open': 82, 'seed16c_kg': 356, 'seed16c_sack': 39,
            'seedarea_kg': 11, 'seedarea_sack': 3}
        assert table.loc['likely_sacks'].loc[lambda s: s > 0].to_dict() == {
            'groundnut78': 1, 'open': 5, 'seed16c_kg': 4, 'seed16c_sack': 20}
        assert not got.loc[uses['classification'].eq('likely_kilograms'), 'decision'].notna().any()
        assert (int(got['oversize'].sum()), int(got['neither'].sum())) == (28, 32)
        assert uses.loc[got['neither'], 'classification'].eq('open_ambiguous').all()
        keys = pd.MultiIndex.from_arrays([uses['grappe'], uses['menage'],
                                          uses['s16bq01'].astype('int64')])
        kg16c = pd.Series(evidence.reindex(keys)['kg16c'].to_numpy(), index=uses.index)
        assert uses.loc[got['neither'], 's16bq03a'].sum() == 3397.5
        assert kg16c[got['neither']].sum() == pytest.approx(1384.52)
        assert uses.loc[got['oversize'], 's16bq03a'].sum() == 2089.0
        # The 16 groundnut likely sacks: kilograms bought per sack used.  16C
        # weighs 15 (4,585 kg for 47 sacks); the mean is for the one it does not.
        nuts = uses.loc[uses['classification'].eq('likely_sacks') & uses['s16bq01'].eq(19)]
        per_sack = nuts['s16bq09a'] / nuts['s16bq03a']
        assert per_sack.round(2).value_counts().to_dict() == {
            100.0: 10, 50.0: 1, 37.5: 1, 65.0: 1, 25.0: 1, 60.0: 2}
        assert got.loc[nuts.index, 'decision'].value_counts().to_dict() == {
            'seed16c_sack': 15, 'groundnut78': 1}
        weighed = nuts.loc[got.loc[nuts.index, 'decision'].eq('seed16c_sack')]
        assert (weighed['s16bq03a'].sum(), kg16c[weighed.index].sum()) == (47.0, 4585.0)
        # Seed in the card's medium and small sacks, round 2.
        card = adapter.classify_seed_card_sacks(raw, evidence)
        chosen = raw.loc[card.notna()]
        assert np.allclose(chosen.groupby('s16bq03b')['s16bq03a'].agg(['size', 'sum']).to_numpy(),
                           [[67, 160.2], [11, 32.0]])
        assert chosen['vague'].eq(2).all() and chosen['s16bq01'].ge(11).all()
        assert (card * pd.to_numeric(raw['s16bq03a'])).groupby(raw['s16bq03b']).sum().loc[
            [3, 4]].tolist() == pytest.approx([7622.07, 1310.0], abs=0.01)
        # The planted-area bands are a choice.  Kilograms and sacks called on
        # the 64 ambiguous lines without 16C kilograms, as the bands move.
        bands = dict(adapter.SEED_RATE_BAND_KG_HA)
        for low, high, expected in ((1, 1, (11, 3)), (.5, .5, (18, 2)), (2, 2, (5, 10)),
                                    (.5, 2, (16, 6))):
            monkeypatch.setattr(adapter, 'SEED_RATE_BAND_KG_HA',
                                {code: (a * low, b * high) for code, (a, b) in bands.items()})
            moved = adapter.classify_seed_sack_lines(uses, evidence)['decision']
            assert (int(moved.eq('seedarea_kg').sum()), int(moved.eq('seedarea_sack').sum())) == expected

    def test_each_rule_replays_from_the_filed_answers(self, served):
        country, frame, _, _ = served
        late = _late(frame)
        codes = {MEDIUM: {3}, SMALL: {4}, C_SACK: {2, 3, 4}}
        for key, rows in {**ROWS, **FLAGS}.items():
            replay = country.derivation_inputs(key)
            assert len(replay) == rows and replay.index.is_unique
            keys = late.loc[_has(late, key)].set_index(['t', 'i', 'input', 'crop', 'u']).index
            assert set(replay.index) == set(keys)
            assert set(replay['s16bq03b']) == codes.get(key, {2})
        replay = country.derivation_inputs(GROUNDNUT)
        assert replay.reset_index()[['i', 'u', 's16bq03a', 's16bq09a', 'sack_kg_from_purchases',
                                     'sack_kg_from_prices', 'sack_kg_served']].to_numpy().tolist() == [
            ['509006', 'Sac (78 kg)', 3.5, 350.0, 100.0, 56.0, 78.0]]
        assert replay['kg_16c'].isna().all()
        weighed = country.derivation_inputs(C_SACK)
        assert (weighed['kg_16c'] / weighed['s16bq03a']).round(2).tolist() == (
            weighed['sack_kg_served'].tolist())
        by_code = weighed.groupby('s16bq03b')[['s16bq03a', 'kg_16c']].sum()
        assert np.allclose(by_code.to_numpy(),
                           [[224.5, 17041.0], [160.2, 7622.0], [32.0, 1310.0]])
        kilograms = country.derivation_inputs(C_KG)
        assert kilograms['s16bq03a'].sum() == pytest.approx(4769.55)
        assert kilograms['kg_16c'].sum() == pytest.approx(4761.25)
        # The 16B number is served.  16C differs on 47 lines, 271.7 kg gross.
        assert int(kilograms['kg_16c'].eq(kilograms['s16bq03a']).sum()) == 313
        assert (kilograms['kg_16c'] - kilograms['s16bq03a']).abs().sum() == pytest.approx(271.7)
        neither = country.derivation_inputs(NEITHER)
        assert neither['s16bq03a'].sum() == 3397.5
        assert neither['kg_16c'].sum() == pytest.approx(1384.52)
        over = country.derivation_inputs(OVER)
        assert over['s16bq03a'].sum() == 2089.0 and set(over.index) <= set(kilograms.index)
        # The guard: five lines, the two medium sacks with their parcel areas.
        guard = country.derivation_inputs(DOUBT)
        assert guard.reset_index()[['t', 'i', 'u', 's16bq03a']].to_numpy().tolist() == [
            ['2018-19', '486004', 'Sac', 50.0], ['2021-22', '468011', 'Sac Gros', 50.0],
            ['2021-22', '470012', 'Sac Gros', 100.0], ['2021-22', '188001', 'Sac moyen', 50.0],
            ['2021-22', '192011', 'Sac moyen', 50.0]]
        assert guard['s16aq09a'].tolist()[3:] == [(0.25, 0.5, 0.75, 0.5), (0.5,)]

    def test_household_404014_is_marked_where_site_q_no_longer_names_it(self, served):
        # 2,000 `Sac Gros` of maize seed; 16C and the purchase both say 20 kg.
        # Site Q named the line while the other maize seed lines shared its
        # unit.  They are kilograms now, its cell has too few rows, and the
        # screen is silent; the neither-reading key carries the mark instead.
        from lsms_library.quantity_audit import quantity_reports

        _, frame, _, _ = served
        late = _late(frame)
        line = late.loc[late['i'].eq('404014') & late['crop'].eq('Maïs')]
        assert line[['u', 'Quantity', 'Derivation']].to_numpy().tolist() == [
            ['Sac Gros', 2000.0, NEITHER]]
        reports = quantity_reports(country='Senegal', table='plot_inputs')
        assert {(r['wave'], r['column']) for r in reports} >= {
            ('2018-19', 'Quantity'), ('2021-22', 'Quantity_purchased')}
