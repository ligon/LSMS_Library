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
INDEX = ['t', 'i', 'input', 'crop', 'u']
# Rows each key serves, 2021-22.
ROWS = {MEDIUM: 393, SMALL: 10, C_KG: 360, C_SACK: 44, AREA_KG: 24, AREA_SACK: 8, GROUNDNUT: 16}


# ---------------------------------------------------------------------------
# Invented frames
# ---------------------------------------------------------------------------

def test_keys_labels_and_weights():
    assert (adapter.MEDIUM_SACK_50KG_KEY, adapter.SMALL_SACK_25KG_KEY) == (MEDIUM, SMALL)
    assert (adapter.SEED_16C_KG_KEY, adapter.SEED_16C_SACK_KEY) == (C_KG, C_SACK)
    assert (adapter.SEED_AREA_KG_KEY, adapter.SEED_AREA_SACK_KEY) == (AREA_KG, AREA_SACK)
    assert adapter.GROUNDNUT_SACK_KEY == GROUNDNUT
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
    assert len(crops) == len(set(crops)) == len(adapter.SEED_CROPS_16C) == 21
    # Other cereals, tubers, 21, 29 and other seed have no 16C crop.
    assert not {15, 20, 21, 29, 36} & set(adapter.SEED_CROPS_16C)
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
    return frame


def _evidence(rows):
    frame = pd.DataFrame(rows, columns=['menage', 's16bq01', 'kg16c', 'rows_without_kg',
                                        'planted_ha'])
    frame.insert(0, 'grappe', 1)
    return frame.set_index(['grappe', 'menage', 's16bq01'])


CASES = [
    # menage, seed code, class, 16B number | 16C kg, parcels unanswered, planted ha | decision
    ((1, 19, 'likely_sacks', 2.), (60., 0, 1.), 'groundnut78'),       # own 16C set aside
    ((2, 19, 'likely_sacks', 2.), None, 'groundnut78'),               # no 16C at all
    ((3, 19, 'open_ambiguous', 2.), (200., 0, 1.), 'seed16c_sack'),   # groundnut, ambiguous: 16C
    ((4, 11, 'open_ambiguous', 10.), (10., 0, 1.), 'seed16c_kg'),     # equal
    ((5, 11, 'open_ambiguous', 10.), (5., 3, 1.), 'seed16c_kg'),      # ratio 0.5, parcels missing
    ((6, 11, 'open_ambiguous', 10.), (20., 0, 1.), 'seed16c_kg'),     # ratio 2
    ((7, 11, 'open_ambiguous', 10.), (21., 0, np.nan), None),         # 2.1: 16C silent; no area
    ((8, 14, 'open_ambiguous', 4.), (100., 0, 1.), 'seed16c_sack'),   # 25 kg a sack
    ((9, 14, 'open_ambiguous', 4.), (800., 0, 1.), 'seed16c_sack'),   # 200 kg a sack
    ((10, 14, 'open_ambiguous', 4.), (804., 0, 100.), None),          # 201 kg: 16C silent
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
]


def _case_frames(cases=CASES):
    uses = _uses([use for use, _, _ in cases])
    evidence = _evidence([(use[0], use[1]) + found for use, found, _ in cases if found])
    return uses, evidence


def test_seed_lines_are_decided_by_groundnut_then_16c_then_planted_area():
    uses, evidence = _case_frames()
    got = adapter.classify_seed_sack_lines(uses, evidence)
    expected = [decision for _, _, decision in CASES]
    assert [None if pd.isna(value) else value for value in got['decision']] == expected
    weights = got.loc[got['decision'].eq('seed16c_sack'), 'sack_kg'].tolist()
    assert weights == [100.0, 25.0, 200.0, 50.0]
    assert got.loc[~got['decision'].eq('seed16c_sack').fillna(False), 'sack_kg'].isna().all()
    empty = adapter.classify_seed_sack_lines(uses.iloc[:0], evidence)
    assert empty.empty and list(empty.columns) == ['decision', 'sack_kg']


@pytest.mark.parametrize('name, value, moved', [
    # Undo a rule and a case moves.
    ('GROUNDNUT_SEED_CODE', 99, {1: 'seed16c_sack', 2: None}),
    ('SEED_16C_KG_RATIO', (0.9, 1.1), {5: 'seedarea_kg', 6: 'seedarea_kg'}),
    ('SEED_16C_SACK_RATIO', (40.0, 100.0), {8: 'seedarea_sack', 9: 'seedarea_sack'}),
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
        adapter._input_sack_decisions(raw, None, None, uses, None)
    monkeypatch.setattr(adapter, '_SACK_DECISION_DIGEST',
                        re.search(r'digest ([0-9a-f]{64})', str(caught.value)).group(1))
    return adapter._input_sack_decisions(raw, None, None, uses, None)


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
    ]
    raw = pd.DataFrame(rows, columns=['vague', 's16bq01', 's16bq02', 's16bq03a', 's16bq03b'])
    raw.insert(0, 'menage', range(1, len(raw) + 1))
    raw.insert(0, 'grappe', 1)
    marks, weight = _decisions(monkeypatch, raw)
    assert marks.index.tolist() == list(range(1, 13))
    assert marks.tolist() == [1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 2, 1]
    assert adapter._SACK_DECISIONS[:2] == ('medium50', 'small25') and weight.isna().all()
    # The pinned digest covers the members: another line in, and the build stops.
    more = raw.copy()
    more.loc[2, 'vague'] = 2
    with pytest.raises(adapter.S16b2021Error, match='review the changed 16B sack decisions'):
        adapter._input_sack_decisions(more, None, None, pd.DataFrame(columns=['record_1based']), None)
    # Undo the round gate and the tonne and the litre are read as sacks.
    monkeypatch.setattr(adapter, 'SACK_CARD_VAGUE', 1)
    marks, _ = _decisions(monkeypatch, raw)
    assert marks.tolist() == [0, 0, 1, 2] + [0] * 8


def test_the_ruling_is_applied_in_one_pass_and_needs_section_16c():
    import inspect

    source = inspect.getsource(adapter.derive_sac_gros)
    assert 'crops=None' in source and '_apply_sack_ruling(out, aligned)' in source
    applied = inspect.getsource(adapter._apply_sack_ruling)
    for function, *_ in DERIVATIONS:
        assert function + '(' in applied
    assert 'derive_seed_sack_weighed_by_16c(' in applied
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
            '|'.join(key.rsplit('::', 1)[1] for key in ROWS), na=False).any()
        late = _late(frame)
        assert {key: int(_has(late, key).sum()) for key in ROWS} == ROWS
        # No line carries two decisions on its unit.
        decided = sum(_has(late, key).astype(int) for key in adapter._UNIT_DECISION_KEYS)
        assert decided.max() == 1 and int(decided.sum()) == sum(ROWS.values()) + 127 + 2
        sacks = late.loc[late['u_native'].isin(['Sac Gros', 'Sac moyen', 'Sac Petit'])]
        assert sacks.groupby(['u_native', 'u']).size().to_dict() == {
            ('Sac Gros', 'Kg'): 5011, ('Sac Gros', 'Sac Gros'): 289,
            ('Sac Gros', 'Sac (50 kg)'): 144, ('Sac Gros', 'Sac (78 kg)'): 16,
            ('Sac Gros', 'Sac (100 kg)'): 14, ('Sac Gros', 'Sac (25 kg)'): 2,
            ('Sac Gros', 'Sac (60 kg)'): 2, ('Sac Gros', 'Sac (26 kg)'): 1,
            ('Sac Gros', 'Sac (33.33 kg)'): 1, ('Sac Gros', 'Sac (36 kg)'): 1,
            ('Sac Gros', 'Sac (56 kg)'): 1, ('Sac Gros', 'Sac (70 kg)'): 1,
            ('Sac Gros', 'Sac (75 kg)'): 1, ('Sac Gros', 'Sac (160 kg)'): 1,
            ('Sac Gros', 'Sac (166.67 kg)'): 1, ('Sac Gros', 'Sac (200 kg)'): 1,
            ('Sac moyen', 'Sac (50 kg)'): 393, ('Sac moyen', 'Sac moyen'): 199,
            ('Sac Petit', 'Sac (25 kg)'): 10, ('Sac Petit', 'Sac Petit'): 323}

    def test_units_served_by_each_rule(self, served):
        _, frame, _, _ = served
        late = _late(frame)
        units = {key: late.loc[_has(late, key), 'u'].value_counts().to_dict() for key in ROWS}
        assert units[MEDIUM] == {'Sac (50 kg)': 393} and units[SMALL] == {'Sac (25 kg)': 10}
        assert units[C_KG] == {'Kg': 360} and units[AREA_KG] == {'Kg': 24}
        assert units[AREA_SACK] == {'Sac Gros': 8} and units[GROUNDNUT] == {'Sac (78 kg)': 16}
        assert units[C_SACK] == {
            'Sac (50 kg)': 17, 'Sac (100 kg)': 14, 'Sac (25 kg)': 2, 'Sac (60 kg)': 2,
            'Sac (26 kg)': 1, 'Sac (33.33 kg)': 1, 'Sac (36 kg)': 1, 'Sac (56 kg)': 1,
            'Sac (70 kg)': 1, 'Sac (75 kg)': 1, 'Sac (160 kg)': 1, 'Sac (166.67 kg)': 1,
            'Sac (200 kg)': 1}
        # `Sac (50 kg)` is three rules' label: select rows by key, never by label.
        fifty = late.loc[late['u'].eq('Sac (50 kg)')]
        assert {key.rsplit('::', 1)[1]: int(_has(fifty, key).sum())
                for key in (LARGE, MEDIUM, C_SACK)} == {
            'fertiliser-sack-stated-50kg': 127, 'fertiliser-medium-sack-stated-50kg': 393,
            'seed-sack-weighed-by-16c': 17} and len(fifty) == 537
        inputs = {key: late.loc[_has(late, key), 'input'].value_counts().to_dict()
                  for key in (MEDIUM, SMALL)}
        assert inputs[MEDIUM] == {'NPK': 200, 'Urea': 162, 'Phosphate': 6,
                                  'DAP et autres engrais inorganiques': 25}
        assert inputs[SMALL] == {'Urea': 4, 'NPK': 4, 'DAP et autres engrais inorganiques': 2}
        for key in (C_KG, C_SACK, AREA_KG, AREA_SACK, GROUNDNUT):
            assert late.loc[_has(late, key), 'input'].eq('Seed').all()
        assert late.loc[_has(late, GROUNDNUT), 'crop'].eq('Arachide').all()
        assert late.loc[_has(late, AREA_SACK), 'crop'].value_counts().to_dict() == {
            'Arachide': 4, 'Riz Paddy': 2, 'Maïs': 1, 'Coton': 1}

    def test_quantity_and_the_recorded_unit_are_the_answers(self, served, released):
        _, frame, _, _ = served
        late = _late(frame)
        raw = released[0]
        answers = raw.loc[raw['s16bq02'].eq(1)].set_index(['grappe', 'menage', 's16bq01'])
        keys = pd.MultiIndex.from_frame(late[['grappe', 'menage', 's16bq01']])
        assert keys.is_unique and answers.index.is_unique
        filed = answers.reindex(keys)
        ruled = np.zeros(len(late), dtype=bool)
        for key in ROWS:
            ruled |= _has(late, key).to_numpy()
        assert ruled.sum() == 855
        assert np.array_equal(late.loc[ruled, 'Quantity'].to_numpy(dtype=float),
                              filed.loc[ruled, 's16bq03a'].to_numpy(dtype=float))
        assert late.loc[ruled, 'u_native'].tolist() == filed.loc[ruled, 's16bq03b'].map(
            adapter.USED_UNITS).tolist()
        assert late.loc[ruled, 'u_native'].value_counts().to_dict() == {
            'Sac Gros': 452, 'Sac moyen': 393, 'Sac Petit': 10}
        # Units of each rule: sacks or kilograms as recorded.
        totals = {key.rsplit('::', 1)[1]: float(late.loc[_has(late, key), 'Quantity'].sum())
                  for key in ROWS}
        assert totals == pytest.approx({
            'fertiliser-medium-sack-stated-50kg': 2081.5, 'fertiliser-small-sack-stated-25kg': 28.0,
            'seed-read-as-kilogram-by-16c': 4769.55, 'seed-sack-weighed-by-16c': 177.5,
            'seed-read-as-kilogram-by-planted-area': 232.0,
            'seed-sack-by-planted-area-unweighed': 37.5, 'groundnut-seed-sack-mean-78kg': 50.5})

    def test_nitrogen_and_seed_totals(self, served):
        _, frame, nitrogen, seed = served
        # Before this ruling (guard applied): nitrogen 121,590.49 and 61,464.84 kg
        # for 1,318 and 853 households; seed 381,719.10 and 300,673.39 kg for
        # 2,430 and 2,212.  2018-19 does not move.
        n = nitrogen['Nitrogen_kg'].groupby(level='t').agg(['size', 'sum'])
        assert n['size'].to_dict() == {'2018-19': 1318, '2021-22': 1129}
        assert n['sum'].to_dict() == pytest.approx({'2018-19': 121590.49, '2021-22': 88040.34},
                                                   abs=0.02)
        s = seed['Seed_kg'].groupby(level='t').agg(['size', 'sum'])
        assert s['size'].to_dict() == {'2018-19': 2430, '2021-22': 2274}
        assert s['sum'].to_dict() == pytest.approx({'2018-19': 381719.10, '2021-22': 322069.90},
                                                   abs=0.02)
        # The changes, by rule.  Medium sacks: 600 urea, 1,316.5 NPK, 154 DAP
        # (and 11 of phosphate, which has no nitrogen).  Small: 11, 15 and 2.
        assert 50 * (600 * .46 + 1316.5 * .17 + 154 * .18) + 25 * (11 * .46 + 15 * .17 + 2 * .18) == (
            pytest.approx(88040.34 - 61464.84))
        assert 4769.55 + 12455.96 + 232.0 + 50.5 * 78 == pytest.approx(322069.90 - 300673.39)
        record = nitrogen.attrs['nitrogen_partial_plots']
        assert (record['lines'], record['lines_used'], record['plots_served'],
                record['plots_partial'], record['plots_none']) == (7011, 3589, 2447, 1244, 1490)
        late = record['by_wave']['2021-22']
        assert (late['plots_partial'], late['plots_none'],
                late['lines_omitted']['no_unit_factor']) == (597, 766, 57)
        record = seed.attrs['seed_partial_plots']
        assert (record['lines'], record['lines_used'], record['plots_served'],
                record['plots_partial'], record['plots_none']) == (10174, 9582, 4704, 316, 163)
        late = record['by_wave']['2021-22']
        assert (late['plots_partial'], late['plots_none'],
                late['lines_omitted']['no_unit_factor']) == (189, 94, 346)

    def test_what_is_still_without_a_weight_is_counted(self, served):
        _, frame, _, _ = served
        late = _late(frame)
        seed = late['input'].eq('Seed')
        left = late.loc[late['u'].eq('Sac Gros')]
        assert len(left) == 289 and int(left['input'].eq('Seed').sum()) == 87
        positive = left.loc[left['input'].eq('Seed') & left['Quantity'].gt(0)]
        # 64 ambiguous lines nothing settles, 8 the planted area calls sacks,
        # 5 likely sacks with no 16C answer.
        assert len(positive) == 77 and int(_has(positive, AREA_SACK).sum()) == 8
        # Seed in medium and small sacks is outside the ruling.
        assert int((seed & late['u'].eq('Sac moyen')).sum()) == 89
        assert int((seed & late['u'].eq('Sac Petit')).sum()) == 24
        # The two probable-kilogram lines of the guard keep the card's unit.
        assert left.loc[_has(left, DOUBT), 'i'].tolist() == ['468011', '470012']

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
        table = pd.crosstab(uses.loc[on_seed, 'classification'],
                            got.loc[on_seed, 'decision'].fillna('open'))
        assert table.loc['open_ambiguous'].to_dict() == {
            'groundnut78': 0, 'open': 64, 'seed16c_kg': 356, 'seed16c_sack': 39,
            'seedarea_kg': 24, 'seedarea_sack': 8}
        assert table.loc['likely_sacks'].loc[lambda s: s > 0].to_dict() == {
            'groundnut78': 16, 'open': 5, 'seed16c_kg': 4, 'seed16c_sack': 5}
        assert not got.loc[uses['classification'].eq('likely_kilograms'), 'decision'].notna().any()
        # Groundnut likely sacks: kilograms bought per sack used.
        nuts = uses.loc[got['decision'].eq('groundnut78')]
        per_sack = nuts['s16bq09a'] / nuts['s16bq03a']
        assert per_sack.round(2).value_counts().to_dict() == {
            100.0: 10, 50.0: 1, 37.5: 1, 65.0: 1, 25.0: 1, 60.0: 2}
        # The planted-area bands are a choice.  Kilograms and sacks called on
        # the 96 lines 16C leaves open, as the bands move.
        bands = dict(adapter.SEED_RATE_BAND_KG_HA)
        for low, high, expected in ((1, 1, (24, 8)), (.5, .5, (33, 6)), (2, 2, (7, 21)),
                                    (.5, 2, (30, 16))):
            monkeypatch.setattr(adapter, 'SEED_RATE_BAND_KG_HA',
                                {code: (a * low, b * high) for code, (a, b) in bands.items()})
            moved = adapter.classify_seed_sack_lines(uses, evidence)['decision']
            assert (int(moved.eq('seedarea_kg').sum()), int(moved.eq('seedarea_sack').sum())) == expected

    def test_each_rule_replays_from_the_filed_answers(self, served):
        country, frame, _, _ = served
        late = _late(frame)
        for key, rows in ROWS.items():
            replay = country.derivation_inputs(key)
            assert len(replay) == rows and replay.index.is_unique
            keys = late.loc[_has(late, key)].set_index(['t', 'i', 'input', 'crop', 'u']).index
            assert set(replay.index) == set(keys)
            assert replay['s16bq03b'].eq({MEDIUM: 3, SMALL: 4}.get(key, 2)).all()
        replay = country.derivation_inputs(GROUNDNUT)
        assert replay['sack_kg_from_purchases'].eq(100.0).all()
        assert replay['sack_kg_from_prices'].eq(56.0).all()
        assert replay['sack_kg_served'].eq(78.0).all()
        assert replay['s16bq03a'].sum() == 50.5 and replay['s16bq09a'].sum() == 4360.0
        # 15 of the 16 record groundnut seed in 16C: 4,585 kg for 47 sacks.
        assert int(replay['kg_16c'].notna().sum()) == 15 and replay['kg_16c'].sum() == 4585.0
        assert replay.loc[replay['kg_16c'].notna(), 's16bq03a'].sum() == 47.0
        weighed = country.derivation_inputs(C_SACK)
        assert (weighed['kg_16c'] / weighed['s16bq03a']).round(2).tolist() == (
            weighed['sack_kg_served'].tolist())
        assert weighed['kg_16c'].sum() == 12456.0 and weighed['s16bq03a'].sum() == 177.5
        kilograms = country.derivation_inputs(C_KG)
        assert kilograms['s16bq03a'].sum() == pytest.approx(4769.55)
        assert kilograms['kg_16c'].sum() == pytest.approx(4761.25)
        assert int(kilograms['kg_16c'].eq(kilograms['s16bq03a']).sum()) == 313

    def test_two_medium_sack_lines_fit_the_purchase_rule_and_are_served_as_ruled(self, served):
        # Open question, not decided here: 188001 and 192011 each used 50
        # medium sacks of DAP and bought 50 Kg at a kilogram price, the
        # pattern the guard leaves unstated on large sacks.  The ruling says a
        # medium sack is 50 kg, and they are served so.
        _, frame, _, _ = served
        late = _late(frame)
        rule = adapter.kilogram_priced_equal_purchase(late, late['s16bq01'])
        hit = late.loc[rule & _has(late, MEDIUM).to_numpy()]
        assert hit[['i', 'input', 'Quantity', 'Value_purchased', 'u']].to_numpy().tolist() == [
            ['188001', 'DAP et autres engrais inorganiques', 50.0, 30000.0, 'Sac (50 kg)'],
            ['192011', 'DAP et autres engrais inorganiques', 50.0, 10000.0, 'Sac (50 kg)']]
        assert not (rule & _has(late, SMALL).to_numpy()).any()
