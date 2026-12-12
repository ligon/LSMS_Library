"""Tanzania 2020-21 food_acquired reads the alternate J1A form beside J1 (GH #1972).

Config tier: the actual 2020-21 wave script, run on invented J1 / J1A reader
leaves (no parquet, no provider), plus the mapping tables it relies on.
Served tier (``requires_s3``): the built wave, its household count and one
J1A household's rows against ``hh_sec_ja1.dta``.
"""
import runpy
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

SOURCE = countries_root() / 'Tanzania'
WAVE = SOURCE / '2020-21' / '_'
ORG = SOURCE / '_' / 'categorical_mapping.org'

#: Q2's labelled unit list (hh_ja02_1), codes 5-20: the decode the ruling
#: chose for J1A's unlabelled Q3/Q5/Q6 codes (maintainer, 2026-12-12, (a)).
Q2_CODES = {5: 'piece', 6: 'heap', 7: 'bunch', 8: 'splinter', 9: 'spoon',
            10: 'bowl', 11: 'cane', 12: 'jug', 13: 'tin', 14: 'bucket',
            15: 'cup', 16: 'bottle', 17: 'glass', 18: 'basket', 19: 'gallon',
            20: 'OTHER (SPECIFY)'}

#: The five kept J1 codes J1A releases under another label -> J1's item.
RELABELLED = {'CANNED, DRIED, AND WILD VEGETABLES': 'Vegetables (preserved)',
              'BEEF (INCLUDING MINCED SAUSAGE)': 'Beef',
              'PORK (INCLUDING SAUSAGES AND BACON)': 'Pork',
              'PACKAGED/CANNED FISH': 'Fish (packaged)',
              'BARLEY GRAIN AND OTHER CEREALS': 'Other Cereals'}


def _harmonize_food():
    return df_from_orgfile(str(ORG), name='harmonize_food')


# ---------------------------------------------------------------------------
# Config tier: mapping tables
# ---------------------------------------------------------------------------

def test_every_raw_food_label_maps_to_one_preferred_label():
    hf = _harmonize_food()
    raw_cols = [c for c in hf.columns if c not in ('Code', 'Preferred Label', 'FTC Label')]
    assert '2020-21 J1A' in raw_cols
    seen = {}
    for col in raw_cols:
        for raw, pref in zip(hf[col], hf['Preferred Label']):
            if isinstance(raw, str) and raw.strip():
                assert seen.setdefault(raw.strip(), pref) == pref, (raw, seen[raw.strip()], pref)


def test_j1a_sub_items_have_labels_of_their_own():
    hf = _harmonize_food()
    j1 = hf[hf['2020-21'].fillna('').str.strip() != '']
    new = hf[(hf['2020-21'].fillna('').str.strip() == '')
             & (hf['2020-21 J1A'].fillna('').str.strip() != '')]
    assert len(new) == 23
    j1_keys = {str(p).strip().lower() for p in j1['Preferred Label']}
    for pref in new['Preferred Label']:
        assert str(pref).strip().lower() not in j1_keys, pref   # the kg ladder's join key
    by_raw = dict(zip(hf['2020-21 J1A'], hf['Preferred Label']))
    assert by_raw['chicken'] not in ('Chicken',) and by_raw['OTHER FRUITS'] != 'Other Fruits'
    for raw, pref in RELABELLED.items():
        assert by_raw[raw] == pref, raw
    # J1A fields 75 items: 52 kept codes on J1 rows, 23 sub-items on their own.
    assert hf['2020-21 J1A'].fillna('').str.strip().ne('').sum() == 75


def test_decoded_units_have_their_own_u_labels():
    from lsms_library.transformations import _MISSING_LOOKING_UNITS, _U_SENTINELS

    u = df_from_orgfile(str(ORG), name='u').set_index('Original Label')['Preferred Label']
    assert 'piece' not in u.index                     # J1's sentinel passes through
    for code, raw in Q2_CODES.items():
        if code == 5:
            continue
        assert raw in u.index, raw
        pref = u[raw].strip().lower()
        assert pref not in _U_SENTINELS and pref not in _MISSING_LOOKING_UNITS
    assert u['OTHER (SPECIFY)'] == 'Other unit'
    for plural, pref in (('kilograms', 'Kg'), ('grams', 'Gram'),
                         ('litres', 'Litre'), ('millilitres', 'Millilitre')):
        assert u[plural] == pref


# ---------------------------------------------------------------------------
# Config tier: the actual wave script on invented reader leaves
# ---------------------------------------------------------------------------

def _j1():
    return pd.DataFrame({
        'itemcode': ['RICE (PADDY)', 'bread', 'BEEF INCLUDING MINCED SAUSAGE'],
        'y5_hhid': ['J1-1', 'J1-1', 'J1-2'],
        'hh_j02_1': ['kilogram', 'piece', 'gram'],
        'hh_j02_2': [2.0, 3.0, 500.0],
        'hh_j03_1': ['kilogram', 'piece', 'gram'],
        'hh_j03_2': [2.0, 3.0, 500.0],
        'hh_j04': [3000.0, 1500.0, 4000.0],
        'hh_j05_1': [np.nan, np.nan, np.nan],
        'hh_j05_2': ['hakuna', 'hakuna', 'hakuna'],
        'hh_j06_1': [np.nan, np.nan, np.nan],
        'hh_j06_2': ['none', 'none', 'none'],
    })


def _ja1(extra=None):
    rows = [
        # item, hh, Q3 unit, Q3 qty, Q4 spend, Q5 unit, Q5 qty, Q6 unit, Q6 qty
        ('BEEF (INCLUDING MINCED SAUSAGE)', 'JA-1', 'kilograms', 1.0, 6000.0, np.nan, 'hakuna', np.nan, 'hakuna'),
        ('CHINESS/SPINACH', 'JA-1', 6.0, 3.0, 1500.0, np.nan, 'hakuna', np.nan, 'hakuna'),
        ('COOKING OIL', 'JA-1', 'millilitres', 500.0, 2500.0, np.nan, 'hakuna', np.nan, 'hakuna'),
        ('chicken', 'JA-1', np.nan, 'hakuna', np.nan, 5.0, 0.5, np.nan, 'hakuna'),
        ('OTHER FRUITS', 'JA-1', np.nan, 'hakuna', np.nan, np.nan, 'hakuna', 20.0, 2.0),
        ('salt', 'JA-1', np.nan, 'hakuna', np.nan, np.nan, 1.0, np.nan, 'hakuna'),
        ('sugar', 'JA-1', np.nan, 'hakuna', np.nan, np.nan, 'hakuna', np.nan, 'hakuna'),
        ('peas', 'JA-2', 'grams', 250.0, 0.0, np.nan, 'hakuna', np.nan, 'hakuna'),
        ('tomatoes', 'JA-2', 11.0, 1.0, 500.0, np.nan, 'hakuna', 7.0, 2.0),
    ] + list(extra or [])
    df = pd.DataFrame(rows, columns=['itemcode', 'y5_hhid', 'hh_ja03_1', 'hh_ja03_2', 'hh_ja04',
                                     'hh_ja05_1', 'hh_ja05_2', 'hh_ja06_1', 'hh_ja06_2'])
    # Q2 is present in the release and must not be read: poison it.
    df['hh_ja02_1'] = 'bucket'
    df['hh_ja02_2'] = 999.0
    for col in ('hh_ja03_1', 'hh_ja05_1', 'hh_ja06_1', 'hh_ja03_2', 'hh_ja05_2', 'hh_ja06_2'):
        df[col] = df[col].astype(object)
    return df


@pytest.fixture
def run_wave(monkeypatch):
    monkeypatch.chdir(WAVE)
    monkeypatch.syspath_prepend(str(SOURCE / '_'))
    monkeypatch.delitem(sys.modules, 'tanzania', raising=False)
    written = []
    monkeypatch.setattr(local_tools, 'to_parquet',
                        lambda df, *a, **k: written.append(df.copy(deep=True)))

    def run(ja1=None, j1=None):
        frames = {'hh_sec_j1.dta': _j1() if j1 is None else j1,
                  'hh_sec_ja1.dta': _ja1() if ja1 is None else ja1}

        def reader(path, **kwargs):
            return frames[Path(path).name].copy(deep=True)

        monkeypatch.setattr(local_tools, 'get_dataframe', reader)
        ns = runpy.run_path(str(WAVE / 'food_acquired.py'), run_name='__gh1972__')
        assert len(written) == 1
        return written[-1], ns
    return run


def _cell(out, hh, j, u, s):
    row = out.loc[('2020-21', hh, j, u, s)]
    exp = pd.to_numeric(pd.Series([row['Expenditure']]), errors='coerce').iloc[0]
    return float(row['Quantity']), (None if pd.isna(exp) else float(exp))


def test_script_serves_j1a_rows_beside_unchanged_j1_rows(run_wave):
    out, ns = run_wave()
    hh = out.index.get_level_values('i')
    assert set(hh) == {'J1-1', 'J1-2', 'JA-1', 'JA-2'}
    # J1 exactly as its own path serves it
    assert _cell(out, 'J1-1', 'Rice (paddy)', 'kg', 'purchased') == (2.0, 3000.0)
    assert _cell(out, 'J1-1', 'Bread', 'piece', 'purchased') == (3.0, 1500.0)
    assert _cell(out, 'J1-2', 'Beef', 'kg', 'purchased') == (0.5, 4000.0)
    # J1A: a relabelled kept code lands on J1's item; metric converted with J1's factors
    assert _cell(out, 'JA-1', 'Beef', 'kg', 'purchased') == (1.0, 6000.0)
    assert _cell(out, 'JA-1', 'Cooking Oil', 'kg', 'purchased') == (0.5, 2500.0)
    assert _cell(out, 'JA-2', 'Peas', 'kg', 'purchased') == (0.25, None)   # a zero spend is no report
    # codes 5-20 decoded by Q2's list, quantity as recorded (no piece floor)
    assert _cell(out, 'JA-1', 'Chinese/Spinach', 'heap', 'purchased') == (3.0, 1500.0)
    assert _cell(out, 'JA-1', 'Chicken (excl. Other Poultry)', 'piece', 'produced') == (0.5, None)
    assert _cell(out, 'JA-1', 'Other Fruits (excl. Mangoes, Avocado)', 'OTHER (SPECIFY)',
                 'inkind') == (2.0, None)
    assert _cell(out, 'JA-2', 'Tomatoes', 'cane', 'purchased') == (1.0, 500.0)
    assert _cell(out, 'JA-2', 'Tomatoes', 'bunch', 'inkind') == (2.0, None)
    # a positive quantity with no unit is the missing-unit sentinel
    assert _cell(out, 'JA-1', 'Salt', 'Unknown', 'produced') == (1.0, None)
    # nothing reported, nothing served; Q2 never read
    assert not (out.index.get_level_values('j') == 'Sugar').any()
    assert 'bucket' not in set(out.index.get_level_values('u'))
    assert len(out) == 3 + 9
    assert ns['J1A_UNIT_CODES'] == Q2_CODES
    assert not any(v.startswith('hh_ja02') for v in ns['myvars'].values())


def test_script_refuses_an_undecoded_unit_code(run_wave):
    extra = [('salt', 'JA-3', 21.0, 1.0, 100.0, np.nan, 'hakuna', np.nan, 'hakuna')]
    with pytest.raises(ValueError, match='unexpected unit code'):
        run_wave(ja1=_ja1(extra))


def test_script_refuses_an_item_without_a_harmonize_food_row(run_wave):
    extra = [('INVENTED ITEM', 'JA-3', 'kilograms', 1.0, 100.0, np.nan, 'hakuna', np.nan, 'hakuna')]
    with pytest.raises(AssertionError, match='no harmonize_food row'):
        run_wave(ja1=_ja1(extra))


# ---------------------------------------------------------------------------
# Served tier
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def served():
    from lsms_library import Country

    c = Country('Tanzania')
    return c, c.food_acquired(waves=['2020-21'])


def _source(name, **kw):
    from contextlib import chdir
    from lsms_library.local_tools import get_dataframe
    with chdir(WAVE):
        return get_dataframe(f'../Data/{name}', **kw)


@pytest.mark.requires_s3
def test_served_2020_21_households_are_both_forms(served):
    c, fa = served
    walk = c.updated_ids.get('2020-21', {})
    hh = set(fa.index.get_level_values('i'))
    j1 = {walk.get(x, x) for x in _source('hh_sec_j1.dta')['y5_hhid']}
    ja = {walk.get(x, x) for x in _source('hh_sec_ja1.dta')['y5_hhid']}
    assert len(hh) == 4509
    assert len(hh & j1) == 406 and len(hh & ja) == 4103 and hh <= j1 | ja


@pytest.mark.requires_s3
def test_served_j1a_household_matches_its_source_rows(served):
    c, fa = served
    hh = c.updated_ids.get('2020-21', {}).get('1000-001-06', '1000-001-06')
    rows = fa.xs(('2020-21', hh), level=['t', 'i'])
    rows = rows.reset_index([n for n in rows.index.names if n not in ('j', 'u', 's')],
                            drop=True)                                  # v, joined from sample()
    assert len(rows) == 22
    q = rows['Quantity']
    e = rows['Expenditure']
    assert q[('Chinese/Spinach', 'Heap', 'purchased')] == 3.0           # code 6, decoded
    assert e[('Chinese/Spinach', 'Heap', 'purchased')] == 1500.0
    assert q[('Cooking Oil', 'Kg', 'purchased')] == 0.5                  # 500 millilitres
    assert e[('Cooking Oil', 'Kg', 'purchased')] == 2500.0
    assert q[('Beef', 'Kg', 'purchased')] == 1.0                         # relabelled kept code
    assert q[('Avocado', 'piece', 'inkind')] == 6.0                      # sub-item, code 5
    assert pd.isna(e[('Avocado', 'piece', 'inkind')])


@pytest.mark.requires_s3
def test_decode_is_the_labelled_q2_list_of_the_release():
    lab = _source('hh_sec_ja1.dta')['hh_ja02_1']
    raw = _source('hh_sec_ja1.dta', convert_categoricals=False)['hh_ja02_1']
    pairs = {int(r): str(l) for r, l in zip(raw, lab) if pd.notna(r)}
    assert {k: v for k, v in pairs.items() if k >= 5} == Q2_CODES


@pytest.mark.requires_s3
def test_served_2020_21_vocabulary(served):
    _, fa = served
    hf = _harmonize_food()
    assert set(fa.index.get_level_values('j')) <= set(hf['Preferred Label'])
    u = pd.Series(fa.index.get_level_values('u')).value_counts()
    expected = {'Kg', 'piece', 'Unknown', 'Other unit', 'Heap', 'Bunch', 'Splinter', 'Spoon',
                'Bowl', 'Cane', 'Jug', 'Tin', 'Bucket', 'Cup', 'Bottle', 'Glass', 'Basket',
                'Gallon'}
    assert set(u.index) == expected
    assert u['Other unit'] == 661 and u['Unknown'] == 7


@pytest.mark.requires_s3
def test_other_unit_cells_are_exactly_the_declared_no_kg_cells(served):
    c, fa = served
    u = fa.index.get_level_values('u')
    served_cells = set(zip(fa.index.get_level_values('j')[u == 'Other unit'],
                           u[u == 'Other unit']))
    assert len(served_cells) == 46
    assert set(c._no_kg_factor_cells()) == served_cells


@pytest.mark.requires_s3
def test_other_unit_rows_are_served_without_kilograms(served):
    c, fa = served
    fq = c.food_quantities(waves=['2020-21'])
    fq_u = fq.index.get_level_values('u')
    fa_u = fa.index.get_level_values('u')
    assert fq.loc[fq_u == 'Other unit', 'Quantity'].sum() == pytest.approx(
        fa.loc[fa_u == 'Other unit', 'Quantity'].sum())
    assert fq.attrs['kg_factor_sources']['none'] >= 661 + 7      # Other unit + Unknown
