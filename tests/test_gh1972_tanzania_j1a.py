"""Tanzania 2020-21 food_acquired reads the alternate J1A form beside J1 (GH #1972).

Config tier: the actual 2020-21 wave script, run on invented J1 / J1A reader
leaves (no parquet, no provider), plus the mapping tables it relies on.
Served tier (``requires_s3``): the built wave, its household count, one
J1A household's rows against ``hh_sec_ja1.dta``, the registered decode's
``Derivation`` stamp and its join to the derivation's inputs, and the
``Unknown`` rows the derived tables drop and count.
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

#: Q2's labelled unit list (hh_ja02_1), codes 5-20.  Codes 5-19 are the decode
#: the ruling chose for J1A's unlabelled Q3/Q5/Q6 codes (maintainer,
#: 2026-12-12, (a)); code 20, OTHER (SPECIFY), is served as Unknown.
Q2_CODES = {5: 'piece', 6: 'heap', 7: 'bunch', 8: 'splinter', 9: 'spoon',
            10: 'bowl', 11: 'cane', 12: 'jug', 13: 'tin', 14: 'bucket',
            15: 'cup', 16: 'bottle', 17: 'glass', 18: 'basket', 19: 'gallon',
            20: 'OTHER (SPECIFY)'}
DECODED = {k: v for k, v in Q2_CODES.items() if k < 20}
KEY = 'Tanzania::food_acquired::j1a-unit-from-q2-labels'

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
    from lsms_library.countries.Tanzania._.tanzania import harmonized_food_labels

    hf = _harmonize_food()
    raw_cols = [c for c in hf.columns
                if c not in ('Code', 'Preferred Label', 'FTC Label', 'Aggregate Label')]
    assert set(raw_cols) == {'2008-15', '2019-20', '2020-21', '2020-21 J1A'}
    seen = {}
    for col in raw_cols:
        for raw, pref in zip(hf[col], hf['Preferred Label']):
            if isinstance(raw, str) and raw.strip():
                assert seen.setdefault(raw.strip(), pref) == pref, (raw, seen[raw.strip()], pref)
    assert harmonized_food_labels(str(ORG)) == seen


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
    for code, raw in DECODED.items():
        if code == 5:
            continue
        assert raw in u.index, raw
        pref = u[raw].strip().lower()
        assert pref not in _U_SENTINELS and pref not in _MISSING_LOOKING_UNITS
    assert 'OTHER (SPECIFY)' not in u.index          # code 20 is Unknown, no pseudo-unit
    for plural, pref in (('kilograms', 'Kg'), ('grams', 'Gram'),
                         ('litres', 'Litre'), ('millilitres', 'Millilitre')):
        assert u[plural] == pref


def test_j1a_sub_items_do_not_share_an_ftc_label_with_a_j1_item():
    """Under labels='FTC Label' a blank FTC Label passes through as the
    Preferred Label, so no sub-item may land on a J1 item's FTC Label: J1 703's
    is 'Mangoes', the J1A sub-item's Preferred Label."""
    hf = _harmonize_food()
    j1 = hf[hf['2020-21'].fillna('').str.strip() != '']
    new = hf[(hf['2020-21'].fillna('').str.strip() == '')
             & (hf['2020-21 J1A'].fillna('').str.strip() != '')]
    j1_ftc = {str(x).strip() for x in j1['FTC Label'] if str(x).strip()}
    target = [str(f).strip() or str(p).strip()
              for f, p in zip(new['FTC Label'].fillna(''), new['Preferred Label'])]
    assert 'Mangoes' in j1_ftc and 'Mangoes' in set(new['Preferred Label'])
    assert not set(target) & j1_ftc, set(target) & j1_ftc
    assert len(set(target)) == len(target)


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
    monkeypatch.delitem(sys.modules, '_j1a_units', raising=False)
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
    # code 20, OTHER (SPECIFY) with no specify text, is the missing-unit sentinel
    assert _cell(out, 'JA-1', 'Other Fruits (excl. Mangoes, Avocado)', 'Unknown',
                 'inkind') == (2.0, None)
    assert _cell(out, 'JA-2', 'Tomatoes', 'cane', 'purchased') == (1.0, 500.0)
    assert _cell(out, 'JA-2', 'Tomatoes', 'bunch', 'inkind') == (2.0, None)
    # a positive quantity with no unit is the missing-unit sentinel
    assert _cell(out, 'JA-1', 'Salt', 'Unknown', 'produced') == (1.0, None)
    # nothing reported, nothing served; Q2 never read
    assert not (out.index.get_level_values('j') == 'Sugar').any()
    assert 'bucket' not in set(out.index.get_level_values('u'))
    assert len(out) == 3 + 9
    assert not any(v.startswith('hh_ja02') for v in ns['myvars'].values())
    # the registered decode's key: on the four decoded rows and on no other
    stamped = out['Derivation'].eq(KEY).fillna(False)
    assert out['Derivation'].isna().sum() == len(out) - 4
    assert sorted(out.index[stamped].droplevel('t').tolist()) == sorted([
        ('JA-1', 'Chinese/Spinach', 'heap', 'purchased'),
        ('JA-1', 'Chicken (excl. Other Poultry)', 'piece', 'produced'),
        ('JA-2', 'Tomatoes', 'cane', 'purchased'),
        ('JA-2', 'Tomatoes', 'bunch', 'inkind')])
    import _j1a_units
    assert _j1a_units.J1A_DECODED_UNITS == DECODED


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
def test_decoded_codes_match_their_own_q2_unit():
    """N1: the decode's evidence.  On rows with a positive quantity under a code
    5-19, the code is that row's own Q2 unit on at least 99% (measured
    2026-12-12: 9,210 of 9,240)."""
    ja = _source('hh_sec_ja1.dta')
    q2 = ja['hh_ja02_1'].astype(str)
    n = hits = 0
    for u, q in (('hh_ja03_1', 'hh_ja03_2'), ('hh_ja05_1', 'hh_ja05_2'),
                 ('hh_ja06_1', 'hh_ja06_2')):
        code = pd.to_numeric(ja[u].where(ja[u].map(lambda v: not isinstance(v, str))),
                             errors='coerce')
        m = code.isin(list(DECODED)) & (pd.to_numeric(ja[q], errors='coerce') > 0)
        n += int(m.sum())
        hits += int((code[m].astype(int).map(DECODED).to_numpy() == q2[m].to_numpy()).sum())
    assert n == 9240
    assert hits / n >= 0.99, (hits, n)


@pytest.mark.requires_s3
def test_served_2020_21_vocabulary(served):
    _, fa = served
    hf = _harmonize_food()
    assert set(fa.index.get_level_values('j')) <= set(hf['Preferred Label'])
    u = pd.Series(fa.index.get_level_values('u')).value_counts()
    expected = {'Kg', 'piece', 'Unknown', 'Heap', 'Bunch', 'Splinter', 'Spoon',
                'Bowl', 'Cane', 'Jug', 'Tin', 'Bucket', 'Cup', 'Bottle', 'Glass', 'Basket',
                'Gallon'}
    assert set(u.index) == expected
    assert u['Unknown'] == 661 + 7          # code 20 OTHER (SPECIFY), and no unit recorded


@pytest.mark.requires_s3
def test_the_decode_is_stamped_on_exactly_the_decoded_rows(served):
    c, fa = served
    stamped = fa['Derivation'].eq(KEY).fillna(False).to_numpy()
    assert stamped.sum() == 9240
    j1 = {c.updated_ids.get('2020-21', {}).get(x, x)
          for x in _source('hh_sec_j1.dta')['y5_hhid']}
    hh = fa.index.get_level_values('i')
    u = fa.index.get_level_values('u')
    decoded_labels = {'piece', 'Heap', 'Bunch', 'Splinter', 'Spoon', 'Bowl', 'Cane', 'Jug',
                      'Tin', 'Bucket', 'Cup', 'Bottle', 'Glass', 'Basket', 'Gallon'}
    j1a_decoded = ~hh.isin(j1) & u.isin(decoded_labels)
    assert (stamped == j1a_decoded).all()
    assert not stamped[hh.isin(j1)].any()
    assert not stamped[u.isin(['Kg', 'Unknown'])].any()
    assert fa.attrs['derivations']['Tanzania'][KEY]['rows'] == 9240


@pytest.mark.requires_s3
def test_derivation_inputs_join_the_stamped_rows(served):
    c, fa = served
    inputs = c.derivation_inputs(KEY)
    stamped = fa[fa['Derivation'].eq(KEY).fillna(False).to_numpy()]
    keys = set(zip(stamped.index.get_level_values('t'), stamped.index.get_level_values('i'),
                   stamped.index.get_level_values('j')))
    assert inputs.index.names[:3] == ['t', 'i', 'j']
    assert keys == set(inputs.index)


@pytest.mark.requires_s3
def test_unknown_rows_keep_spend_and_get_no_kilograms_or_pseudo_unit(served):
    """Code 20 and no-unit rows are Unknown: food_expenditures keeps their spend,
    units='units' and unitvalue drop and count them (GH #1068/#1129), and the
    kg ladder serves them natively, with no factor."""
    c, fa = served
    unk = fa.index.get_level_values('u') == 'Unknown'
    q = pd.to_numeric(fa['Quantity'], errors='coerce')
    e = pd.to_numeric(fa['Expenditure'], errors='coerce')
    assert e[unk].sum() >= 979525
    fe = c.food_expenditures(waves=['2020-21'])
    assert pd.to_numeric(fe['Expenditure']).sum() == pytest.approx(e.sum())
    fu = c.food_quantities(waves=['2020-21'], units='units')
    assert 'Unknown' not in set(fu.index.get_level_values('u'))
    assert fu.attrs['quantity_rows_dropped']['unknown'] == int((unk & (q > 0)).sum()) == 668
    fp = c.food_prices(waves=['2020-21'], units='unitvalue')
    assert 'Unknown' not in set(fp.index.get_level_values('u'))
    priceable = unk & (q > 0) & (e > 0)
    assert fp.attrs['price_rows_dropped']['unknown'] == int(priceable.sum())
    fk = c.food_quantities(waves=['2020-21'])
    fk_u = fk.index.get_level_values('u')
    assert fk.loc[fk_u == 'Unknown', 'Quantity'].sum() == pytest.approx(q[unk].sum())
    assert fk.attrs['kg_factor_sources']['none'] >= 668
