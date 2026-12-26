"""GH #2134 -- Ethiopia 2021-22: one unit code, two unit names.

Section 9 (``s9q05b``) and the shipped factor file (``unit_cd``) share 62 codes.
Seven of them name different units, and ``_clean_unit_label`` folds none of the
seven.  Harvests in four of them (41, 42, 113 and 6) take the shipped factor of
their code in ``harvest_kg`` (@ligon ruling 28, 2026-12-22), and keep section 9's
name in ``u``; 43, 172 and 5 take none.  The labels are pinned as the two files
write them; what the library does with them is tested separately.  The evidence
is in ``Ethiopia/_/CONTENTS.org``.
"""
from __future__ import annotations

import importlib.util
import sys
import warnings

import pandas as pd
import pyreadstat
import pytest

from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import harvest_kg_factors

HARVEST = 'Ethiopia/2021-22/Data/sect9_ph_w5.dta'
FACTORS = 'Ethiopia/2021-22/Data/crop_cf_wave5.dta'
SIZES = ('Small', 'Medium', 'Large')

#: code -> (section 9, factor file), exactly as the files label them.
CONFLICTS = {
    5: ('5. Centilitres', '5. Mili Liter'),
    6: ('6. Box', '6. Box/Casa'),
    41: ('41. Zelela (Small)', '41. Bunch Small'),
    42: ('42. Zelela (Medium)', '42. Bunch Medium'),
    43: ('43. Zelela (Large)', '43. Bunch Large'),
    113: ('113. Kunna/Mishe/Kefer/Enkib', '113. Kunna/Mishe/Kefer/Enkib Large'),
    172: ('172. Sini  (Large)', '172. Sini Medium'),
}
#: Section 9 lines with a positive quantity, by conflicting code.
LINES = {5: 1, 6: 2, 41: 63, 42: 270, 43: 36, 113: 28, 172: 18}
#: The codes whose harvests take the factor of their code (ruling 28).
RULED = {41, 42, 113, 6}


@pytest.fixture(scope='module')
def ethiopia():
    path = countries_root() / 'Ethiopia' / '_' / 'ethiopia.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('ethiopia_2134', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def value_labels(rel, var):
    path = get_data_file(rel)
    assert path is not None, rel
    try:
        _, meta = pyreadstat.read_dta(str(path), metadataonly=True)
    except UnicodeDecodeError:
        _, meta = pyreadstat.read_dta(str(path), metadataonly=True, encoding='latin1')
    return {int(k): v for k, v in meta.variable_value_labels[var].items()}


def conflicts(left, right, clean):
    """Codes both sides label whose cleaned names differ."""
    both = sorted(set(left) & set(right))
    a = clean(pd.Series([left[c] for c in both], dtype='string'))
    b = clean(pd.Series([right[c] for c in both], dtype='string'))
    return {c: (x, y) for c, x, y in zip(both, a, b) if x != y}


def base_and_size(name):
    head, _, last = name.rpartition(' ')
    return (head, last) if last in SIZES else (name, None)


def test_conflicts_sees_a_changed_label(ethiopia):
    """The detector itself, on made-up labels."""
    clean = ethiopia._clean_unit_label
    left = {1: '1. Kilogram', 9: '9. Sini (Large)', 31: '31. Birchiko (Small)', 77: 'only here'}
    assert conflicts(left, {1: 'Kilogram', 9: 'Sini Large', 31: 'Birchiko Small'}, clean) == {}
    assert conflicts(left, {1: 'Kilogram', 9: 'Sini Medium', 31: 'Birchiko Small'}, clean) == {
        9: ('Sini Large', 'Sini Medium')}


@pytest.mark.requires_s3
def test_the_conflicting_codes_are_these_seven():
    """The source fact: what each file calls the seven codes.  No library code."""
    s9, cf = value_labels(HARVEST, 's9q05b'), value_labels(FACTORS, 'unit_cd')
    assert len(set(s9) & set(cf)) == 62
    assert {c: (s9[c], cf[c]) for c in CONFLICTS} == CONFLICTS


@pytest.mark.requires_s3
def test_the_library_folds_every_other_shared_code_and_none_of_the_seven(ethiopia):
    """Codes only: how the library spells a unit may change, which pairs it folds may not."""
    s9, cf = value_labels(HARVEST, 's9q05b'), value_labels(FACTORS, 'unit_cd')
    assert set(conflicts(s9, cf, ethiopia._clean_unit_label)) == set(CONFLICTS)


@pytest.mark.requires_s3
def test_sini_is_the_one_conflict_between_two_stated_sizes(ethiopia):
    found = conflicts(value_labels(HARVEST, 's9q05b'), value_labels(FACTORS, 'unit_cd'),
                      ethiopia._clean_unit_label)
    two_sizes, one_size = {}, {}
    for code, names in found.items():
        (base, a), (other, b) = map(base_and_size, names)
        if base == other:
            (two_sizes if a and b else one_size)[code] = (a, b)
    assert two_sizes == {172: ('Large', 'Medium')}
    assert one_size == {113: (None, 'Large')}


@pytest.mark.requires_s3
def test_how_many_harvest_lines_the_conflict_touches():
    d = get_dataframe(countries_root() / HARVEST, convert_categoricals=False, missing_codes=False)
    codes = d.loc[d['s9q05a'] > 0, 's9q05b']
    assert {c: int((codes == c).sum()) for c in CONFLICTS} == LINES


def factor_table(ethiopia, **kw):
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore', message='.*DISAGREE on.*')
        return ethiopia.crop_conversion_factors(**kw)


def cleaned_names(ethiopia):
    return {c: tuple(ethiopia._clean_unit_label(pd.Series(names, dtype='string')))
            for c, names in CONFLICTS.items()}


def test_the_names_that_take_a_factor_are_section_9s(ethiopia):
    names = cleaned_names(ethiopia)
    assert ethiopia.CROP_CF_HARVEST_NAMES == {'2021-22': {c: names[c][0] for c in RULED}}


@pytest.mark.requires_s3
@pytest.mark.parametrize('kw', [{}, {'by_code': False}, {'region': True}],
                         ids=['default', 'by_label', 'by_region'])
def test_each_ruled_name_carries_every_factor_of_its_code(ethiopia, kw):
    """Same crops, same regions, same kilograms; 43 and 172 stay without."""
    table = factor_table(ethiopia, waves='2021-22', **kw).reset_index('u')
    for code, (harvest, factor) in cleaned_names(ethiopia).items():
        mine, theirs = (table[table['u'].eq(u)] for u in (harvest, factor))
        if code not in RULED:
            assert mine.empty, code
            continue
        assert len(theirs), code
        pd.testing.assert_series_equal(mine['KgFactor'].sort_index(), theirs['KgFactor'].sort_index())
        assert set(mine['Source']) == {f'WB Crop_CF Wave 5, unit code {code} ({factor})'}
        assert set(theirs['Source']) == {'WB Crop_CF Wave 5'}


@pytest.mark.requires_s3
def test_no_other_wave_gains_a_name(ethiopia, monkeypatch):
    """In 2013-14 Zelela and Bunch are two units, each with its own factors."""
    others = [t for t in ethiopia.CROP_CF_FILES if t != '2021-22']
    served = factor_table(ethiopia, waves=others)
    assert not served['Source'].str.contains('unit code').any()
    monkeypatch.setattr(ethiopia, 'CROP_CF_HARVEST_NAMES', {})
    pd.testing.assert_frame_equal(served, factor_table(ethiopia, waves=others))


@pytest.mark.requires_s3
def test_a_harvest_takes_the_factor_of_its_code_only_where_ruled(ethiopia):
    """A crop the factor file weighs, once under each file's name for the unit."""
    table = factor_table(ethiopia, waves='2021-22')
    keys = table.index.to_frame(index=False)
    rows = []
    for code, (harvest, factor) in cleaned_names(ethiopia).items():
        k = keys[keys['u'].eq(factor)]
        assert k.empty == (code == 5), code             # the file weighs no crop in code 5
        rows += [dict(k.iloc[0], u=u, side=side, code=code) for side, u in
                 (('harvest', harvest), ('factor', factor)) if len(k)]
    cp = pd.DataFrame(rows)
    cp['i'], cp['plot_id'], cp['Quantity'] = [str(n) for n in range(len(cp))], '1', 2.0
    cp = cp.set_index(['t', 'i', 'plot_id', 'j', 'u'])
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        out = harvest_kg_factors(cp, shipped_factors=table)
    assert list(out.index.get_level_values('u')) == list(cp.index.get_level_values('u'))
    kg = pd.Series(out['kg_shipped'].to_numpy(),
                   index=pd.MultiIndex.from_frame(cp[['code', 'side']])).unstack()
    assert kg['factor'].notna().all()
    assert set(kg.index[kg['harvest'].notna()]) == RULED
    assert (kg['harvest'].dropna() == kg['factor'][kg['harvest'].notna()]).all()


@pytest.mark.requires_s3
def test_a_confirmed_synonym_does_take_one(ethiopia):
    """The other side of the rule: spelled differently in the two files, one unit."""
    s9, cf = value_labels(HARVEST, 's9q05b'), value_labels(FACTORS, 'unit_cd')
    clean = ethiopia._clean_unit_label
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore', message='.*DISAGREE on.*')
        weighed = set(ethiopia.crop_conversion_factors(waves='2021-22').index.get_level_values('u'))
    for code in (3, 31):                                # Quintal / Quntal, Birchiko (Small)
        assert s9[code] != cf[code]
        name, = set(clean(pd.Series([s9[code], cf[code]], dtype='string')))
        assert name in weighed
