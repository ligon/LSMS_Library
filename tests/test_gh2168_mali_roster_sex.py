"""Mali 2018-19 serves the roster's women as ``F`` (GH #2168).

``s01_me_mli2018.dta`` labels ``s01q01`` ``{1: 'Masculin', 2: 'f'}``: the
female label is cut at its first non-ASCII character, the same producer-side
truncation as the wave's ``'f'`` (fevrier) month and its four Relationship
labels (GH #801).  The wave formatter accepted only ``Féminin``, so every one
of the 23,357 women and girls in the file was served ``Sex`` NA and dropped out
of ``household_characteristics``.  ``Sex`` now accepts the delivered ``'f'``,
matched exactly as spelled; the numeric codes stay accepted, and any other
value is still NA.

Three tiers:

* the formatter itself, data-free;
* ``Wave.grab_data('household_roster')`` with the reader replaced by invented
  frames, read as labels and as codes, through ``roster_to_characteristics``;
* (``requires_s3``) the real files: every Mali wave's raw ``1`` / ``2`` codes
  reconcile to the served ``M`` / ``F``, at the Wave and at the Country API,
  before any residence or age filter.
"""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import data_root
from lsms_library.transformations import roster_to_characteristics

WAVE = '2018-19'


def _sex():
    return Country('Mali', preload_panel_ids=False)[WAVE].formatting_functions['Sex']


@pytest.mark.parametrize('value, want', [
    ('Masculin', 'M'),
    ('f', 'F'),            # the label the file delivers for code 2
    ('Féminin', 'F'),      # the full label, kept
    (1, 'M'),
    (2, 'F'),
    # Decoys: a case-fold or a prefix rule would turn each of these into F or M.
    ('F', None),
    ('Femme', None),
    ('fils', None),
    ('féminin', None),
    ('m', None),
    ('missing', None),     # the file's label for -999999999
    (3, None),
    (-999999999, None),
    (np.nan, None),
])
def test_the_2018_formatter_accepts_the_delivered_label_and_nothing_looser(value, want):
    got = _sex()(value)
    if want is None:
        assert got is None or pd.isna(got), (value, got)
    else:
        assert got == want, (value, got)


# -- the wave read, with invented files --------------------------------------

_LABELLED = ['Masculin', 'f', 'f',      # household 1: a man and two women
             'f',                       # household 2: one woman, alone
             'Masculin', 'F', 'Femme', 'fils', 'missing']   # household 3
_CODES = [1, 2, 2,
          2,
          1, 3, -999999999, 0, np.nan]
_WANT = ['M', 'F', 'F',
         'F',
         'M', None, None, None, None]
_MENAGE = [1, 1, 1, 2, 3, 3, 3, 3, 3]


def _files(sex):
    n = len(sex)
    s01 = pd.DataFrame({
        'grappe': [7] * n, 'menage': _MENAGE, 's01q00a': list(range(1, n + 1)),
        's01q01': pd.Series(sex, dtype=object),
        's01q02': ['Chef de m'] + ['Fr'] * (n - 1),
        's01q04a': [40, 38, 10, 60, 30, 25, 20, 15, 5],
        's01q03a': [9999] * n, 's01q03b': ['Ne sait pas'] * n, 's01q03c': [9999] * n,
        's01q12': ['Oui'] * n,
    })
    s00 = pd.DataFrame({'grappe': [7, 7, 7], 'menage': [1, 2, 3],
                        's00q23a': ['2018-11-04T10:00:00'] * 3})
    return {'s01_me_mli2018.dta': s01, 's00_me_mli2018.dta': s00}


@pytest.fixture
def private_root(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()
    yield tmp_path
    data_root.cache_clear()


@pytest.mark.parametrize('sex', [_LABELLED, _CODES], ids=['labels', 'codes'])
def test_the_wave_serves_women_and_counts_them(sex, private_root, monkeypatch):
    files = _files(sex)
    reads = []

    def reader(path, *args, **kwargs):
        name = Path(path).name
        assert name in files, name
        reads.append(name)
        return files[name].copy()

    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    roster = Country('Mali', preload_panel_ids=False)[WAVE].grab_data('household_roster')
    assert sorted(set(reads)) == sorted(files)

    got = roster.reset_index().sort_values('pid', key=lambda s: s.astype(int))['Sex'].tolist()
    assert [None if pd.isna(x) else x for x in got] == _WANT

    warm = Country('Mali', preload_panel_ids=False)[WAVE].grab_data('household_roster')
    pd.testing.assert_frame_equal(roster, warm, check_exact=True)

    # Every F and M with an age is counted.  Before GH #2168 the woman who
    # lives alone took her household out of household_characteristics.
    hc = roster_to_characteristics(roster)
    female = hc[[c for c in hc.columns if c.startswith('F ')]].sum(axis=1)
    male = hc[[c for c in hc.columns if c.startswith('M ')]].sum(axis=1)
    by_hh = pd.DataFrame({'F': female, 'M': male}).groupby(level='i').sum()
    assert by_hh['F'].tolist() == [2, 1, 0]
    assert by_hh['M'].tolist() == [1, 0, 1]


# -- the real files ------------------------------------------------------------

#: wave -> (file under the wave's Data/, sex variable)
_RAW = {
    '2014-15': ('EACIIND_p1.dta', 's01q01'),
    '2017-18': ('eaci17_s01p1.dta', 's1q01'),
    '2018-19': ('s01_me_mli2018.dta', 's01q01'),
    '2021-22': ('s01_me_mli2021.dta', 's01q01'),
}


def _raw_codes(country, wave):
    fn, var = _RAW[wave]
    path = country[wave].file_path / 'Data' / fn
    codes = local_tools.get_dataframe(path, convert_categoricals=False)[var]
    codes = pd.to_numeric(codes, errors='coerce')
    return int((codes == 1).sum()), int((codes == 2).sum()), int(codes.notna().sum())


#: The Wave-tier spelling of each wave's ``Sex`` formatter.  2021-22's returns
#: ``m`` / ``f``, which the canonical spellings (``data_info.yml``) map to
#: ``M`` / ``F`` at the Country tier; the others return ``M`` / ``F``.
_WAVE_SPELLING = {'2021-22': ('m', 'f')}


def _served(sex, spelling=('M', 'F')):
    male, female = spelling
    return int((sex == male).sum()), int((sex == female).sum())


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', sorted(_RAW))
def test_raw_codes_reconcile_to_the_served_roster(wave):
    """Raw code 1 is served M and code 2 F, one for one, before any filter.

    The wave frame is the roster as read; the Country frame is after
    ``_finalize_result`` (canonical spellings, kinship), before the residence
    and age filters of ``household_characteristics``.
    """
    country = Country('Mali')
    male, female, coded = _raw_codes(country, wave)
    assert male and female and male + female == coded, (wave, male, female, coded)

    w = country[wave].grab_data('household_roster')
    assert _served(w['Sex'], _WAVE_SPELLING.get(wave, ('M', 'F'))) == (male, female), wave

    served = country.household_roster(waves=[wave])['Sex']
    assert _served(served) == (male, female), wave
    assert int(served.isna().sum()) == len(served) - coded, wave


@pytest.mark.requires_s3
def test_household_characteristics_counts_women_in_every_wave():
    hc = Country('Mali').household_characteristics()
    female = hc[[c for c in hc.columns if c.startswith('F ')]].sum(axis=1)
    male = hc[[c for c in hc.columns if c.startswith('M ')]].sum(axis=1)
    share = (female.groupby(level='t').sum()
             / (female + male).groupby(level='t').sum())
    assert set(share.index) == set(_RAW)
    assert share.between(0.45, 0.55).all(), share.to_dict()
