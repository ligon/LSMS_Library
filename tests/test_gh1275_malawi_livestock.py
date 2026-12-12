"""GH #1275 (R22 a): Malawi 2024-25 livestock from Module R1.

Invented inputs only.  The driver is run as its own ``__main__``; the frame it
would write is captured.  IHS6 owns the shared refreshment interview, code 318
is served as ``Other``, unchanged codes keep their shared species label, and a
blank amount stays blank.
"""
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import local_tools

MALAWI = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi'
WAVE = '2024-25'
DRIVER = MALAWI / WAVE / '_/livestock.py'
XS, PN = 'Cross_Sectional', 'Panel'
NAN = float('nan')
FIELDS = ['ag_r0a', 'ag_r01', 'ag_r02', 'ag_r04', 'ag_r07', 'ag_r10', 'ag_r16']


def _r1(key, rows):
    return pd.DataFrame(rows, columns=[key, *FIELDS]).assign(ag_r00=1, ag_r01_oth=pd.NA)


def _files():
    return {
        f'{XS}/hh_mod_a_filt.dta': pd.DataFrame({'case_id': ['shared', 'own']}),
        f'{PN}/hh_mod_a_filt_24.dta': pd.DataFrame({
            'y5_hhid': ['retained', 'refresh'], 'y4_hhid': ['old', None],
            'case_id': ['baseline', 'shared']}),
        f'{XS}/ag_mod_r1.dta': _r1('case_id', [
            ('shared', 303, 1, 2, 90000, 1, 0, 0),         # Cow
            ('shared', 318, 1, NAN, NAN, NAN, NAN, NAN),   # Other (Specify), nothing else
            ('own', 302, 1, 1, 50000, 0, 1, 0),            # Steer, not Steer/Heifer
            ('own', 3410, 2, 3, NAN, NAN, NAN, NAN),       # Heifer, kept on a count
            ('own', 3413, 1, NAN, NAN, NAN, NAN, NAN),     # Beekeeping, no amounts
            ('own', 307, 2, 0, NAN, 0, 0, 0),              # not held: dropped
        ]),
        f'{PN}/ag_mod_r1_24.dta': _r1('y5_hhid', [
            ('retained', 3310, 1, 7, 3000, 5, 2, 1),       # Chicken (shared label)
            ('refresh', 303, 1, 9, 9, 9, 9, 9),            # the IHS6 interview's Panel copy
        ]),
    }


@pytest.fixture
def modern_r1(monkeypatch):
    from lsms_library.countries.Malawi._ import malawi

    files = _files()

    def read(path, **kwargs):
        key = Path(path).resolve().relative_to(MALAWI / WAVE / 'Data').as_posix()
        return files[key].copy(deep=True)

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setitem(sys.modules, 'malawi', malawi)
    malawi._ihps24_refreshed.cache_clear()
    try:
        yield files
    finally:
        malawi._ihps24_refreshed.cache_clear()


def _run(monkeypatch):
    writes = []

    def take(frame, filename):
        assert filename == 'livestock.parquet'
        writes.append(frame.copy(deep=True))

    monkeypatch.setattr(local_tools, 'to_parquet', take)
    runpy.run_path(str(DRIVER), run_name='__main__')
    [written] = writes
    return written


def test_labels_ownership_and_blanks(modern_r1, monkeypatch):
    out = _run(monkeypatch)
    assert list(out.index.names) == ['t', 'i', 'animal'] and out.index.is_unique
    rows = out.droplevel('t')
    assert set(rows.index) == {('cs-24-shared', 'Cow'), ('cs-24-shared', 'Other'),
                               ('cs-24-own', 'Steer'), ('cs-24-own', 'Heifer'),
                               ('cs-24-own', 'Beekeeping'), ('retained', 'Chicken')}
    other = rows.loc[('cs-24-shared', 'Other')]
    assert bool(other['RaisedOrOwned'])
    assert other[['HeadCount', 'HeadAcquired', 'HeadSold', 'ValuePerAnimal',
                  'HeadCount12MonthsAgo']].isna().all()
    assert rows.loc[('cs-24-shared', 'Cow'), 'HeadCount'] == 2
    assert rows.loc[('cs-24-own', 'Steer'), 'HeadSold'] == 0
    assert not bool(rows.loc[('cs-24-own', 'Heifer'), 'RaisedOrOwned'])
    assert rows.loc[('retained', 'Chicken'), 'HeadCount12MonthsAgo'] == 5
    assert list(out.columns) == ['HeadCount', 'HeadAcquired', 'HeadSold', 'ValuePerAnimal',
                                 'HeadCount12MonthsAgo', 'RaisedOrOwned']


@pytest.mark.parametrize('case, message', [
    ('outside-cover', 'livestock has a record outside its own cover'),
    ('unlabelled-code', 'blank or unlabelled ag_r0a code'),
    ('blank-code', 'blank or unlabelled ag_r0a code'),
    # MW24 review F1: assemble_livestock group-sums (t, i, animal), so a
    # repeated record was served as one row with its counts added.
    ('repeated-code', r'repeats a \(household, ag_r0a\) record'),
    ('repeated-code-panel', r'repeats a \(household, ag_r0a\) record'),
])
def test_changed_release_fails_rather_than_shrinks(modern_r1, monkeypatch, case, message):
    xs = modern_r1[f'{XS}/ag_mod_r1.dta']
    pn = modern_r1[f'{PN}/ag_mod_r1_24.dta']
    if case == 'outside-cover':
        xs.loc[0, 'case_id'] = 'stranger'
    elif case == 'unlabelled-code':
        xs.loc[0, 'ag_r0a'] = 305
    elif case == 'blank-code':
        xs['ag_r0a'] = xs['ag_r0a'].astype('Float64')
        xs.loc[5, 'ag_r0a'] = pd.NA
    elif case == 'repeated-code':
        # the same household and code with different answers
        xs.loc[len(xs)] = xs.loc[0].copy()
        xs.loc[len(xs) - 1, 'ag_r02'] = 5
    else:
        pn.loc[len(pn)] = pn.loc[0].copy()
    with pytest.raises(ValueError, match=message):
        _run(monkeypatch)


def test_a_repeat_only_on_the_omitted_panel_copy_is_not_a_repeat(modern_r1, monkeypatch):
    """The refreshment interview's Panel copy is omitted in full before the
    check, so its own repeats cannot fail the IHS6 interview."""
    pn = modern_r1[f'{PN}/ag_mod_r1_24.dta']
    pn.loc[len(pn)] = pn.loc[1].copy()
    out = _run(monkeypatch)
    assert ('retained', 'Chicken') in set(out.droplevel('t').index)
