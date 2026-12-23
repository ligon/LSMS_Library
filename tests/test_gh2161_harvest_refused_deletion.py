"""Refused harvest totals, registered as a deletion (GH #2161; ruling 2026-12-22, item D).

``ehcvm.harvest_totals`` refuses a harvest-from-dispositions total for a pair one of
whose disposition quantities was decoded from a missing-value code (ruling 2026-12-21).
The refusal used to be visible only in the wave parquet's ``attrs``; it is now a
``rows: 0`` registry entry in Benin and Cote d'Ivoire, whose ``inputs`` callable returns
the refused pairs' s16d records.  Tiers: the registry entry and the difference rule are
data-free; the counts need the source files (``requires_s3``).
"""
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.derivations import resolve_callable
from lsms_library.ehcvm import CODED_OPERAND, HARVEST_REFUSED_ATTR, harvest_totals

WAVE = '2021-22'
KEYS = {c: f'{c}::crop_production::harvest-from-dispositions-refused'
        for c in ('Benin', 'CotedIvoire')}
#: Refused pairs in 2021-22, measured cold (ledger §7): Benin 0 of 2 records with a
#: decoded operand, Cote d'Ivoire 3 of 9.  Benin's half cannot fail while Benin has
#: no refused pairs: without the decode its result is still empty (review 97cc294b,
#: finding 3).  Cote d'Ivoire's half does detect a lost decode (3 pairs become 2, and different ones).
REFUSED = {'Benin': set(),
           'CotedIvoire': {'E2_439011', 'E2_996003', 'E2_996008'}}


@pytest.mark.parametrize('country', sorted(KEYS))
def test_the_entry_is_a_deletion(country):
    rec = ll.Country(country).derivations()[KEYS[country]]
    assert rec.rows == 0 and list(rec.waves) == [WAVE]
    assert rec.resolve() is harvest_totals
    assert callable(resolve_callable(rec.inputs))
    tbl = ll.derivations(country)
    assert tbl.loc[KEYS[country], 'rows'] == '0'


def test_refused_pairs_are_the_difference_of_two_calls():
    """The callables take the refused pairs as those harvest_totals keeps without the
    coded_operand column and not with it.  On a synthetic frame that difference is
    exactly the refusals the function counts: a coded pair every other rule keeps (a), not
    a coded pair whose only positive disposition was the code (b, decoded to NA), and not
    an uncoded pair (c)."""
    lines = pd.DataFrame({'i': ['a', 'b', 'c'], 'crop': ['x', 'x', 'x'],
                          'Quantity': [float('nan')] * 3, 'finished': ['Oui'] * 3})
    disp = pd.DataFrame({'i': ['a', 'b', 'c'], 'crop': ['x', 'x', 'x']})
    for var, values in {'s16dq02': [5.0, float('nan'), 3.0], 's16dq03': [float('nan')] * 3,
                        's16dq05': [float('nan'), float('nan'), 1.0], 's16dq13': [float('nan')] * 3}.items():
        disp[f'{var}a'] = values
        disp[f'{var}b'] = ['Kg'] * 3
    disp[CODED_OPERAND] = [True, True, False]
    kept = harvest_totals(lines, disp.drop(columns=CODED_OPERAND)).index
    served = harvest_totals(lines, disp)
    assert list(kept.difference(served.index)) == [('a', 'x')]
    assert served.attrs[HARVEST_REFUSED_ATTR]['refused'] == 1


def _quiet(fn, *a, **k):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return fn(*a, **k)


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', sorted(KEYS))
def test_inputs_are_the_refused_pairs(country):
    c = ll.Country(country)
    raw = _quiet(c.derivation_inputs, KEYS[country], wave=WAVE)
    assert sorted(raw.index.get_level_values('i').astype(str)) == sorted(REFUSED[country])
    assert raw.index.is_unique
    operands = raw[[f'{v}a' for v in ('s16dq02', 's16dq03', 's16dq05', 's16dq13')]]
    # As recorded: each record shows the stored code the read decodes.
    assert operands.eq(9999).any(axis=1).all()


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', sorted(KEYS))
def test_served_table_names_the_deletion(country):
    from lsms_library.paths import data_root
    c = ll.Country(country)
    served = _quiet(c.crop_production)
    summary = served.attrs['derivations'][country][KEYS[country]]
    assert summary['rows'] == 0 and summary['in'] == 'crop_production'
    keys = served['Derivation'].astype('string').fillna('')
    assert not keys.str.contains(KEYS[country], regex=False).any()
    # The registry's count agrees with the build's own, on the wave parquet.
    wave = pd.read_parquet(data_root() / country / WAVE / '_' / 'crop_production.parquet')
    assert wave.attrs[HARVEST_REFUSED_ATTR]['refused'] == len(REFUSED[country])
