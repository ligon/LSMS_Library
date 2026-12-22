"""GH #1235: Cote d'Ivoire 2018-19 s16bq03a code 350 is decoded to missing.

Maintainer ruling Q6 (b), 2026-12-20: tier B.  ``CotedIvoire/_/missing_codes.yml``
names the one code, the one variable and the one file.  350 has no value label
(the variable's label set names only ``.a`` and ``.n``) and the CAPI form gives
the question no default or bound, so the evidence is the unit and purchase
columns of the same lines (``CotedIvoire/_/CONTENTS.org``, 2026-12-20).

The quantity bought (s16bq09a) and received (s16bq07a) are not decided, and
neither is the 2021-22 file.

Mutants this file kills (measured, ledger ``sweep-ehcvm-a-20261220.md``): the
decision removed; the code written as 351; the decision moved to s16bq09a; the
decision copied to the 2021-22 file.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import missing_codes as mc
from lsms_library.paths import countries_root


FILE = '2018-19/Data/Menage/s16b_me_CIV2018.dta'
FILE_2021 = '2021-22/Data/s16b_me_civ2021.dta'


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


def test_the_decision_is_one_code_on_one_variable():
    path = countries_root() / 'CotedIvoire' / '_' / mc.CURATED_FILE
    # GH #2161 (2026-12-21) added decisions of its own to this file; this
    # test is about the #1235 decision alone.
    decisions = [d for d in mc.load_decisions(path)
                 if not any('#2161' in ev['locator'] for ev in d.evidence)]
    assert [(d.file, d.variable, d.codes, d.meanings, d.tier) for d in decisions] == [
        (FILE, 's16bq03a', (350,), ('missing',), 'B')]
    kinds = {ev['kind'] for ev in decisions[0].evidence}
    assert {'mass-point', 'questionnaire', 'issue'} <= kinds


def _lines():
    return pd.DataFrame({
        's16bq03a': [350., 349., 351., 3.5, 1., np.nan, 350.],
        's16bq07a': [350., 0., 0., 0., 0., 0., np.nan],
        's16bq09a': [50., 350., 0., 0., 350., 0., 100.],
    })


def test_only_the_quantity_used_is_decoded():
    lines = _lines()
    out, mask, reports = mc.decode(lines, 'CotedIvoire', FILE)
    assert out['s16bq03a'].isna().tolist() == [True, False, False, False, False, True, True]
    pd.testing.assert_series_equal(out['s16bq07a'], lines['s16bq07a'])
    pd.testing.assert_series_equal(out['s16bq09a'], lines['s16bq09a'])
    assert [(r['variable'], r['code'], r['cells'], r['tier']) for r in reports] == [
        ('s16bq03a', 350, 2, 'B')]
    assert lines['s16bq03a'].eq(350).sum() == 2, 'decode must not touch its input'


def test_a_label_read_is_decoded_too():
    """plot_inputs.py reads the file twice, once with convert_categoricals=True.
    The variable's only labels are extended missing values, so its categories
    stay numbers there and 350 is still found."""
    lines = _lines()
    lines['s16bq03a'] = lines['s16bq03a'].astype('category')
    out, _, reports = mc.decode(lines, 'CotedIvoire', FILE)
    assert out['s16bq03a'].isna().tolist() == [True, False, False, False, False, True, True]
    assert [(r['code'], r['cells']) for r in reports] == [(350, 2)]


def test_the_2021_file_is_not_decided():
    lines = _lines()
    out, _, reports = mc.decode(lines, 'CotedIvoire', FILE_2021)
    pd.testing.assert_frame_equal(out, lines)
    assert reports == []


@pytest.mark.requires_s3
def test_the_held_file():
    """On the released file: every 350 of s16bq03a, and nothing else, is NA
    after the read; the other quantities read the same either way."""
    from lsms_library.local_tools import get_dataframe
    fn = countries_root() / 'CotedIvoire' / FILE
    native = get_dataframe(fn, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(fn, convert_categoricals=False)
    n350 = int(native['s16bq03a'].eq(350).sum())
    applied = native['s16bq02'].eq(1)
    assert int((native['s16bq03a'].eq(350) & applied).sum()) == 4444
    assert int(served['s16bq03a'].eq(350).sum()) == 0
    assert int(served['s16bq03a'].isna().sum()) == int(native['s16bq03a'].isna().sum()) + n350
    other = ~native['s16bq03a'].eq(350)
    pd.testing.assert_series_equal(served.loc[other, 's16bq03a'], native.loc[other, 's16bq03a'])
    for col in ('s16bq07a', 's16bq09a'):
        pd.testing.assert_series_equal(served[col], native[col])
