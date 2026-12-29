"""GH #1235: Cote d'Ivoire 2018-19 s16bq03a code 350 is decoded to missing.

Maintainer ruling Q6 (b), 2026-12-20: tier B.  ``CotedIvoire/_/missing_codes.yml``
names the one code, the one variable and the one file.  350 has no value label
(the variable's label set names only ``.a`` and ``.n``) and the CAPI form gives
the question no default or bound, so the evidence is the unit and purchase
columns of the same lines (``CotedIvoire/_/CONTENTS.org``, 2026-12-20).

The quantity received (s16bq07a) is not decided, and neither is the 2021-22 file.

GH #2426 (maintainer ruling 2026-12-24, with GH #2214): the gram fillers of the same file
are decoded too, s16bq03a 3,650 and s16bq09a 3,600.  Each is the smallest value of its
column in grams and occurs in no other unit, so the unconditional decision reaches gram
lines only; ``test_the_held_file`` pins that, so a file holding either value in another
unit fails here.  The gift quantity's 370 g, the same kind of floor, is not ruled and is
not decoded.

Mutants this file kills (measured, ledger ``sweep-ehcvm-a-20261220.md``): the
decision removed; the code written as 351; the decision moved to s16bq09a; the
decision copied to the 2021-22 file.  For GH #2426 (measured, ledger
``sweep-ehcvm-payments-20261223.md`` §9b): the 3,600 decision's code changed; the
3,650 decision moved to the gift quantity s16bq07a.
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
                 if not any('#2161' in ev['locator'] or '#2426' in ev['locator']
                            for ev in d.evidence)]
    assert [(d.file, d.variable, d.codes, d.meanings, d.tier) for d in decisions] == [
        (FILE, 's16bq03a', (350,), ('missing',), 'B')]
    kinds = {ev['kind'] for ev in decisions[0].evidence}
    assert {'mass-point', 'questionnaire', 'issue'} <= kinds


def test_the_gram_fillers_are_two_codes_on_two_variables():
    path = countries_root() / 'CotedIvoire' / '_' / mc.CURATED_FILE
    decisions = [d for d in mc.load_decisions(path)
                 if any('#2426' in ev['locator'] for ev in d.evidence)]
    assert [(d.file, d.variable, d.codes, d.meanings, d.tier, d.when) for d in decisions] == [
        (FILE, 's16bq03a', (3650,), ('missing',), 'B', None),
        (FILE, 's16bq09a', (3600,), ('missing',), 'B', None)]
    for d in decisions:
        assert {'mass-point', 'questionnaire', 'issue'} <= {ev['kind'] for ev in d.evidence}


def test_each_filler_is_decoded_in_its_own_column_only():
    lines = pd.DataFrame({
        's16bq03a': [3650., 3600., 3651., 350., 370.],
        's16bq07a': [3650., 3600., 370., 0., 370.],
        's16bq09a': [3650., 3600., 3599., 350., np.nan],
    })
    out, _, reports = mc.decode(lines, 'CotedIvoire', FILE)
    assert out['s16bq03a'].isna().tolist() == [True, False, False, True, False]
    assert out['s16bq09a'].isna().tolist() == [False, True, False, False, True]
    pd.testing.assert_series_equal(out['s16bq07a'], lines['s16bq07a'])
    assert sorted((r['variable'], r['code'], r['cells']) for r in reports) == [
        ('s16bq03a', 350, 1), ('s16bq03a', 3650, 1), ('s16bq09a', 3600, 1)]
    out, _, reports = mc.decode(lines, 'CotedIvoire', FILE_2021)
    pd.testing.assert_frame_equal(out, lines)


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
    """On the released file: every 350 and 3,650 of s16bq03a and every 3,600 of s16bq09a,
    and nothing else, is NA after the read; the fillers sit on gram lines only; the gift
    quantity reads the same either way."""
    from lsms_library.local_tools import get_dataframe
    fn = countries_root() / 'CotedIvoire' / FILE
    native = get_dataframe(fn, convert_categoricals=False, missing_codes=False)
    served = get_dataframe(fn, convert_categoricals=False)
    applied = native['s16bq02'].eq(1)
    assert int((native['s16bq03a'].eq(350) & applied).sum()) == 4444
    used = native['s16bq03a'].isin([350, 3650])
    bought = native['s16bq09a'].eq(3600)
    assert int((native['s16bq03a'].eq(3650) & applied).sum()) == 109
    assert int((bought & applied).sum()) == 73
    # GH #2426: gram lines only (unit code 1, Gramme), so no other unit loses a quantity.
    assert native.loc[native['s16bq03a'].eq(3650), 's16bq03b'].eq(1).all()
    assert native.loc[bought, 's16bq09b'].eq(1).all()
    for col, decoded in (('s16bq03a', used), ('s16bq09a', bought)):
        assert served.loc[decoded, col].isna().all()
        pd.testing.assert_series_equal(served.loc[~decoded, col], native.loc[~decoded, col])
    pd.testing.assert_series_equal(served['s16bq07a'], native['s16bq07a'])
    for col in ('s16bq03b', 's16bq08', 's16bq09b', 's16bq09c'):
        pd.testing.assert_series_equal(served.loc[used | bought, col],
                                       native.loc[used | bought, col])
