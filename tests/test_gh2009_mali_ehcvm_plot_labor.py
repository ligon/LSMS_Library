"""Mali EHCVM ``plot_labor`` from the s16a parcel file (GH #2009).

``mali.ehcvm_plot_labor`` serves, per parcel, a ``family`` row whose
``PersonDays`` is the sum of the members' day cells (16A.33/35/37) and a
``hired`` row whose ``Wage`` is the sum of the totals paid to the non-family
categories (16A.39/41/43, the ``c`` cells) and whose ``PersonDays`` is the sum
of workers x days (``a x b``) over the categories, as Burkina Faso and Niger
serve (maintainer ruling Q1 (a), 2026-12-20, against the printed form's
"jours total"; ``Mali/_/CONTENTS.org``).  A category with a blank ``a`` or ``b``
adds nothing.  A Wage of 0 is an answer (unpaid help) and is kept; nothing is
masked as a missing-value code.

The wiring adds two wave targets to the country ``plot_labor`` rule, so the
Makefile's operational digest moved and both reviewed pins were renewed.
``test_crop_make_pin_matches_the_makefile`` keeps ``country._MALI_CROP_MAKE_DIGEST``
with the file: a stale pin silently disowns the strict four-Wave
``crop_production`` route.

Mutants this file kills (measured, ledger ``sweep-ehcvm-a-20261220.md``):
serving ``b`` alone or ``a`` alone as hired PersonDays; treating a blank ``b``
as 0 days; dropping Wage-0 rows; reusing the EAC-I sentinel mask; keeping the
2021-22 placeholder rows; a stale digest pin.
"""
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

MALI = Path(countries_root()) / 'Mali'


@pytest.fixture
def mali(monkeypatch):
    repo = Path(__file__).resolve().parents[1]
    assert Path(ll.__file__).resolve().is_relative_to(repo), ll.__file__
    source = repo / 'lsms_library/countries/Mali/_/mali.py'
    spec = importlib.util.spec_from_file_location('mali_2009_actual_source', source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.chdir(source.parent)
    return module


def _s16a(rows):
    """A synthetic s16a frame: two family slots per phase, two categories."""
    cols = ['grappe', 'menage', 's16aq02', 's16aq03']
    for q in ('33', '35', '37'):
        cols += [f's16aq{q}a_{k}' for k in (1, 2)] + [f's16aq{q}b_{k}' for k in (1, 2)]
    for q in ('39', '41', '43'):
        for x in 'abc':
            cols += [f's16aq{q}{x}_{k}' for k in (1, 2)]
    base = {c: np.nan for c in cols}
    df = pd.DataFrame([dict(base, **r) for r in rows], columns=cols, dtype='float64')
    return df.astype({'grappe': 'int64', 'menage': 'int64'})


def test_family_days_and_hired_pay(mali):
    src = _s16a([
        # parcel 1_1: two members, 10 + 5 days at preparation, 3 at harvest;
        # 4 men for 2 "jours", paid 8,000; 3 women for 1, unpaid (0);
        # 5 men at harvest with no days answered (adds no days)
        dict(grappe=7, menage=2, s16aq02=1, s16aq03=1, s16aq33b_1=10, s16aq33b_2=5, s16aq37b_1=3,
             s16aq39a_1=4, s16aq39b_1=2, s16aq39c_1=8000, s16aq41a_2=3, s16aq41b_2=1, s16aq41c_2=0,
             s16aq43a_1=5),
        # parcel 1_2: no labour at all
        dict(grappe=7, menage=2, s16aq02=1, s16aq03=2),
        # parcel 2_1: unpaid help only (a total of 99 days is an answer, not a code)
        dict(grappe=7, menage=2, s16aq02=2, s16aq03=1, s16aq35b_1=99, s16aq43a_1=2, s16aq43b_1=1,
             s16aq43c_1=0),
        # parcel 2_2: 2 men for 3 days, no pay answered: a hired row, Wage NA
        dict(grappe=7, menage=2, s16aq02=2, s16aq03=2, s16aq39a_1=2, s16aq39b_1=3),
        # parcel 3_1: a worker count with no days and no pay: nothing to serve
        dict(grappe=7, menage=2, s16aq02=3, s16aq03=1, s16aq39a_1=5),
    ])
    got = mali.ehcvm_plot_labor(src, '2018-19')
    assert got.index.names == ['t', 'i', 'plot_id', 'source']
    assert list(got.columns) == ['PersonDays', 'Wage']
    assert (got.dtypes == np.float64).all()
    i = mali.ehcvm_household_ids(src.iloc[:1], wave='2018-19').iloc[0]
    want = pd.DataFrame(
        [('2018-19', i, '1_1', 'family', 18.0, np.nan),
         ('2018-19', i, '1_1', 'hired', 4 * 2 + 3 * 1.0, 8000.0),
         ('2018-19', i, '2_1', 'family', 99.0, np.nan),
         ('2018-19', i, '2_1', 'hired', 2 * 1.0, 0.0),
         ('2018-19', i, '2_2', 'hired', 2 * 3.0, np.nan)],
        columns=['t', 'i', 'plot_id', 'source', 'PersonDays', 'Wage'],
    ).set_index(['t', 'i', 'plot_id', 'source'])
    pd.testing.assert_frame_equal(got, want, check_index_type=False)


def test_2021_drops_placeholders_and_uses_its_namespace(mali):
    src = _s16a([
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=1, s16aq33b_1=4),
        # a non-farming household's placeholder row: no field, no parcel
        dict(grappe=1, menage=2, s16aq33b_1=7, s16aq39c_1=500),
    ])
    got = mali.ehcvm_plot_labor(src, '2021-22')
    assert len(got) == 1
    assert got.index.get_level_values('i')[0].startswith('EHCVM21_')
    assert got['PersonDays'].iloc[0] == 4.0


def test_a_repeated_parcel_is_refused(mali):
    src = _s16a([dict(grappe=1, menage=1, s16aq02=1, s16aq03=1, s16aq33b_1=4)] * 2)
    with pytest.raises(AssertionError, match='repeated'):
        mali.ehcvm_plot_labor(src, '2018-19')


def test_crop_make_pin_matches_the_makefile():
    makefile = MALI / '_' / 'Makefile'
    digest = country._wave_leaf_make_digest(makefile)
    assert country._MALI_CROP_MAKE_DIGEST == digest
    leaves = load_yaml(MALI / '_' / 'data_scheme.yml')['Independent Wave Leaves']['plot_features']
    assert leaves['make'] == digest


def test_every_wave_declares_plot_labor_and_the_rule_needs_all_four():
    waves = ['2014-15', '2017-18', '2018-19', '2021-22']
    for w in waves:
        assert (MALI / w / '_' / 'plot_labor.py').exists(), w
    rule = [l for l in (MALI / '_' / 'Makefile').read_text().splitlines()
            if l.startswith('$(VAR_DIR)/plot_labor.parquet:')]
    assert len(rule) == 1
    for w in waves:
        assert f'../{w}/_/plot_labor.parquet' in rule[0], w
