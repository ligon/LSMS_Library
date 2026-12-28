"""GH #1989 -- Uganda plot_inputs reads the AGSEC4A seed purchase question.

From 2011-12 on the visit-A seed maps named no ``purchased`` field, so every
visit-A seed row was served ``Purchased = NA`` although AGSEC4A asks Q10, "Did
you purchase any seeds/seedlings for this crop?" (1 Yes / 2 No) in every wave.
The maps now read ``a4aq10`` (2011-12 to 2015-16) and ``s4aq10`` (2018-19,
2019-20).  A "No" is served ``False``, an unanswered question ``NA``.

Tiers: config pins and a synthetic build (always run); the held AGSEC4A files
(credential gated): per-wave counts, and every column but ``Purchased``
unchanged.
"""
from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

Q10 = {'2009-10': 'a4aq10', '2010-11': 'a4aq10', '2011-12': 'a4aq10',
       '2013-14': 'a4aq10', '2015-16': 'a4aq10', '2018-19': 's4aq10',
       '2019-20': 's4aq10'}

# Visit-A seed rows served by plot_inputs_for_wave on the held AGSEC4A, with
# Purchased True / False / NA.  Measured 2026-12-18.  The raw Q10 counts
# (1 / 2) are 2,498 / 4,448, 2,123 / 4,615, 1,708 / 4,567, 1,375 / 3,793 and
# 1,203 / 4,412; the 2011-12 gap is the existing de-dup collapse.
SERVED = {'2011-12': (2493, 4444, 3992), '2013-14': (2123, 4615, 3812),
          '2015-16': (1708, 4567, 4548), '2018-19': (1375, 3793, 3490),
          '2019-20': (1203, 4412, 2811)}


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_1989', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC4A')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


@pytest.mark.parametrize('wave', sorted(Q10))
def test_every_wave_reads_q10(wave):
    assert ug.INPUT_COLMAPS[wave]['seed']['purchased'] == Q10[wave]


def test_a_no_survives_separately_from_missing():
    crop = next(iter(ug._crop_label_map()))
    unit = next(iter(ug._harvest_unit_map()))
    n = 5
    a = pd.DataFrame({'HHID': ['1000000001'] * n, 'parcelID': [1] * n,
                      'plotID': list(range(1, n + 1)), 'cropID': [crop] * n,
                      'a4aq11a': [2.0] * n, 'a4aq11b': [unit] * n,
                      'a4aq13': [1] * n, 'a4aq10': [1, 2, np.nan, 2, 7],
                      'a4aq15': [np.nan] * n, 'a4aq3': [np.nan] * n})
    out = ug.plot_inputs_for_wave('2011-12', None, None, a, ug.INPUT_COLMAPS['2011-12'],
                                  source_refs={'seed': 'synthetic:4A'})
    got = out.reset_index().set_index('plot_id')['Purchased']
    assert str(got.dtype) == 'boolean'
    assert got['1000000001-1-1'] == True  # noqa: E712
    assert got['1000000001-1-2'] == False  # noqa: E712
    assert got['1000000001-1-4'] == False  # noqa: E712
    assert pd.isna(got['1000000001-1-3']) and pd.isna(got['1000000001-1-5'])


def _raw(wave):
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / wave / 'Data'
    path = base / 'Agric' / 'agsec4a.dta' if wave == '2019-20' else base / 'AGSEC4A.dta'
    return get_dataframe(str(path), convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(SERVED))
def test_held_q10_is_served_and_nothing_else_moves(wave):
    df4a = _raw(wave)
    cm = ug.INPUT_COLMAPS[wave]
    old = copy.deepcopy(cm)
    del old['seed']['purchased']
    refs = {'seed': f'synthetic:{wave}:4A'}
    new_ = ug.plot_inputs_for_wave(wave, None, None, df4a, cm, source_refs=refs)
    old_ = ug.plot_inputs_for_wave(wave, None, None, df4a, old, source_refs=refs)
    p = new_['Purchased']
    assert (int((p == True).sum()), int((p == False).sum()), int(p.isna().sum())) \
        == SERVED[wave]  # noqa: E712
    assert old_['Purchased'].isna().all()
    pd.testing.assert_frame_equal(new_.drop(columns='Purchased'),
                                  old_.drop(columns='Purchased'))
