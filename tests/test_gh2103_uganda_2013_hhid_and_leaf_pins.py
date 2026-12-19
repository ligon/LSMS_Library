"""GH #2103 -- Uganda 2013-14 plot_features: the hh comment, and the leaf pins.

The 2013-14 ``plot_features.py`` comment called AGSEC2A's integer ``HHID`` an
"internal section index" that does not match ``sample()``.  It is the same
household id as ``hh``, stored as an integer: ``uganda._format_agsec_hhid``
decodes it reversibly.  The comment now says so and separates that within-wave
formatting from cross-wave linkage (``updated_ids``).  The wrapper still reads
``hh`` and its output is unchanged.

Editing the script changes its bytes, and ``data_scheme.yml``'s
``Independent Wave Leaves`` pins every plot_features wave script by sha256: a
stale pin silently stops that wave being admitted to the owned publication
path (``_OwnedWaveScope.admits``).  So every pin must equal its script.
"""
from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path

import pytest
import yaml

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

UGA = countries_root() / 'Uganda'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2103', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC2A/2B')


class _TagTolerantLoader(yaml.SafeLoader):
    """data_scheme.yml uses custom tags (``!make``) irrelevant to the pins."""


_TagTolerantLoader.add_multi_constructor(
    '!', lambda loader, suffix, node: None)


def _pins():
    scheme = yaml.load((UGA / '_' / 'data_scheme.yml').read_text(), Loader=_TagTolerantLoader)
    return scheme['Independent Wave Leaves']['plot_features']['scripts']


@pytest.mark.parametrize('wave', sorted(_pins()))
def test_every_plot_features_pin_matches_its_script(wave):
    script = UGA / wave / '_' / 'plot_features.py'
    assert hashlib.sha256(script.read_bytes()).hexdigest() == _pins()[wave]


def test_2013_14_comment_no_longer_calls_hhid_a_section_index():
    text = (UGA / '2013-14' / '_' / 'plot_features.py').read_text()
    assert 'internal section index' not in text
    assert '_format_agsec_hhid' in text and "hhid          = 'hh'" in text


def test_the_decode_is_the_recorded_form():
    import pandas as pd
    got = ug._format_agsec_hhid(pd.Series([1100401, 1020401]), '2013-14').tolist()
    assert got == ['H00110-04-01', 'H00102-04-01']


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('name, rows', [('AGSEC2A', 4142), ('AGSEC2B', 1294)])
def test_held_hhid_decodes_to_hh_on_every_row(name, rows):
    from lsms_library.local_tools import get_dataframe
    df = get_dataframe(str(UGA / '2013-14' / 'Data' / f'{name}.dta'),
                       convert_categoricals=False)
    assert len(df) == rows
    decoded = ug._format_agsec_hhid(df['HHID'], '2013-14').astype(str)
    assert (decoded == df['hh'].astype(str)).all()
