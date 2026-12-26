"""PR #2206 review, finding 2: Uganda's ``derivation_inputs`` must not depend on the cwd.

``get_categorical_mapping``'s default ``dirs`` (``./``, ``../../_/``) are
relative to the working directory.  ``uganda._harmonized_codes`` used them, so
the crop map behind ``inputs_seed_visit_b_repeat`` resolved only from a wave's
or the country's ``_/``, and ``Country('Uganda').derivation_inputs(
'Uganda::plot_inputs::seed-visit-b-repeat')`` raised ``KeyError: 'No table
harmonize_crop ...'`` from anywhere else.  The loaders now name Uganda's
``_/`` through ``countries_root()`` (``uganda._country_mapping_dirs``).

Tiers: the loaders and the layout they rely on (always run, config only); the
registered entries through ``Country.derivation_inputs`` from a neutral
directory (credential gated).
"""
from __future__ import annotations

import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

UGANDA = countries_root() / 'Uganda'
SEED_KEY = 'Uganda::plot_inputs::seed-visit-b-repeat'
SEED_HELD = {'2011-12': 27, '2013-14': 111, '2015-16': 83, '2018-19': 61, '2019-20': 185}  # 467

LOADERS = {
    'crop': ug._crop_label_map,
    'harvest_unit': ug._harvest_unit_map,
    'harvest_condition': ug._harvest_condition_map,
    'soil': lambda: ug._harmonized_codes('harmonize_soil', encoding='utf-8'),
    'unit_labels': ug.harmonized_unit_labels,
    'food_labels': ug.harmonized_food_labels,
}


def test_no_uganda_wave_carries_its_own_mapping():
    """The loaders read the COUNTRY level only; a wave-level table would be ignored.

    The cwd-relative default searched a wave's ``_/`` first.  Dropping that rung
    changes nothing only while no wave has a mapping of its own.
    """
    waves = [p for p in UGANDA.iterdir() if (p / '_').is_dir() and p.name != '_']
    assert waves
    held = [str(p / '_' / name) for p in waves
            for name in ('categorical_mapping.org', 'categorical_mapping')
            if (p / '_' / name).exists()]
    assert not held, (
        f'{held}: uganda._country_mapping_dirs() names only the country _/, so '
        f'these wave-level tables would not be read; add the wave rung first')


def test_mapping_dirs_name_the_country_level():
    assert ug._country_mapping_dirs() == [f"{UGANDA / '_'}/"]


@pytest.mark.parametrize('name', sorted(LOADERS))
def test_loaders_do_not_depend_on_the_working_directory(name, monkeypatch, tmp_path):
    load = LOADERS[name]
    monkeypatch.chdir(UGANDA / '_')
    native = load()
    monkeypatch.chdir(UGANDA / '2015-16' / '_')      # where a wave script runs
    in_wave = load()
    monkeypatch.chdir(tmp_path)                     # anywhere else
    neutral = load()
    assert native
    assert in_wave == native
    assert neutral == native


def _uganda_entries(country):
    return {k: r for k, r in country.derivations().items()
            if 'countries.Uganda' in str(r.inputs)}


@pytest.mark.requires_s3
def test_seed_repeat_inputs_through_country_from_a_neutral_directory(monkeypatch, tmp_path):
    import lsms_library as ll
    monkeypatch.chdir(tmp_path)
    c = ll.Country('Uganda')
    every = c.derivation_inputs(SEED_KEY)
    assert len(every) == sum(SEED_HELD.values()) == 467
    assert every.index.get_level_values('t').value_counts().to_dict() == SEED_HELD
    one = c.derivation_inputs(SEED_KEY, wave='2015-16')
    assert len(one) == SEED_HELD['2015-16']


@pytest.mark.requires_s3
def test_every_uganda_inputs_callable_from_a_neutral_directory(monkeypatch, tmp_path):
    """Each Uganda-registered ``inputs`` callable, first and last wave in scope.

    An entry scoped to ``all`` whose callable takes a ``wave`` with no default
    is asked for per wave (the framework refuses a bare call, GH #2147).
    """
    import lsms_library as ll
    monkeypatch.chdir(tmp_path)
    c = ll.Country('Uganda')
    entries = _uganda_entries(c)
    assert SEED_KEY in entries
    rows = {}
    for key, rec in sorted(entries.items()):
        scope = list(c.waves) if rec.waves == 'all' else list(rec.waves)
        for wave in dict.fromkeys([scope[0], scope[-1]]):
            frame = c.derivation_inputs(key, wave=wave)
            assert isinstance(frame, pd.DataFrame), (key, wave)
            rows[(key, wave)] = len(frame)
    assert rows[(SEED_KEY, '2011-12')] == SEED_HELD['2011-12']
    assert rows[(SEED_KEY, '2019-20')] == SEED_HELD['2019-20']
