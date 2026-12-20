"""GH #2159 (ruling 3 of #1983, 2026-12-17): ``Manquant`` is missing; ``Non-concerné`` is kept.

A YAML ``mapping:`` that served the EHCVM ``Manquant`` answer as a value now
serves NA: ten ``Affected*`` mappings (Mali and Niger 2014-15, ``False``) and
four ``Roof``/``Floor`` mappings (Niger 2014-15 and 2011-12, ``Other``).
``Non-concerné`` ("not affected") on the shock questions stays ``False``.

The config tests read the YAML only; the ``requires_s3`` tests compare the
served tables with an independent read of the released files.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root()
AFFECTED = ('AffectedIncome', 'AffectedAssets', 'AffectedProduction', 'AffectedFoodStock',
            'AffectedConsumption')
#: The 14 mappings of the issue: (country, wave, table, column).
FLIPPED = ([('Mali', '2014-15', 'shocks', c) for c in AFFECTED]
           + [('Niger', '2014-15', 'shocks', c) for c in AFFECTED]
           + [('Niger', '2014-15', 'housing', c) for c in ('Roof', 'Floor')]
           + [('Niger', '2011-12', 'housing', c) for c in ('Roof', 'Floor')])


def _mappings(node, path=()):
    """Every ``mapping:`` dict under a parsed data_info.yml, with where it sits."""
    if isinstance(node, dict):
        for key, value in node.items():
            if key == 'mapping' and isinstance(value, dict):
                yield path, value
            else:
                yield from _mappings(value, (*path, key))
    elif isinstance(node, list):
        for item in node:
            yield from _mappings(item, path)


def _wave_files():
    return sorted(ROOT.glob('*/*/_/data_info.yml'))


def test_no_mapping_serves_manquant_as_a_value():
    served = []
    for p in _wave_files():
        for where, mapping in _mappings(load_yaml(p)):
            for key, value in mapping.items():
                if isinstance(key, str) and key.strip().casefold() == 'manquant' and value is not None:
                    served.append((str(p.relative_to(ROOT)), where, key, value))
    assert served == []


@pytest.mark.parametrize('country,wave,table,column', FLIPPED, ids=str)
def test_the_fourteen_mappings_serve_na(country, wave, table, column):
    entry = load_yaml(ROOT / country / wave / '_' / 'data_info.yml')[table]['myvars'][column]
    mapping = entry[1]['mapping']
    (key,) = [k for k in mapping if isinstance(k, str) and k.casefold() == 'manquant']
    assert mapping[key] is None
    # The substantive answers are unchanged.
    if table == 'shocks':
        assert mapping['Inchangé'] is False and mapping['Diminué'] is True
    else:
        assert 'Other' in mapping.values()


def test_non_concerne_is_kept_false_on_the_shock_questions():
    """Ruling 3 keeps "not affected" a substantive answer: False, never NA."""
    seen = 0
    for p in _wave_files():
        block = load_yaml(p).get('shocks')
        if not isinstance(block, dict):
            continue
        for name, entry in block.get('myvars', {}).items():
            if not (str(name).startswith('Affected') and isinstance(entry, list)
                    and len(entry) > 1 and isinstance(entry[1], dict)):
                continue
            for key, value in entry[1].get('mapping', {}).items():
                if isinstance(key, str) and key.strip().casefold() in ('non-concerné',
                                                                         'não abrangido'):
                    assert value is False, (p, name, key, value)
                    seen += 1
    assert seen >= 60


# --------------------------------------------------------------- the released files

def _served(country, table, wave):
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return getattr(ll.Country(country), table)(waves=[wave])


SHOCK_SOURCES = {
    ('Mali', '2014-15'): ('EACICHOC_p2.dta', ['s11q04a', 's11q04b', 's11q04c', 's11q04d',
                                               's11q04e']),
    ('Niger', '2014-15'): ('NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_MS10P1.dta',
                           ['MS10Q04A', 'MS10Q04B', 'MS10Q04C', 'MS10Q04D', 'MS10Q04E']),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country,wave', list(SHOCK_SOURCES), ids=str)
def test_no_served_effect_is_false_where_the_release_says_manquant(country, wave):
    from lsms_library.local_tools import get_dataframe
    file, cols = SHOCK_SOURCES[country, wave]
    raw = get_dataframe(str(ROOT / country / wave / 'Data' / file))
    manquant = {c: int(raw[c].astype(str).str.strip().str.casefold().eq('manquant').sum())
                for c in cols}
    assert sum(manquant.values()) > 0
    served = _served(country, 'shocks', wave)
    for col, n in zip(AFFECTED, manquant.values()):
        # Every served False is an "Inchangé" or "Non-concerné" in the file.
        n_false = int(served[col].eq(False).sum())
        unchanged = int(raw[cols[AFFECTED.index(col)]].astype(str).str.strip().str.casefold()
                        .isin(['inchangé', 'non-concerné']).sum())
        assert n_false <= unchanged, (col, n_false, unchanged, n)
