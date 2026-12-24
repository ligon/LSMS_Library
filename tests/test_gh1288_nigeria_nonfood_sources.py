"""Nigeria W1-W5 nonfood sources: metadata checks only.

No native producer, survey source, Country constructor or cache is used.
Every wave reads its sources through ``../Data/`` (2010-11 since the
GH #2161 ruling of 2026-12-21, the other three since that of 2026-12-22), so
that a missing-value decision on a source file reaches the read.  The
countries-root reader arguments and their checked declarations (GH #1288)
are gone.
"""
import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library.country import Country
from lsms_library.local_tools import scan_script_data_refs


COUNTRIES = Path(__file__).resolve().parents[1] / 'lsms_library/countries'
COUNTRY = COUNTRIES / 'Nigeria'
CASES = [
    ('2010-11', '2011Q1', '2010Q3',
     ('sect11a_harvestw1.csv', 'sect11b_harvestw1.csv',
      'sect11c_harvestw1.csv', 'sect11d_harvestw1.csv',
      'sect11e_harvestw1.csv'),
     ('sect81_plantingw1.csv', 'sect82_plantingw1.csv',
      'sect83_plantingw1.csv', 'sect84_plantingw1.csv',
      'sect85_plantingw1.csv')),
    ('2012-13', '2013Q1', '2012Q3',
     ('sect11a_harvestw2.csv', 'sect11b_harvestw2.csv',
      'sect11c_harvestw2.csv', 'sect11d_harvestw2.csv',
      'sect11e_harvestw2.csv'),
     ('sect8a_plantingw2.csv', 'sect8b_plantingw2.csv',
      'sect8c_plantingw2.csv', 'sect8d_plantingw2.csv',
      'sect8e_plantingw2.csv')),
    ('2015-16', '2016Q1', '2015Q3',
     ('sect11a_harvestw3.csv', 'sect11b_harvestw3.csv',
      'sect11c_harvestw3.csv', 'sect11d_harvestw3.csv',
      'sect11e_harvestw3.csv'),
     ('sect8a_plantingw3.csv', 'sect8b_plantingw3.csv',
      'sect8c_plantingw3.csv')),
    ('2018-19', '2019Q1', '2018Q3',
     ('sect11a_harvestw4.csv', 'sect11b_harvestw4.csv',
      'sect11c_harvestw4.csv', 'sect11d_harvestw4.csv'),
     ('sect8a_plantingw4.csv', 'sect8b_plantingw4.csv',
      'sect8c_plantingw4.csv')),
    # GH #2346.  The planting visit is read first, so it takes the `ph` slot.
    ('2023-24', '2023Q3', '2024Q1',
     tuple(f'Post Planting Wave 5/Household/sect7{s}_plantingw5.dta' for s in 'abc'),
     tuple(f'Post Harvest Wave 5/Household/sect6{s}_harvestw5.dta' for s in 'abc')),
]
PARAMETERS = 'wave,ph,pp,harvest,planting'


@pytest.mark.parametrize(PARAMETERS, CASES)
def test_scanner_resolves_all_original_sources(wave, ph, pp, harvest, planting):
    script = COUNTRY / wave / '_/nonfood_expenditures.py'
    refs = {ref for ref in scan_script_data_refs(script) if ref.endswith(('.csv', '.dta'))}
    names = harvest + planting
    declared_refs = {f'../Data/{name}' for name in names}
    assert refs == declared_refs
    for ref in declared_refs:
        beside_script = (script.parent / ref).resolve()
        under_wave_data = (COUNTRY / wave / 'Data' / ref).resolve()
        assert beside_script == under_wave_data
        assert beside_script.with_name(beside_script.name + '.dvc').is_file()


@pytest.mark.parametrize(PARAMETERS, CASES)
def test_private_preparation_collects_all_sources(wave, ph, pp, harvest, planting):
    class MetadataOnly:
        name = 'Nigeria'
        file_path = COUNTRY
        waves = [ph, pp]
        resources = {'Data Scheme': {'nonfood_expenditures': {}}}

        def __getitem__(self, quarter):
            assert quarter in (ph, pp)
            return SimpleNamespace(file_path=COUNTRY / wave, resources={})

        def _make_other_references(self, method):
            assert method == 'nonfood_expenditures'
            return {}

        def _make_wave_inputs(self, method):
            assert method == 'nonfood_expenditures'
            return {Path('Nigeria') / wave / '_/nonfood_expenditures.parquet':
                    ([ph, pp], False)}

    record, sources = Country._make_declared_inputs(
        MetadataOnly(), 'nonfood_expenditures', _with_sources=True)
    names = harvest + planting
    expected = {COUNTRY / wave / 'Data' / name for name in names}
    # The country compiler's format string remains a discoverable artifact.
    # Do not hide its missing marker.
    compiler_fragment = COUNTRY / '%s/_/nonfood_expenditures.parquet'
    assert sources == expected | {compiler_fragment}
    assert record == {'tables': {}, 'sources': {
        str(compiler_fragment): f'missing:{compiler_fragment.name}'}}


@pytest.mark.parametrize(PARAMETERS, CASES)
def test_reads_its_sources_through_data(wave, ph, pp, harvest, planting):
    """GH #2161: each older reader's files are the ../Data/ literals, in round
    and file order, with no declaration, no guard and no countries-root
    literal left."""
    script = COUNTRY / wave / '_/nonfood_expenditures.py'
    tree = ast.parse(script.read_text())
    assignments = {node.targets[0].id: node for node in tree.body
                   if isinstance(node, ast.Assign)
                   and isinstance(node.targets[0], ast.Name)}
    assert '_DECLARED_NONFOOD_SOURCES' not in assignments
    files = ast.literal_eval(assignments['files'].value)
    assert list(files.items()) == [(ph, [f'../Data/{name}' for name in harvest]),
                                   (pp, [f'../Data/{name}' for name in planting])]
    assert f'Nigeria/{wave}/Data/' not in script.read_text()
    assert not any(isinstance(node, ast.If) for node in tree.body)
