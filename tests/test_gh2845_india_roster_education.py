"""India serves ``Educational Attainment`` in ``individual_education`` only (GH #2845)."""

from pathlib import Path

import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root

COL = 'Educational Attainment'
WAVE = '1997-98'
KEYS = ['t', 'i', 'pid']
ROSTER = ['Sex', 'Age', 'Relationship', 'MonthsSpent', 'Generation', 'Distance', 'Affinity']
# v01a05's eleven Stata labels and the level each is served as.
LEVELS = {
    'Illitera': ('No education', 7992),
    '< Primar': ('Primary incomplete', 2173),
    'Middle': ('Lower secondary complete', 1247),
    'Primary': ('Primary complete', 1033),
    'Matric': ('Upper secondary', 695),
    'Literate': ('Informal', 545),
    'Intermed': ('Upper secondary complete', 395),
    'BA/BSc': ('Bachelor', 245),
    'Prof. de': ('Bachelor', 95),
    'MA/MSc': ('Postgraduate', 50),
    'Diploma': ('Tertiary certificate/diploma', 23),
}


def _india() -> Path:
    return Path(countries_root()) / 'India'


def test_roster_config_declares_no_education_column():
    scheme = yaml.safe_load((_india() / '_' / 'data_scheme.yml').read_text())['Data Scheme']
    assert COL not in scheme['household_roster']
    assert scheme['individual_education'][COL] == 'str'
    info = yaml.safe_load((_india() / WAVE / '_' / 'data_info.yml').read_text())
    assert COL not in info['household_roster']['myvars']
    assert 'v01a05' not in info['household_roster']['myvars'].values()
    assert info['individual_education']['myvars'][COL][0] == 'v01a05'


@pytest.fixture(scope='module')
def served():
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe
    india = ll.Country('India')
    raw = get_dataframe(str(india.file_path / WAVE / 'Data' / 'SECT01A.DTA'))
    return dict(
        raw=raw,
        roster=india.household_roster(),
        education=india.individual_education(),
        characteristics=india.household_characteristics(),
        feature=ll.Feature('household_roster')(['India']),
    )


@pytest.mark.requires_s3
def test_roster_serves_no_education_column(served):
    assert list(served['roster'].columns) == ROSTER
    assert list(served['feature'].columns) == ROSTER
    assert len(served['roster']) == len(served['feature']) == 14493


@pytest.mark.requires_s3
def test_individual_education_holds_every_source_value(served):
    raw = served['raw']
    assert len(raw) == 14493 and not raw.duplicated(['hhcode', 'idcode']).any()
    label = raw['v01a05'].astype('string')
    assert label.value_counts().to_dict() == {k: n for k, (_, n) in LEVELS.items()}
    expected = pd.Series(
        label.map({k: v for k, (v, _) in LEVELS.items()}).to_numpy(),
        index=pd.MultiIndex.from_arrays(
            [[WAVE] * len(raw),
             raw['hhcode'].astype(float).astype(int).astype(str),
             raw['idcode'].astype(float).astype(int).astype(str)], names=KEYS),
    )
    got = served['education'].reset_index().set_index(KEYS)[COL].astype('string')
    assert got.index.is_unique and expected.index.is_unique
    assert set(got.index) == set(expected.index)
    assert got.notna().all()
    assert (got.reindex(expected.index).to_numpy() == expected.to_numpy()).all()


@pytest.mark.requires_s3
def test_roster_and_education_cover_the_same_people(served):
    roster = served['roster'].reset_index().set_index(KEYS)
    education = served['education'].reset_index().set_index(KEYS)
    assert roster.index.is_unique
    assert set(roster.index) == set(education.index)


@pytest.mark.requires_s3
def test_roster_and_characteristics_are_otherwise_unchanged(served):
    roster = served['roster']
    assert roster['Sex'].value_counts().to_dict() == {'M': 7705, 'F': 6788}
    assert int(roster['Age'].sum()) == 345799
    assert roster['Relationship'].notna().sum() == 14493
    assert int(roster['MonthsSpent'].sum()) == 162691
    hc = served['characteristics']
    assert hc.shape == (2252, 15)
    assert round(float(hc.drop(columns='log HSize').to_numpy().sum())) == 14425
