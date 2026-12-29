"""A required column that the requested rounds lack is served empty (issue 2471)."""
import subprocess
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import absent_columns as A
from lsms_library import country as C
from lsms_library.errors import LostWaveError
from lsms_library.feature import Feature
from lsms_library.null_read_audit import NullReadError, NullReadWarning
from lsms_library.paths import countries_root, data_root


NAME = 'Uganda'          # any name the library knows; the configuration is synthetic
W1, W2 = '2010-11', '2011-12'
SCHEME = f"""Country: {NAME}
Waves: ['{W1}', '{W2}']
Data Scheme:
  %s:
    index: (t, i)
    %s
    Text: str
    Number: float
    Count: int
    Flag: bool
    Day: datetime
    Extra: {{type: str, optional: true}}
"""
LATE = {'Text': 'txt', 'Number': 'num', 'Count': 'cnt', 'Flag': 'flg', 'Day': 'day',
        'Extra': 'ext'}
LIST = f"""absent_columns:
  - table: byscript
    waves: ['{W1}']
    columns: [Text, Number, Count, Flag, Day]
    reason: invented for this test
"""
SCRIPT = """import pandas as pd
from lsms_library.local_tools import to_parquet
df = pd.DataFrame({'i': ['a', 'b'], 'Kept': ['x', 'y']%s}).set_index('i')
to_parquet(df, 'byscript.parquet')
"""


@pytest.fixture
def make(tmp_path, monkeypatch):
    """``make(table, listing)`` writes the configuration and returns a new Country."""
    conf = tmp_path / 'countries'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(conf))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    for k in ('LSMS_NO_CACHE', 'LSMS_READ_STRICT'):
        monkeypatch.delenv(k, raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()

    def write(table, listing=None, early=''):
        own = conf / NAME
        (own / '_').mkdir(parents=True, exist_ok=True)
        script = table == 'byscript'
        (own / '_/data_scheme.yml').write_text(
            SCHEME % (table, 'Kept: str' + ('\n    materialize: make' if script else '')))
        if listing is not None:
            (own / '_/absent_columns.yml').write_text(listing)
        for w in (W1, W2):
            for d in ('_', 'Data'):
                (own / w / d).mkdir(parents=True, exist_ok=True)
            if script:
                late = (", 'Text': ['p', 'q'], 'Number': [1.5, 2.5], 'Count': [1, 2], "
                        "'Flag': [True, False], 'Day': pd.to_datetime(['2011-01-02', '2011-02-03'])"
                        ", 'Extra': ['e', 'f']")
                (own / w / '_/data_info.yml').write_text(f"Wave: '{w}'\n")
                (own / w / '_/byscript.py').write_text(SCRIPT % (late if w == W2 else early))
            else:
                (own / w / 'Data/f.csv').write_text(
                    'hh,kept,txt,num,cnt,flg,day,ext\n'
                    'a,x,p,1.5,1,True,2011-01-02,e\nb,y,q,2.5,2,False,2011-02-03,f\n')
                cols = {'Kept': 'kept', **(LATE if w == W2 else {})}
                (own / w / '_/data_info.yml').write_text(
                    f"{table}:\n    file: f.csv\n    idxvars:\n        i: hh\n    myvars:\n"
                    + ''.join(f'        {k}: {v}\n' for k, v in cols.items()))
        return lambda **k: ll.Country(NAME, preload_panel_ids=False, **k)
    yield write
    countries_root.cache_clear()
    data_root.cache_clear()


REQUIRED = ['Kept', 'Text', 'Number', 'Count', 'Flag', 'Day']


def read(country, table, **k):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        df = getattr(country, table)(**k)
    return df, seen


@pytest.mark.parametrize('table,listing', [('byyaml', None), ('byscript', LIST)])
def test_every_route_serves_the_same_typed_empty_columns(make, table, listing):
    new = make(table, listing)
    cold, seen = read(new(), table, waves=[W1])
    assert set(REQUIRED) <= set(cold.columns) and 'Extra' not in cold.columns
    assert cold[REQUIRED[1:]].isna().all().all() and cold['Kept'].tolist() == ['x', 'y']
    empty = [str(w.message) for w in seen if issubclass(w.category, NullReadWarning)]
    assert empty and all(c in ' '.join(empty) for c in REQUIRED[1:])
    assert all('every wave' not in message for message in empty)
    assert not [w for w in seen if issubclass(w.category, A.AbsentColumnArrivedWarning)]

    whole, _ = read(new(), table)
    part = whole[whole.index.get_level_values('t') == W1]
    pd.testing.assert_frame_equal(cold[REQUIRED], part[REQUIRED], check_index_type=False)
    late, _ = read(new(), table, waves=[W2])
    assert late[REQUIRED].notna().all().all()

    warm, _ = read(new(), table, waves=[W1])
    fresh, _ = read(new(assume_cache_fresh=True), table, waves=[W1])
    pooled = Feature(table)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        pooled = pooled([NAME], waves=[W1]).droplevel('country')
    # The YAML producer proves W1 omitted Extra (#1742). A pooled script
    # parquet and the assume_cache_fresh shortcut carry the all-wave schema.
    # Neither case licenses manufacturing this optional field on a cold W1.
    with_extra = cold.copy()
    with_extra.insert(1 if listing else len(cold.columns), 'Extra', part['Extra'])
    pd.testing.assert_frame_equal(warm, with_extra if listing else cold, check_index_type=False)
    pd.testing.assert_frame_equal(fresh, with_extra, check_index_type=False)
    pd.testing.assert_frame_equal(pooled, cold, check_index_type=False)


@pytest.mark.parametrize('reverse', [False, True])
def test_country_and_other_provider_keep_values_and_warnings(make, monkeypatch, reverse):
    country = make('byyaml')()
    # Match the country method's served index (i, t). Only the columns differ.
    peer = pd.DataFrame({'Text': ['published'], 'Detail': [4], 'Unused': [None]},
                        index=pd.MultiIndex.from_tuples([('b', W1)], names=['i', 't']))

    class Provider:
        def byyaml(self, waves=None):
            assert waves == [W1]
            warnings.warn('provider note')
            return peer

        def __getattr__(self, key):
            if key == '_materialization_entry':
                raise AssertionError('private Country metadata requested from a peer')
            raise AttributeError(key)

    monkeypatch.setattr(ll, 'Country',
                        lambda name, **kw: country if name == NAME else Provider())
    feature = Feature('byyaml')
    feature._countries = [NAME, 'Peer']
    order = feature.countries[::-1] if reverse else feature.countries
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        result = feature(order, waves=[W1])
    assert set(result.index.get_level_values('country')) == {NAME, 'Peer'}
    assert result.loc[NAME, 'Text'].isna().all()
    assert result.loc['Peer', 'Text'].tolist() == ['published']
    assert result.loc['Peer', 'Detail'].tolist() == [4]
    assert result['Count'].isna().all() and str(result['Count'].dtype) == 'Int64'
    assert 'Unused' not in result and 'Unused' in peer
    assert any(issubclass(w.category, NullReadWarning) for w in seen)
    assert sum(str(w.message) == 'provider note' for w in seen) == 1
    dropped = [str(w.message) for w in seen if 'dropping all-NaN' in str(w.message)]
    assert len(dropped) == 1 and "['Unused'] from Peer" in dropped[0]


def test_extended_declarations_and_attributes_survive(make):
    country = make('byyaml')()
    idx = pd.MultiIndex.from_tuples([(W1, 'x'), (W1, 'x')], names=['t', 'i'])
    raw = pd.DataFrame({'Kept': ['a', 'b']}, index=idx)
    raw.attrs['id_converted'] = True
    entry = {'Kept': 'str', 'Flag': {'type': 'bool'}, 'Day': {'type': 'date'},
             'Count': {'type': 'int'}, 'Extra': {'optional': True, 'type': 'int'}}
    out = country._serve_absent_required(raw, entry, 'byyaml')
    assert out.index.equals(idx) and out.attrs == {'id_converted': True}
    assert list(raw) == ['Kept'] and list(out) == ['Kept', 'Flag', 'Day', 'Count']
    assert out['Kept'].tolist() == ['a', 'b'] and out.iloc[:, 1:].isna().all().all()
    assert out.dtypes.iloc[1:].astype(str).tolist() == ['boolean', 'datetime64[us]', 'Int64']


@pytest.mark.parametrize('waves', [[W1], [W1, W2]])
def test_listed_columns_cannot_excuse_a_failed_wave(make, waves):
    new = make('byscript', LIST)
    path = countries_root() / NAME / W1 / '_' / 'byscript.py'
    path.write_text("raise RuntimeError('synthetic producer failure')\n")
    with pytest.raises(subprocess.CalledProcessError):
        new().byscript(waves=waves)
    assert not (data_root() / NAME / 'var' / 'byscript.parquet').exists()


def test_strict_reads_refuse_the_empty_column(make, monkeypatch):
    new = make('byyaml')
    monkeypatch.setenv('LSMS_READ_STRICT', '1')
    with pytest.raises(NullReadError, match='Text'):
        new().byyaml(waves=[W1])


def test_a_script_round_without_an_entry_still_raises(make):
    new = make('byscript')
    for options in ({}, {}, {'assume_cache_fresh': True}):
        with pytest.raises(RuntimeError, match='absent_columns.yml'):
            new(**options).byscript(waves=[W1])


def test_a_script_must_still_produce_the_selected_wave(make):
    new = make('byscript', LIST)
    path = countries_root() / NAME / W1 / '_' / 'byscript.py'
    path.write_text('# Successful process, no output.\n')
    with pytest.raises(LostWaveError, match=W1):
        new().byscript(waves=[W1])
    assert not (data_root() / NAME / 'var' / 'byscript.parquet').exists()


def test_an_entry_covers_only_the_columns_it_names(make):
    with pytest.raises(RuntimeError, match='Day'):
        make('byscript', LIST.replace(', Day', ''))().byscript(waves=[W1])


def test_an_entry_covers_only_the_rounds_it_names(make):
    with pytest.raises(RuntimeError, match='Text'):
        make('byscript', LIST.replace(W1, W2))().byscript(waves=[W1])


def test_a_listed_column_that_arrives_is_reported(make):
    new = make('byscript', LIST, early=", 'Text': ['p', None], 'Number': [1.0, 2.0]")
    for k in ({'waves': [W1]}, {}):
        df, seen = read(new(), 'byscript', **k)
        said = [str(w.message) for w in seen if issubclass(w.category, A.AbsentColumnArrivedWarning)]
        assert len(said) == 1 and "['Text', 'Number']" in said[0]
        assert df['Number'].notna().any()


@pytest.mark.parametrize('bad,match', [
    (LIST.replace('    reason: invented for this test\n', ''), 'reason'),
    (LIST.replace('invented for this test', "''"), 'reason'),
    (LIST.replace('invented for this test', "123"), 'reason'),
    (LIST.replace('table: byscript', "table: ''"), 'table'),
    ('absent_columns: [', 'cannot read'),
    (LIST.replace(f"'{W1}'", '2010'), 'quote a year'),
    (LIST.replace(W1, '1999-00'), 'no such round'),
    (LIST.replace('Day]', 'Extra]'), 'not a required column'),
    (LIST.replace('Day]', 'Day, Day]'), 'twice'),
    ('absent_columns:\n', 'needs a list'),
])
def test_a_bad_list_is_refused(make, bad, match):
    with pytest.raises(A.AbsentColumnConfigError, match=match):
        make('byscript', bad)().byscript()


def test_a_frame_without_rows_is_left_alone(make):
    country = make('byyaml')()
    entry = country._materialization_entry('byyaml')
    df = pd.DataFrame({'Kept': []}, index=pd.MultiIndex.from_arrays([[], []], names=['t', 'i']))
    assert country._serve_absent_required(df, entry, 'byyaml') is df


def test_the_shipped_lists_are_valid():
    from lsms_library.yaml_utils import load_yaml
    paths = sorted(countries_root().glob(f'*/_/{A.FILENAME}'))
    assert paths
    for path in paths:
        name = path.parts[-3]
        scheme = load_yaml(path.with_name('data_scheme.yml'))['Data Scheme']
        for table, listed in A._load(str(path), 0).items():
            A.check_against_scheme(
                listed, country=name, table=table, waves=ll.Country(name).waves,
                required=C._required_scheme_columns(scheme[table]))


@pytest.mark.requires_s3
@pytest.mark.parametrize('name,table,wave,columns', [
    ('Albania', 'sample', '2004', ['strata', 'Rural']),
    ('Albania', 'plot_features', '2008', ['Tenure', 'LandTitleDocument', 'Irrigated']),
    ('Panama', 'sample', '1997', ['weight', 'panel_weight']),
    ('Tajikistan', 'housing', '2009', ['Tenure', 'Walls', 'Roof', 'Floor', 'Rooms',
                                       'Toilet', 'Electricity']),
])
def test_real_rounds(name, table, wave, columns, tmp_path, monkeypatch):
    # A pooled parquet can already have the column because another wave
    # supplied it. Require a real cold build before checking the warm route.
    try:
        with monkeypatch.context() as m:
            m.setenv('LSMS_DATA_DIR', str(tmp_path / 'cold'))
            data_root.cache_clear()
            cold, cold_seen = read(ll.Country(name), table, waves=[wave])
    finally:
        data_root.cache_clear()
    whole, _ = read(ll.Country(name), table)
    alone, seen = read(ll.Country(name), table, waves=[wave])
    partial = (name, table, wave) == ('Panama', 'sample', '1997')
    if partial:  # GH #977: only seven covers lack a factor
        assert len(alone) == 4945 and alone[columns].count().eq(4938).all()
        assert alone.weight.equals(alone.panel_weight)
    else:
        assert len(alone) and alone[columns].isna().all().all()
    for frame, reports in ((cold, cold_seen), (alone, seen)):
        assert set(frame.index.unique('t')) == {wave}
        messages = ' '.join(str(w.message) for w in reports if issubclass(w.category, NullReadWarning))
        if partial:
            assert not messages
        else:
            assert all(col in messages for col in columns)
        assert not [w for w in reports if issubclass(w.category, A.AbsentColumnArrivedWarning)]
    part = whole[whole.index.get_level_values('t') == wave]
    pd.testing.assert_frame_equal(alone[columns], part[columns], check_index_type=False,
                                  check_names=False)
    # Albania's cold plot_id is categorical. The all-round cache uses text.
    pd.testing.assert_frame_equal(cold.index.to_frame(index=False).astype('string'),
                                  part.index.to_frame(index=False).astype('string'))
    pd.testing.assert_frame_equal(cold[columns].reset_index(drop=True),
                                  part[columns].reset_index(drop=True))
