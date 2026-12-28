"""The EHCVM household receipt questions and numbered cash transfers (#2276)."""
import shutil

import pandas as pd
import pytest

from lsms_library import Country, Feature, _build_registry
from lsms_library import ehcvm_transfers as tr
from lsms_library.currency import _load_country_scheme, _monetary_columns
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.local_tools import _collect_file_paths_from_block, get_dataframe, id_walk
from lsms_library.paths import countries_root

TABLE = 'private_transfers'
OLD, NEW = '2018-19', '2021-22'
COUNTRIES = {'Mali': 'mli', 'Niger': 'ner', 'Burkina_Faso': 'bfa'}
Q1 = ['s13aq01', 's13aq02', 's13aq03', 's13aq04']
Q2 = [f's13q{n:02}' for n in range(1, 10)]


def test_no_requires_a_complete_negative_answer():
    first = pd.DataFrame([[2, 2, 2, 0], [2, None, 2, 0], [None] * 4, [1, 2, 2, 1]],
                         columns=Q1)
    assert tr.derive_gate_zero(first, OLD).notna().tolist() == [True, False, False, False]
    second = pd.DataFrame([
        [2, None, 2, None, 2, 2, 2, 2, 0],  # Both structural skips.
        [1, 2, 1, 2, 2, 2, 2, 2, 0],        # Yes screens, No to each receipt.
        [2, None, 1, 2, 2, 2, 2, 2, 0],
        [2, None, 1, None, 2, 2, 2, 2, 0],  # Applicable question unanswered.
        [2, None, 2, None, 2, 2, 2, None, 0],
        [None] * 8 + [0],                   # A computed zero without any answers.
        [1, None, 1, None, 1, 2, 2, 2, 1],  # Niger, a Yes elsewhere.
    ], columns=Q2)
    zeros = tr.derive_gate_zero(second, NEW)
    assert zeros.dropna().tolist() == [0.0] * 3
    assert zeros.isna().tolist() == [False] * 3 + [True] * 4


@pytest.mark.parametrize('bad', [[2, 1, 2, 0], [2, 2, 2, 1], [2, 2, 9, 0], [2, 2, 2, 2]])
def test_unknown_and_conflicting_gates_are_refused(bad):
    with pytest.raises(tr.TransferError):
        tr.derive_gate_zero(pd.DataFrame([bad], columns=Q1), OLD)


def _synthetic(monkeypatch, lines):
    questions = pd.DataFrame([
        [1, 1, 1, 2, 2, 1], [1, 2, 2, 2, 2, 0], [1, 3, 2, 1, 2, 1],
    ], columns=['grappe', 'menage', *Q1])
    fields = ['grappe', 'menage', 's13aq04a', 's13aq07', 's13aq14', 's13aq17a', 's13aq17b']

    def read(path, *, columns, convert_categoricals, missing_codes):
        assert convert_categoricals is missing_codes is False
        if path.name == 's13a_1_me_mli2018.dta':
            assert columns == list(questions)
            return questions.copy()
        assert path.name == 's13a_2_me_mli2018.dta'
        assert columns == fields
        if lines is None:
            raise FileNotFoundError(path.name)
        return pd.DataFrame(lines, columns=fields)

    monkeypatch.setattr(tr, 'get_dataframe', read)
    return questions[Q1].assign(t=OLD, i=['1001', '1002', '1003']).set_index(['t', 'i'])


def test_listed_cash_uses_the_original_period_and_never_supplies_goods(monkeypatch):
    frame = _synthetic(monkeypatch, [
        [1, 1, 1, 2, 8, 9999, 5], [1, 1, 3, 6, 9, None, 2], [1, 1, 4, 5, None, 0, 3],
        [1, 2, None, None, None, None, None], [5, 7, None, None, None, None, None],
    ])
    got = tr.private_transfers(frame, 'Mali', OLD).reset_index()
    assert got.InKind.isna().all() and not got.Repeated.any()
    assert got.transfer_obs.tolist() == ['transfer-1', 'transfer-3', 'transfer-4',
                                          'household', 'household']
    assert got.Response.tolist() == ['reported', 'gate-yes-blank', 'contradicts-gate',
                                      'gate-no', 'gate-yes-blank']
    assert got.AmountPeriod.dropna().tolist() == ['12 months', 'Quarter', 'Half Year', '12 months']
    assert got.Frequency.dropna().tolist() == ['Irregular', 'Quarter', 'Half Year']
    assert got.Origin.dropna().tolist() == ['domestic', 'abroad']
    assert got.Cash.dropna().tolist() == [9999, 0, 0]
    assert got.Derivation.notna().tolist() == [False, False, False, True, False]


@pytest.mark.parametrize('lines, reason', [
    (None, 'required transfer fields'),
    ([[1, 1, None, None, None, None, None]], 'no listed'),
    ([[1, 1, None, 3, 8, 10, 1]], 'invalid transfer number'),
    ([[1, 1, 1, 3, 8, 10, 1]] * 2, 'Repeated transfer'),
    ([[1, 2, 1, 3, 8, 10, 1]], 'without an affirmative'),
    ([[1, 4, 1, 3, 8, 10, 1]], 'without an affirmative'),
    ([[1, 1, 1, 3, 8, 10, 6]], 'FrequencyCode'),
    ([[1, 1, 1, 3, 15, 10, 2]], 'OriginCode'),
    ([[1, 1, 1, 7, 8, 10, 2]], 'SenderRelationCode'),
])
def test_no_partial_list_or_false_nonreceipt(monkeypatch, lines, reason):
    frame = _synthetic(monkeypatch, lines)
    with pytest.raises(tr.TransferError, match=reason):
        tr.private_transfers(frame, 'Mali', OLD)


def test_an_incomplete_yaml_read_is_refused(monkeypatch):
    frame = _synthetic(monkeypatch, [[1, 1, 1, 3, 8, 10, 1]])
    with pytest.raises(tr.TransferError, match='declared sources'):
        tr.private_transfers(frame.iloc[:-1], 'Mali', OLD)
    with pytest.raises(tr.TransferError, match='declared sources'):
        tr.private_transfers(frame.assign(s13aq03=None), 'Mali', OLD)


@pytest.mark.parametrize('name', COUNTRIES)
def test_sources_and_registry(name):
    c = Country(name)
    registered = _monetary_columns(TABLE, name)
    assert registered.intersection(_load_country_scheme(name)[TABLE]) == {'Cash', 'InKind'}
    record = c.derivations(TABLE)[f'{name}::{TABLE}::gate-zero']
    assert record.waves == [OLD, NEW] and record.columns == ['Cash']
    assert record.resolve('function') is tr.derive_gate_zero
    assert record.resolve('inputs') is tr.inputs_gate_zero
    assert set(record.raw_variables) == set(Q1 + Q2)
    for t in c.waves:
        w = c[t]
        if t not in (OLD, NEW):
            assert TABLE not in w.resources
            continue
        prefix = 's13a' if t == OLD else 's13'
        arms = ['Panel/', 'Cross_Section/'] if (name, t) == ('Burkina_Faso', NEW) else ['']
        expected = {f'{arm}{prefix}_{n}_me_{COUNTRIES[name]}{t[:4]}.dta'
                    for arm in arms for n in [1, 2]}
        block = w.resources[TABLE]
        assert set(_collect_file_paths_from_block(block)) == expected
        assert list(block['myvars'].values()) == (Q1 if t == OLD else Q2)
        assert all((w.file_path / 'Data' / (file + '.dvc')).is_file() for file in expected)


def test_either_auxiliary_sidecar_moves_both_cache_hashes(tmp_path, monkeypatch):
    """Use a private config tree. No file in the checkout is modified."""
    c = Country('Burkina_Faso')
    t = c[NEW]
    wave_dir = tmp_path / c.name / NEW
    (wave_dir / '_').mkdir(parents=True)
    (wave_dir / 'Documentation').mkdir()
    (wave_dir / 'Documentation' / 'SOURCE.org').touch()
    shutil.copyfile(t.file_path / '_' / 'data_info.yml', wave_dir / '_' / 'data_info.yml')
    files = t.resources[TABLE]['receipts']['file']
    assert len(files) == 2
    monkeypatch.setattr('lsms_library.country.countries_root', lambda: tmp_path)
    assert NEW in c.waves and t.file_path == wave_dir

    def hashes():
        return t._input_hash(TABLE), c._table_cache_hash(TABLE, [NEW])

    for file in files:
        sidecar = wave_dir / 'Data' / (file + '.dvc')
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        sidecar.write_text('outs:\n- md5: aaa\n')
        before = hashes()
        sidecar.write_text('outs:\n- md5: bbbb\n')
        after = hashes()
        assert all(a and b and a != b for a, b in zip(before, after))


def test_shared_reader_constants_reach_the_wave_hooks(monkeypatch):
    paths = tuple(str(countries_root() / c / t / '_' / 'mapping.py')
                  for c in COUNTRIES for t in (OLD, NEW))

    def hashes():
        _build_registry.clear_caches()
        return [_build_registry.framework_imports_fingerprint((path,)) for path in paths]

    before = hashes()
    with monkeypatch.context() as patch:
        patch.setattr(tr, 'FREQUENCY', {**tr.FREQUENCY, 1: 'changed'})
        assert all(a != b for a, b in zip(before, hashes()))
    assert hashes() == before


# Household questions, plain No, unanswered, listed, Yes without a list,
# listed but amount blank, domestic, missing origin, irregular amounts.
COUNTS = {
    ('Mali', OLD, ''): (6602, 3937, 0, 3135, 556, 1, 1912, 6, 1999),
    ('Mali', NEW, ''): (6143, 4073, 0, 3072, 0, 0, 1696, 0, 2077),
    ('Niger', OLD, ''): (6024, 3591, 2, 3701, 1, 0, 2319, 7, 2361),
    ('Niger', NEW, ''): (6622, 3948, 1, 3960, 0, 0, 2114, 18, 2285),
    ('Burkina_Faso', OLD, ''): (7010, 4646, 0, 3619, 0, 0, 2581, 0, 2180),
    ('Burkina_Faso', NEW, 'Panel/'): (3227, 2198, 0, 1739, 0, 5, 1075, 5, 1295),
    ('Burkina_Faso', NEW, 'Cross_Section/'): (7176, 4982, 1, 3715, 0, 0, 2359, 1, 2758),
}


@pytest.mark.requires_s3
class TestServed:
    @pytest.fixture(scope='class')
    def frames(self):
        return {name: Country(name).private_transfers() for name in COUNTRIES}

    @pytest.mark.parametrize('name,t,arm', COUNTS)
    def test_receipt_counts_by_sample(self, frames, name, t, arm):
        d = frames[name].reset_index()
        x = d.loc[d.t.eq(t) & d.Question.str.startswith(arm)]
        lines = x.loc[x.transfer_obs.str.startswith('transfer-')]
        household = x.transfer_obs.eq('household')
        assert (x.i.nunique(), x.Response.eq('gate-no').sum(), x.Received.isna().sum(),
                len(lines), (household & x.Received).sum(), lines.Cash.isna().sum(),
                lines.Origin.eq('domestic').sum(), lines.Origin.isna().sum(),
                lines.Frequency.eq('Irregular').sum()) == COUNTS[name, t, arm]
        assert lines.Received.fillna(False).all() and lines.SenderRelationCode.notna().all()
        assert lines.Cash.eq(9999).sum() == (5 if arm else 0)
        if arm:
            assert x.i.str.startswith('CS_').eq(arm == 'Cross_Section/').all()

    @pytest.mark.parametrize('name,t,arm', COUNTS)
    def test_numbered_transfers_match_the_source(self, frames, name, t, arm):
        # Independent source keys, before the usual panel walk. Ignore empty
        # placeholders before that walk, including Niger's 347 unmatched slots.
        prefix = 's13a' if t == OLD else 's13'
        file = f'{prefix}_2_me_{COUNTRIES[name]}{t[:4]}.dta'
        path = countries_root() / name / t / 'Data' / arm / file
        suffixes = ('04a', '07', '14', '17a', '17b') if t == OLD else ('09a', '12', '19', '22a', '22b')
        fields = [f'{prefix}q{x}' for x in suffixes]
        raw = get_dataframe(path, columns=['grappe', 'menage', *fields],
                            convert_categoricals=False, missing_codes=False)
        x = raw.loc[raw[fields].notna().any(axis=1)].copy()
        cluster = x.grappe.astype(int).astype(str)
        number = x.menage.astype(int).astype(str)
        i = cluster + '0' + number.str.zfill(2)
        if arm:
            i = ('CS_' if arm == 'Cross_Section/' else '') + cluster + number.str.zfill(3)
        elif name == 'Niger':
            i = 'E_' + i
        elif name == 'Mali' and t == NEW:
            i = 'EHCVM21_' + i
        original = x[fields[1:]].copy()
        original.columns = ['SenderRelationCode', 'OriginCode', 'Cash', 'FrequencyCode']
        obs = 'transfer-' + x[fields[0]].astype(int).astype(str)
        keys = ['t', 'i', 'transfer_obs']
        original = original.assign(t=t, i=i, transfer_obs=obs).set_index(keys)
        original = id_walk(original, Country(name).updated_ids, state='raw')
        frame = frames[name].reset_index()
        listed = frame.t.eq(t) & frame.Question.str.startswith(arm) & frame.transfer_obs.ne('household')
        got = frame.loc[listed].set_index(keys)
        same = (got.index.is_unique and original.index.is_unique
                and len(got) == len(original) and got.index.isin(original.index).all())
        assert same
        original = original.reindex(got.index)
        for col in original:
            equal = (got[col].eq(original[col]) | (got[col].isna() & original[col].isna()))
            assert equal.fillna(False).all(), col

    @pytest.mark.parametrize('name', COUNTRIES)
    def test_every_household_and_every_selected_zero_rejoins(self, frames, name):
        c = Country(name)
        d = frames[name]
        assert d.index.is_unique and d.InKind.isna().all()
        assert is_this_feature_sane(d, name, TABLE, stage='finalized').ok
        x = d.reset_index()
        assert x.asked.eq('cash').all() and x.Scope.eq('Cash transfers received').all()
        assert x.v.notna().all() and not x.Repeated.any()
        sample = c.sample(waves=[OLD, NEW]).reset_index()
        keys = ['t', 'i', 'v']
        assert x.set_index(keys).index.isin(sample.set_index(keys).index).all()
        assert len(sample) == len(x[keys].drop_duplicates())
        key = f'{name}::{TABLE}::gate-zero'
        inputs = c.derivation_inputs(key)
        assert inputs.index.is_unique
        hh = x.drop_duplicates(['t', 'i']).set_index(['t', 'i'])
        assert len(hh) == len(inputs) and hh.index.isin(inputs.index).all()
        no = x.Response.eq('gate-no')
        assert x.Derivation.notna().eq(no).all() and x.loc[no, 'Derivation'].eq(key).all()
        assert x.Cash.eq(0).fillna(False).eq(no).all()
        selected = inputs.index[inputs.Selected]
        zeros = x.loc[no].set_index(['t', 'i'])
        assert len(zeros) == len(selected) and zeros.index.isin(selected).all()
        assert d.attrs['derivations'][name][key] == {
            'in': TABLE, 'columns': ['Cash'], 'rows': len(selected)}
        assert zeros.AmountPeriod.eq('12 months').all() and zeros.Frequency.isna().all()
        assert x.Received.isna().eq(x.Response.eq('blank')).all()
        assert x.loc[x.Response.isin(['blank', 'gate-yes-blank']), 'Cash'].isna().all()
        for wave, fields in [(OLD, Q1), (NEW, Q2)]:
            raw = inputs.xs(wave, level='t')
            blank = raw[fields[:-1]].isna().all(axis=1)
            expected = {('Niger', OLD): 2, ('Niger', NEW): 1, ('Burkina_Faso', NEW): 1}.get(
                (name, wave), 0)
            assert int(blank.sum()) == expected and not raw.loc[blank, 'Selected'].any()
            flag = raw.loc[blank, fields[-1]]
            assert flag.isna().all() if wave == OLD else flag.eq(0).all()
            assert tr.derive_gate_zero(raw, wave).notna().eq(raw.Selected).all()
            negative = raw.loc[raw.Selected]
            assert negative[fields[-1]].eq(0).all()
            required = fields[:-1] if wave == OLD else fields[4:8]
            assert negative[required].isin([2]).all(axis=None)
            if wave == NEW:
                for screen, answer in [('s13q01', 's13q02'), ('s13q03', 's13q04')]:
                    skip = negative[screen].eq(2) & negative[answer].isna()
                    no = negative[screen].eq(1) & negative[answer].eq(2)
                    assert (skip | no).fillna(False).all()

    def test_pooled_currency_subset_and_warm_read(self, frames):
        f = Feature(TABLE)(list(COUNTRIES))
        assert list(f.index.names) == ['country', 't', 'v', 'i', 'asked', 'transfer_obs', 'currency']
        assert len(f) == 50877 and f.index.is_unique
        assert set(f.index.get_level_values('currency')) == {'XOF'}
        assert 'InKind' not in f or f.InKind.isna().all()
        assert f.Response.value_counts().to_dict() == {
            'gate-no': 27375, 'reported': 22935, 'blank': 4, 'gate-yes-blank': 563}
        for name, d in frames.items():
            c = Country(name)
            assert d.equals(c.private_transfers())
            key = f'{name}::{TABLE}::gate-zero'
            assert f.attrs['derivations'][name][key] == d.attrs['derivations'][name][key]
            one = c.private_transfers(waves=[OLD], currency='column')
            assert one.currency.eq('XOF').all()
            assert len(one) == d.index.get_level_values('t').isin([OLD]).sum()
            earlier = [w for w in c.waves if w not in (OLD, NEW)]
            if earlier:
                assert c.private_transfers(waves=earlier).empty
