"""Source-free admission tests for the two ordinary Country publishers."""
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library import Country, country, local_tools

TARGET = '2010-11'
PEER = '2011-12'
TABLE = 'sample'
A = """sample:
    file: GSEC1.csv
    idxvars:
        i: HHID
    myvars:
        v: loc
        ea: design_a
        weight: wgt
"""
B = A.replace('design_a', 'design_b')


@pytest.fixture
def setup(tmp_path, monkeypatch):
    config = tmp_path / 'countries'
    data = tmp_path / 'managed'
    common = config / 'Uganda' / '_'
    common.mkdir(parents=True)
    (common / 'data_scheme.yml').write_text(
        "Country: Uganda\nWaves: ['2010-11', '2011-12']\nData Scheme:\n"
        "  sample:\n    index: (t,i)\n    v: str\n"
        "    ea: {type: str, optional: true}\n    weight: float\n")
    for n, wave in enumerate((TARGET, PEER)):
        source = config / 'Uganda' / wave
        (source / '_').mkdir(parents=True)
        (source / 'Data').mkdir()
        (source / 'Data/GSEC1.csv').write_text(
            f'HHID,loc,design_a,design_b,wgt\ninvented{n},71100001,41,42,7\n')
        (source / '_/data_info.yml').write_text(A)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)

    def init_repo():
        dvc = config / '.dvc'
        dvc.mkdir()
        (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    managed = data / 'Uganda'
    return SimpleNamespace(
        new=lambda: Country('Uganda', preload_panel_ids=False),
        init_repo=init_repo, config=config,
        selected_yaml=config / 'Uganda' / TARGET / '_/data_info.yml',
        wave=managed / TARGET / '_/sample.parquet',
        parent=managed / 'var/sample.parquet',
    )


def swap(setup):
    original = setup.selected_yaml.stat()
    assert setup.selected_yaml.read_text() == A
    temporary = setup.selected_yaml.with_suffix('.stage')
    temporary.write_text(B)
    os.utime(temporary, ns=(original.st_atime_ns, original.st_mtime_ns))
    temporary.replace(setup.selected_yaml)
    current = setup.selected_yaml.stat()
    assert (current.st_size, current.st_mtime_ns) == (original.st_size, original.st_mtime_ns)
    assert current.st_ino != original.st_ino


def refuse(call, message='inputs changed during the ordinary Country build'):
    with pytest.raises(Exception, match=message) as caught:
        call()
    assert caught.type is country.CountryInputGenerationError


def ea(frame):
    return frame.ea.astype(str).tolist()


@pytest.mark.parametrize('with_repo', [False, True])
def test_late_wave_stamp_is_not_authority_for_country(setup, monkeypatch, caplog, with_repo):
    if with_repo:
        setup.init_repo()
    u = setup.new()
    a_wave_key = u[TARGET]._input_hash(TABLE)
    published = country.to_parquet
    actual_repo = country.Repo
    repo_opens = []

    def repo(path):
        value = actual_repo(path)
        repo_opens.append(path)
        return value

    def write(frame, path, *args, **kwargs):
        if path == setup.wave:
            assert kwargs['cache_hash'] == a_wave_key and ea(frame) == ['41']
            swap(setup)
        return published(frame, path, *args, **kwargs)

    with monkeypatch.context() as scoped:
        scoped.setattr(country, 'Repo', repo)
        scoped.setattr(country, 'to_parquet', write)
        refuse(lambda: u.sample(waves=[TARGET]))
    assert len(repo_opens) == int(with_repo)
    assert ('Falling back to manual aggregation' in caplog.text) is not with_repo
    assert setup.selected_yaml.read_text() == B
    assert not setup.parent.exists()
    assert local_tools.read_parquet_cache_hash(setup.wave) == a_wave_key
    assert u[TARGET]._input_hash(TABLE) != a_wave_key

    recovered = setup.new()
    answer = recovered.sample(waves=[TARGET])
    assert ea(answer) == ['42'] and answer.v.astype(str).tolist() == ['71100001']
    assert local_tools.read_parquet_cache_hash(setup.parent) == recovered._table_cache_hash(TABLE, [TARGET])
    assert local_tools.read_parquet_cache_waves(setup.parent) == [TARGET]

    def forbidden(*args, **kwargs):
        pytest.fail('fresh warm Country must not descend into the Wave producer')

    monkeypatch.setattr(country.Wave, 'grab_data', forbidden)
    assert ea(setup.new().sample(waves=[TARGET])) == ['42']


def test_edit_after_country_check_uses_the_earlier_key(setup, monkeypatch):
    u = setup.new()
    a_key = u._table_cache_hash(TABLE, [TARGET])
    replace = os.replace

    def late_replace(candidate, target):
        if Path(target) == setup.parent:
            assert local_tools.read_parquet_cache_hash(candidate) == a_key
            swap(setup)
        return replace(candidate, target)

    with monkeypatch.context() as scoped:
        scoped.setattr(os, 'replace', late_replace)
        assert ea(u.sample(waves=[TARGET])) == ['41']
    assert local_tools.read_parquet_cache_hash(setup.parent) == a_key
    assert u._table_cache_hash(TABLE, [TARGET]) != a_key
    assert ea(setup.new().sample(waves=[TARGET])) == ['42']


def test_unavailable_repo_wave_attempt_does_not_reset_the_snapshot(setup, monkeypatch, caplog):
    setup.init_repo()
    actual = country.Wave.grab_data
    attempts = []

    def wave_sample(wave, request, *, _with_origin=False):
        assert request == TABLE
        result = actual(wave, request, _with_origin=_with_origin)
        frame = result[0] if _with_origin else result
        attempts.append((wave.year, ea(frame)))
        if len(attempts) == 1:
            swap(setup)
            raise FileNotFoundError('invented first-wave operand unavailable to Repo arm')
        return result

    monkeypatch.setattr(country.Wave, 'grab_data', wave_sample)
    refuse(lambda: setup.new().sample(waves=[TARGET]))
    assert attempts == [(TARGET, ['41']), (TARGET, ['42'])]
    assert caplog.text.count('Falling back to manual aggregation') == 1
    assert not setup.parent.exists()


def test_no_cache_still_guards_the_country_write(setup, monkeypatch):
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    actual = country.Wave.grab_data

    def wave_sample(wave, request, *, _with_origin=False):
        assert request == TABLE
        result = actual(wave, request, _with_origin=_with_origin)
        swap(setup)
        return result

    with monkeypatch.context() as scoped:
        scoped.setattr(country.Wave, 'grab_data', wave_sample)
        refuse(lambda: setup.new().sample(waves=[TARGET]))
    assert not setup.wave.exists() and not setup.parent.exists()

    u = setup.new()
    assert ea(u.sample(waves=[TARGET])) == ['42']
    assert not setup.wave.exists()
    assert local_tools.read_parquet_cache_hash(setup.parent) == u._table_cache_hash(TABLE, [TARGET])


def test_missing_country_start_cannot_certify_an_ordinary_frame(setup, monkeypatch):
    u = setup.new()
    visits = []

    def fingerprint(request, waves):
        visits.append((request, list(waves)))
        return None

    monkeypatch.setattr(u, '_table_cache_hash', fingerprint)
    refuse(lambda: u.sample(waves=[TARGET]), 'no starting inputs fingerprint')
    assert visits == [(TABLE, [TARGET, PEER]), (TABLE, [TARGET])]
    assert setup.wave.exists() and not setup.parent.exists()


def test_serial_union_and_warm_hash_budget(setup, monkeypatch):
    u = setup.new()
    actual = u._table_cache_hash
    fingerprints = []

    def fingerprint(table, waves):
        fingerprints.append((table, list(waves)))
        return actual(table, waves)

    monkeypatch.setattr(u, '_table_cache_hash', fingerprint)
    assert ea(u.sample(waves=[TARGET])) == ['41']
    from lsms_library._country_publication import supports_cooperative_publication
    # The existing full-wave eligibility probe runs first, even for a subset.
    guard_checks = 2 if supports_cooperative_publication() else 0
    assert fingerprints == [(TABLE, [TARGET, PEER])] + [(TABLE, [TARGET])] * (2 + guard_checks)
    fingerprints.clear()
    assert ea(u.sample(waves=[PEER])) == ['41']
    # The existing eligibility probe and the new start/finish all see the union.
    assert fingerprints == [(TABLE, [PEER])] + [(TABLE, [TARGET, PEER])] * (3 + guard_checks)
    assert local_tools.read_parquet_cache_waves(setup.parent) == [TARGET, PEER]
    fingerprints.clear()
    assert ea(u.sample(waves=[TARGET])) == ['41']
    assert fingerprints == [(TABLE, [TARGET])], fingerprints


def test_guard_refuses_generation_change_during_country_serialization(setup, monkeypatch):
    from lsms_library._country_publication import supports_cooperative_publication
    if not supports_cooperative_publication():
        pytest.skip('requires the cooperative Linux publication route')
    u = setup.new()
    write = country.to_parquet

    def during_serialization(frame, path, *args, **kwargs):
        if path == setup.parent:
            assert kwargs['_publish_prepared_country']
            swap(setup)
        return write(frame, path, *args, **kwargs)

    monkeypatch.setattr(country, 'to_parquet', during_serialization)
    refuse(lambda: u.sample(waves=[TARGET]))
    assert not setup.parent.exists()
    assert not list(setup.parent.parent.glob('*.tmp.*'))


def test_explicit_no_cache_still_writes_narrower_coverage(setup, monkeypatch):
    from lsms_library import _country_publication as publisher
    both = [TARGET, PEER]
    assert len(setup.new().sample(waves=both)) == 2
    assert local_tools.read_parquet_cache_waves(setup.parent) == both
    old = local_tools.read_parquet_cache_hash(setup.parent)

    def forbidden(*args, **kwargs):
        pytest.fail('deliberate no-cache rewrite must not consult ordinary admission')

    monkeypatch.setattr(publisher, 'publish', forbidden)
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    actual = setup.new().sample(waves=[TARGET])
    assert ea(actual) == ['41']
    assert local_tools.read_parquet_cache_waves(setup.parent) == [TARGET]
    assert local_tools.read_parquet_cache_hash(setup.parent) == old


def test_unselected_platform_keeps_prior_write_path(setup, monkeypatch):
    from lsms_library import _country_publication as publisher
    monkeypatch.setattr(publisher, 'supports_cooperative_publication', lambda: False)

    def forbidden(*args, **kwargs):
        pytest.fail('unselected platform must not consult guarded ordinary admission')

    monkeypatch.setattr(publisher, 'publish', forbidden)
    assert ea(setup.new().sample(waves=[TARGET])) == ['41']
    assert local_tools.read_parquet_cache_waves(setup.parent) == [TARGET]
    assert not setup.parent.with_name(setup.parent.name + '.publish.lock').exists()


def test_live_native_contention_leaves_caller_and_incumbent_intact(setup):
    from lsms_library._country_publication import supports_cooperative_publication
    from os import O_RDWR, close, open as open_descriptor
    if not supports_cooperative_publication():
        pytest.skip('requires the cooperative Linux publication route')
    import fcntl

    assert ea(setup.new().sample(waves=[TARGET])) == ['41']
    path = setup.parent
    earlier = (path.stat().st_ino, path.read_bytes())
    lock = path.with_name(path.name + '.publish.lock')
    fd = open_descriptor(lock, O_RDWR)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert ea(setup.new().sample(waves=[PEER])) == ['41']
        assert (path.stat().st_ino, path.read_bytes()) == earlier
        assert local_tools.read_parquet_cache_waves(path) == [TARGET]
        assert not list(path.parent.glob('*.tmp.*'))
    finally:
        close(fd)
    assert ea(setup.new().sample(waves=[PEER])) == ['41']
    assert local_tools.read_parquet_cache_waves(path) == [TARGET, PEER]


def test_readable_hashless_country_cache_is_replaced_after_rebuild(setup, monkeypatch):
    u = setup.new()
    reference = u.sample()
    assert ea(reference) == ['41', '41']
    local_tools.to_parquet(reference.assign(ea='999'), setup.parent, absolute_path=True)
    assert local_tools.read_parquet_cache_hash(setup.parent) is None

    rebuilt = setup.new()
    assert ea(rebuilt.sample()) == ea(reference)
    assert local_tools.read_parquet_cache_hash(setup.parent) == rebuilt._table_cache_hash(TABLE, [TARGET, PEER])
    assert local_tools.read_parquet_cache_waves(setup.parent) == [TARGET, PEER]

    def forbidden(*args, **kwargs):
        pytest.fail('rebuilt Country cache must hit warm on the next request')

    monkeypatch.setattr(country.Wave, 'grab_data', forbidden)
    assert ea(setup.new().sample()) == ea(reference)


@pytest.mark.parametrize('invalid', ['bad-footer', 'empty-stamp', 'non-utf8-stamp'])
def test_publication_keeps_the_unknown_incumbent(setup, invalid):
    import shutil
    import pyarrow.parquet as pq
    from lsms_library import _country_publication as guarded

    if not guarded.supports_cooperative_publication():
        pytest.skip('requires the cooperative Linux publication route')
    u = setup.new()
    u.sample()
    expected = u._table_cache_hash(TABLE, [TARGET, PEER])
    candidate = setup.parent.with_name('prepared.parquet')
    shutil.copyfile(setup.parent, candidate)
    if invalid == 'bad-footer':
        setup.parent.write_bytes(b'not a readable parquet footer')
    else:
        table = pq.read_table(setup.parent)
        metadata = dict(table.schema.metadata or {})
        metadata[local_tools._CACHE_HASH_KEY] = b'' if invalid == 'empty-stamp' else b'\xff'
        pq.write_table(table.replace_schema_metadata(metadata), setup.parent)
    before = setup.parent.read_bytes()

    assert guarded.publish(candidate, setup.parent, admission=guarded.Generation(expected),
                           current_hash=lambda: expected, completed_waves=[TARGET, PEER],
                           declared_waves=[TARGET, PEER]) == 'kept'
    assert setup.parent.read_bytes() == before
    assert candidate.exists()
