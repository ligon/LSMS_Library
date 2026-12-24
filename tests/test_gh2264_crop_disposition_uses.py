"""Which uses each wave of ``crop_disposition`` asks and ships (issue 2264).

A use the instrument does not ask has no row, so without a record "not asked"
cannot be told from "nobody answered".  ``countries/{C}/_/crop_disposition_uses.yml``
records it per wave; it rides on ``attrs['crop_disposition_uses']`` and through
``Feature()`` by one ``_ATTRS_CARRIERS`` entry.  Read path only.
"""
import importlib.util
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import crop_disposition_uses as U
from lsms_library import feature as F
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml


def _declaring():
    out = []
    for path in sorted(Path(countries_root()).glob('*/_/data_scheme.yml')):
        scheme = (load_yaml(path) or {}).get('Data Scheme') or {}
        if 'crop_disposition' in scheme:
            out.append(path.parent.parent.name)
    return out


def _waves_declaring(country):
    return sorted(p.parent.parent.name for p in
                  Path(countries_root(), country).glob('*/_/data_info.yml')
                  if 'crop_disposition' in (load_yaml(p) or {}))


DECLARING = _declaring()


def test_every_country_serving_the_table_has_a_record():
    assert DECLARING == ['Burkina_Faso', 'Ethiopia', 'Mali']
    for country in DECLARING:
        assert U.uses_path(country).exists(), country


@pytest.mark.parametrize('country', DECLARING)
def test_the_record_covers_exactly_the_waves_that_build_the_table(country):
    records = U.uses_records(country)
    assert sorted(records) == _waves_declaring(country)
    vocab = U.vocabulary()
    for wave, rec in records.items():
        assert rec['asked'] and set(rec['asked']) <= set(vocab)
        assert set(rec['shipped']) | set(rec['asked_not_shipped']) == set(rec['asked'])
        assert 'sold' in rec['asked'], (country, wave)
        assert set(rec['questions']) == set(rec['asked'])


def test_ethiopia_record_is_the_builders_spec():
    """The yml and ``_/ethiopia_crop_disposition.py WAVES`` / ``SECTION12`` say the same
    thing: the same uses per wave, the same question stems and the same gates."""
    path = Path(countries_root(), 'Ethiopia', '_', 'ethiopia_crop_disposition.py')
    spec = importlib.util.spec_from_file_location('_eth_cd_for_2264', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    records = U.uses_records('Ethiopia')
    assert sorted(records) == sorted(mod.WAVES)
    assert sorted(w for w in records if 'also' in records[w]) == sorted(mod.SECTION12)
    pairs = [(wave, w, records[wave]) for wave, w in mod.WAVES.items()]
    for wave, w in mod.SECTION12.items():
        assert len(records[wave]['also']) == 1
        pairs.append((wave, w, records[wave]['also'][0]))
    for wave, w, rec in pairs:
        questions = {**{u['use']: u['stem'] for u in w['uses']}, **dict(w['shares']['uses'])}
        assert sorted(rec['asked']) == sorted(questions), wave
        assert rec['questions'] == questions, wave
        assert rec['gates'] == {u['use']: u['gate'] for u in w['uses'] if u['gate']}, wave
        assert rec['asked_not_shipped'] == [], wave


@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso'])
def test_ehcvm2_record_is_the_shared_builders_spec(country):
    from lsms_library import crop_disposition as cd
    rec = U.uses_records(country)['2021-22']
    assert rec['questions'] == {use: stem for use, stem, _, _ in cd.EHCVM2_USES}
    assert rec['gates'] == {use: gate for use, _, gate, _ in cd.EHCVM2_USES if gate}
    assert rec['asked_not_shipped'] == []


def _write(tmp_path, monkeypatch, text):
    path = tmp_path / 'crop_disposition_uses.yml'
    path.write_text(text, encoding='utf-8')
    monkeypatch.setattr(U, 'uses_path', lambda country: path)
    U.uses_records.cache_clear()
    return path


GOOD = """
'2021-22':
  instrument: x
  source: y
  uses:
    consumed: {question: q1, shipped: true}
    sold: {question: q2, gate: g2, shipped: false}
"""


def test_a_good_record_reads(tmp_path, monkeypatch):
    _write(tmp_path, monkeypatch, GOOD)
    try:
        rec = U.uses_records('X')['2021-22']
        assert rec['asked'] == ['consumed', 'sold']
        assert rec['shipped'] == ['consumed'] and rec['asked_not_shipped'] == ['sold']
        assert rec['gates'] == {'sold': 'g2'}
    finally:
        U.uses_records.cache_clear()


@pytest.mark.parametrize('bad', [
    GOOD.replace('consumed:', 'eaten:'),                   # not in the vocabulary
    GOOD.replace('  source: y\n', ''),                     # no locator
    GOOD.replace('shipped: true', 'shipped: yes please'),  # not a bool
    GOOD.replace('question: q1, ', ''),                    # no question
    GOOD.replace("'2021-22':", '2021:'),                   # unquoted wave
    GOOD + "  colour: red\n",                              # unknown field
    GOOD + "  also: {instrument: a, source: b}\n",         # not a list
    GOOD + "  also:\n    - {instrument: a, source: b}\n",  # a section with no uses
    GOOD + "  also:\n    - {instrument: a, source: b, note: c, "
           "uses: {sold: {question: q, shipped: true}}}\n",  # not a section's field
])
def test_a_bad_record_is_refused(tmp_path, monkeypatch, bad):
    _write(tmp_path, monkeypatch, bad)
    try:
        with pytest.raises(U.CropDispositionUsesError):
            U.uses_records('X')
    finally:
        U.uses_records.cache_clear()


def test_the_refusal_is_not_a_builtin_a_handler_reads_as_absence():
    assert not issubclass(U.CropDispositionUsesError, (ValueError, KeyError,
                                                        RuntimeError, FileNotFoundError))


def test_attach_names_only_the_waves_served_and_feature_carries_it():
    idx = pd.MultiIndex.from_tuples([('2013-14', 'h', 'Teff', 'p', 'sold')],
                                    names=['t', 'i', 'j', 'production_obs', 'use'])
    df = pd.DataFrame({'Quantity': [1.0]}, index=idx)
    U.attach(df, 'Ethiopia')
    assert list(df.attrs[U.ATTRS_KEY]) == ['Ethiopia']
    assert list(df.attrs[U.ATTRS_KEY]['Ethiopia']) == ['2013-14']
    other = pd.DataFrame({'Quantity': [1.0]}, index=pd.MultiIndex.from_tuples(
        [('2021-22', 'h', 'Mais', 'sold')], names=['t', 'i', 'crop', 'use']))
    U.attach(other, 'Mali')
    carrier = [c for c in F._ATTRS_CARRIERS if c.name == 'crop_disposition_uses']
    assert len(carrier) == 1 and carrier[0].keys == (U.ATTRS_KEY,)
    result = pd.concat([df.reset_index(), other.reset_index()])
    assert U.ATTRS_KEY not in result.attrs          # the concat drops it ...
    carrier[0].attach(result, [df.attrs, other.attrs])
    assert sorted(result.attrs[U.ATTRS_KEY]) == ['Ethiopia', 'Mali']   # ... the carrier restores it


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso', 'Ethiopia'])
def test_the_served_frame_asks_what_the_record_says(country):
    """Each wave serves rows for exactly the shipped uses, each use from the
    question the record names, and the attrs describe the served waves."""
    import lsms_library as ll
    try:
        df = ll.Country(country).crop_disposition()
    except FileNotFoundError as exc:             # pragma: no cover - no microdata
        # Only a source not held skips; any other exception fails (PR #2287
        # review, F1; test_gh2015_crop_valuation._held).
        pytest.skip(f'{country} crop_disposition: a source file is not held here: {exc}')
    record = df.attrs[U.ATTRS_KEY][country]
    flat = df.reset_index()
    served = {}
    for (wave, use), group in flat.groupby(['t', 'use'], observed=True):
        served.setdefault(str(wave), {})[str(use)] = set(group['source_variable'].astype(str))
    assert sorted(record) == sorted(served)
    for wave, uses in served.items():
        rec = record[wave]
        sections = [rec, *rec.get('also', ())]
        assert set(uses) == {u for s in sections for u in s['shipped']}, wave
        for use, stems in uses.items():
            assert stems == {s['questions'][use] for s in sections if use in s['questions']}, \
                (wave, use, stems)
