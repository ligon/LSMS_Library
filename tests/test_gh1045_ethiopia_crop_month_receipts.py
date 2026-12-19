"""Ethiopia Wave writers report native MONTHs without changing crop rows."""
import ast
import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library import datetime_parse as dt
from lsms_library.paths import countries_root


WAVES = {
    '2011-12': ('ph_s9q13_b', 'pp_s4q12_a'),
    '2013-14': ('ph_s9q07_b', 'pp_s4q12_a'),
    '2015-16': ('ph_s9q07_b', 'pp_s4q12_a'),
    '2018-19': ('s9q08b', 's4q13a'),
    '2021-22': ('s9q08b', 's4q13a'),
}


@pytest.fixture
def eth(monkeypatch):
    monkeypatch.delenv('LSMS_DATE_STRICT', raising=False)
    monkeypatch.setattr(dt, '_DATETIME_LEDGER', {})
    source = countries_root() / 'Ethiopia' / '_' / 'ethiopia.py'
    monkeypatch.syspath_prepend(str(source.parent))
    spec = importlib.util.spec_from_file_location('ethiopia_crop_month_receipts_test', source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize('wave', WAVES)
def test_owned_month_bindings_in_each_wave_writer(wave):
    src = countries_root() / 'Ethiopia' / wave / '_' / 'crop_production.py'
    module = ast.parse(src.read_text())
    calls = [node for node in ast.walk(module) if isinstance(node, ast.Call)
             and isinstance(node.func, ast.Name)]

    def call(name):
        return next(node for node in calls if node.func.id == name)

    bindings = {kw.arg: kw.value for kw in call('dict').keywords}
    assert tuple(ast.literal_eval(bindings[k]) for k in ('harvest_month', 'pl_month')) == WAVES[wave]
    read = [c for c in calls if c.func.id == 'get_dataframe' and c.keywords
            and c.keywords[0].arg == 'convert_categoricals'
            and ast.literal_eval(c.keywords[0].value) is False]
    for section in ('sect9_ph_', 'sect4_pp_'):
        assert sum(section in ast.literal_eval(c.args[0]) for c in read) == 1
    builder = call('crop_production_for_wave')
    assert ast.literal_eval(builder.args[0]) == wave
    assert any(k.arg == 'audit_months' and ast.literal_eval(k.value) is True for k in builder.keywords)
    audit = next(k.value for k in call('to_parquet').keywords if k.arg == 'datetime_audit')
    assert audit.func.id == 'wave_datetime_audit'
    assert [ast.literal_eval(a) for a in audit.args] == ['Ethiopia', 'crop_production', wave]


def test_month_receipt_uses_numeric_intake_and_preserves_display(eth):
    harvest, _ = WAVES['2011-12']
    raw = pd.Series([*range(1, 14), '2.0', '2e0', 2.5, 0, 14,
                     'Pagume', 'September', None, '  '], name=harvest)
    with pytest.warns(dt.DatetimeParseWarning) as seen:
        actual = eth._greg_month(raw, wave='2011-12')
    pd.testing.assert_series_equal(actual, eth._greg_month(raw))
    assert actual.iloc[[0, 12]].tolist() == [9, 9]
    assert len(seen) == 1
    report, = dt.wave_datetime_audit('Ethiopia', 'crop_production', '2011-12')
    assert report is seen[0].message.report
    assert [report[k] for k in ('n', 'parsed', 'missing', 'out_of_range', 'unparsed', 'sentinel')] == [22, 15, 2, 3, 2, 0]
    assert report['calendar'] == 'ethiopian' and report['kind'] == 'month'
    assert report['column'] == harvest
    assert not any(k in report['examples']['unparsed'] for k in ('Pagume', 'September'))


def test_typed_nonfinite_operands_remain_out_of_range(eth):
    raw = pd.Series([float('inf'), float('-inf'), 13], name='ph_s9q13_b')
    with pytest.warns(dt.DatetimeParseWarning):
        out = eth._greg_month(raw, wave='2011-12')
    assert out.isna().tolist() == [True, True, False] and out.iloc[-1] == 9
    report, = dt.wave_datetime_audit('Ethiopia', 'crop_production', '2011-12')
    assert (report['out_of_range'], report['unparsed']) == (2, 0)


def test_owned_scope_keeps_first_planting_and_witnesses_only_opened_columns(eth):
    wave = '2011-12'
    hm, pm = WAVES[wave]
    keys = {'hh': ['HH1', 'HH2'], 'holder': ['H1', 'H2'], 'parcel': [1, 1],
            'field': [1, 1], 'code': [7, 7]}
    colmap = {'hhid': 'hh', 'holder_id': 'holder', 'parcel_id': 'parcel', 'field_id': 'field',
              'crop_code': 'code', 'quantity': 'qty', 'harvest_month': hm,
              'pl_crop_code': 'code', 'pl_month': pm}
    harvest = pd.DataFrame({**keys, 'qty': [7.25, 1.0], hm: [1, 13]})
    harvest = pd.concat([harvest, harvest.iloc[[0]]], ignore_index=True)
    planting = pd.DataFrame({**keys, pm: [13, 2]})
    planting = pd.concat([planting, planting.iloc[[0]].assign(**{pm: 4})], ignore_index=True)

    def build(h, p, *, owned=True):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', eth.Sect9RepeatRecordWarning)
            return eth.crop_production_for_wave(wave, h, p, None, colmap, audit_months=owned)

    stock = build(harvest, planting, owned=False)
    assert dt.wave_datetime_audit('Ethiopia', 'crop_production', wave) is None
    pd.testing.assert_frame_equal(build(harvest, planting), stock)
    assert stock['planting_month'].tolist() == [9, 10]
    assert stock['harvest_month'].tolist() == [9, 9]
    audit = lambda: dt.wave_datetime_audit('Ethiopia', 'crop_production', wave)
    assert {r['column']: r['n'] for r in audit()} == {hm: 2, pm: 3}
    dt._clear_datetime_reports()
    assert build(harvest, planting.iloc[:0])['planting_month'].isna().all()
    assert {r['column']: r['n'] for r in audit()} == {hm: 2, pm: 0}
    for report in audit():
        assert report['calendar'] == 'ethiopian'
        assert dt._valid_date_report_counts(report)
    dt._clear_datetime_reports()
    build(harvest.drop(columns=[hm]), None)
    assert audit() is None
