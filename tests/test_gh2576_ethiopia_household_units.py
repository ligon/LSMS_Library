"""Ethiopia 2021–22 household Section 12C, separate from the holder harvest."""
from importlib import import_module

import pandas as pd
import pytest

from lsms_library import Country, Feature
from lsms_library.derivations import resolve_callable
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


WAVE = '2021-22'
TABLE = 'household_crop_production'
HOOK = 'lsms_library.countries.Ethiopia.2021-22._.mapping:'
KEY = 'Ethiopia::household_crop_production::written-square-metres'
DATA = countries_root() / 'Ethiopia' / WAVE / 'Data'


def test_specific_written_unit_required():
    derive = resolve_callable(HOOK + 'derive_written_square_metres')
    raw = pd.DataFrame({'s12cq02a': [72, 72, 72, 72, None],
                        's12cq02b': [11, 11, 11, 7, 11],
                        's12cq02b_os': [' Meter SQUARE ', 'square', None,
                                        ' Meter SQUARE ', ' Meter SQUARE ']})
    assert derive(raw).array.equals(pd.array([0.0072, None, None, None, None], dtype='Float64'))


def test_match_requires_the_crop_unit_and_size_and_keeps_other_out(monkeypatch):
    convert = resolve_callable(HOOK + '_household_crop_kg')
    factors = pd.DataFrame({
        'crop_code': 410, 'unit_cd': [22, 22, 22, 900],
        'u': ['Crate Medium', 'Crate Medium', 'Crate', 'Other'],
        'KgFactor': [2., 3., 4., 5.], '_national': [True, False, True, True],
    })
    def mock_resolve(spec):
        if spec.endswith(':_crop_cf_table'):
            return lambda wave: factors
        return resolve_callable(spec)

    monkeypatch.setattr(import_module('lsms_library.derivations'), 'resolve_callable', mock_resolve)
    rows = pd.DataFrame({
        'CropCode': [410, 410, 411, 410, 410, 410, 411, 411],
        'UnitCode': [22, 22, 22, 23, 900, 22, 1, 3],
        'Unit': ['Crate (Medium)', 'Crate (Small)', 'Crate', 'Crate', 'Other', 'Crate',
                 'Kilogram', 'Quintal'],
        'Quantity': [7, 7, 7, 7, 0, None, 0, 7],
    })
    out = convert(rows)
    assert out.index.equals(rows.index)
    assert out.Quantity_kg.array.equals(
        pd.array([14, None, None, None, None, None, 0, 700], dtype='Float64'))
    assert out.KgSource.notna().equals(out.Quantity_kg.notna())
    assert out.KgPerUnit.notna().equals(out.Quantity_kg.notna())


def test_the_national_table_is_a_cache_dependency(monkeypatch):
    from lsms_library import country

    wave = Country('Ethiopia', preload_panel_ids=False)[WAVE]
    original = wave._input_hash(TABLE)
    fingerprint = country.source_fingerprint

    def changed(path):
        return 'revised' if path.name == 'crop_cf_wave5.dta' else fingerprint(path)

    monkeypatch.setattr(country, 'source_fingerprint', changed)
    assert original != wave._input_hash(TABLE)


@pytest.fixture(scope='module')
def roster():
    et = Country('Ethiopia')
    served = et.household_crop_production(waves=[WAVE])
    raw = get_dataframe(DATA / 'sect12c_hh_w5.dta', convert_categoricals=False, missing_codes=False)
    keys = [raw[k].map(format_id) for k in ('household_id', 'field_id', 'crop_id')]
    raw.index = pd.MultiIndex.from_arrays(
        [[WAVE] * len(raw), *keys], names=['t', 'i', 'field_id', 'crop_id'])
    lines = served.droplevel('v').reorder_levels(raw.index.names)
    assert lines.index.is_unique and raw.index.is_unique
    assert len(lines) == len(raw) == 1096 and raw.index.isin(lines.index).all()
    return et, lines.reindex(raw.index), raw


@pytest.mark.requires_s3
class TestHouseholdUnits:
    def test_area_and_all_other_answers(self, roster):
        et, rows, raw = roster
        unit = raw.s12cq02b
        written = raw.s12cq02b_os.astype('string')
        written = written.where(written.str.strip().ne(''))
        assert rows.AreaUnitOther.equals(written)
        assert written.notna().equals(unit.eq(11))
        assert written.count() == 25
        inputs = et.derivation_inputs(KEY, wave=WAVE)
        cols = ['s12cq02a', 's12cq02b', 's12cq02b_os']
        assert inputs.sort_index().equals(raw.loc[unit.eq(11), cols].sort_index())
        interpreted = et.derivations()[KEY].resolve()(inputs)
        assert interpreted.count() == 3
        assert interpreted.sum() == pytest.approx(.0236)
        assert rows.Derivation.dropna().value_counts().to_dict() == {KEY: 3}
        assert rows.Derivation.notna().equals(interpreted.reindex(raw.index).notna())
        direct = unit.isin([1, 2])
        # GH #2576's 892 includes the blank roster line among the local units.
        assert direct.sum() == 179 and unit.between(3, 10).sum() == 891
        assert unit.isna().sum() == 1
        expected = raw.s12cq02a.astype('Float64').where(direct)
        expected.loc[unit.eq(2)] /= 10_000
        assert rows.Area.equals(expected.fillna(interpreted))
        assert rows.Area.count() == 182

    def test_count_each_field_once_and_retain_both_crops(self, roster):
        _, rows, _ = roster
        area = rows[['ReportedArea', 'AreaUnitCode', 'AreaUnit', 'AreaUnitOther', 'Area']]
        fields = area.groupby(level=['t', 'i', 'field_id'])
        assert fields.nunique(dropna=False).eq(1).all(axis=None)
        unique = fields.first()
        assert len(unique) == 1094 and unique.Area.count() == 181
        assert unique.Area.dropna().index.get_level_values('i').nunique() == 137
        assert unique.Area.sum() == pytest.approx(1207.843075, abs=1e-6)
        assert rows.Area.sum() - unique.Area.sum() == pytest.approx(.03)
        large = unique.loc[unique.Area.gt(50)]
        high = rows.loc[rows.Quantity_kg.gt(10_000)]
        assert len(large) == len(high) == 4
        assert large.Area.sum() == 1060 and high.Quantity_kg.sum() == 170000
        assert high.UnitCode.eq(3).all()
        assert not large.index.get_level_values('i').isin(high.index.get_level_values('i')).any()

    def test_kg_against_national_source_without_aliases(self, roster):
        _, rows, raw = roster
        cf = get_dataframe(DATA / 'crop_cf_wave5.dta', convert_categoricals=False)
        pair = cf.crop_code.eq(74) & cf.unit_cd.eq(62)
        assert sorted(cf.loc[pair, 'mean_cf_nat']) == pytest.approx([4.34, 6.125])
        cf = cf[~(pair & cf.mean_cf_nat.eq(6.125))]
        factors = cf.set_index(['crop_code', 'unit_cd']).mean_cf_nat
        assert factors.index.is_unique
        unit = raw.s12cq07b
        keys = pd.MultiIndex.from_arrays([raw.s12cq01b, unit])
        scale = pd.Series(factors.reindex(keys).array, index=raw.index, dtype='Float64')
        metric = unit.isin([1, 3])
        assert (metric & scale.isna()).sum() == 4
        scale.loc[unit.eq(1)] = 1.
        scale.loc[unit.eq(3)] = 100.
        assert rows.KgPerUnit.equals(scale)
        assert rows.Quantity_kg.equals(scale * raw.s12cq07a.astype('Float64'))
        assert rows.KgSource.notna().equals(scale.notna())
        assert rows.KgSource.value_counts().to_dict() == {
            'metric': 686, 'national-extension': 306, 'national-extension-inferred-size': 8}
        assert rows.KgSource[metric].eq('metric').all()
        size = unit.eq(113) & scale.notna()
        assert size.sum() == 8 and rows.KgSource[size].eq('national-extension-inferred-size').all()
        assert rows.Quantity_kg[size].sum() == pytest.approx(500.236)
        assert rows.Quantity_kg[metric].sum() == 487249
        assert rows.Quantity_kg.sum() == pytest.approx(500298.115, abs=.001)
        assert (unit.eq(900) & scale.isna()).sum() == 31
        assert rows.Quantity.eq(0).sum() == 42 and rows.Quantity_kg.eq(0).sum() == 15
        assert (rows.Quantity.eq(0) & rows.Quantity_kg.isna()).sum() == 27
        covered = rows.Quantity_kg.notna().groupby(level='i')
        assert covered.any().sum() == 347 and covered.all().sum() == 298

    def test_derivation_and_units_survive_country_and_feature(self, roster):
        et, rows, _ = roster
        warm = et.household_crop_production()
        stack = Feature(TABLE)(countries=['Ethiopia'])
        for frame in (warm, stack):
            assert frame.attrs['derivations']['Ethiopia'][KEY]['rows'] == 3
        for frame in (warm, stack.xs('Ethiopia', level='country')):
            lines = frame.droplevel('v').reorder_levels(rows.index.names)
            assert lines.sort_index().equals(rows.sort_index())
