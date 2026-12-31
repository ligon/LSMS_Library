"""Tests for GH #1009: Panama geography, survey-domain, and Region lookup audit.

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data): exercise
     cluster homogeneity checks (both single-valued and colliding ``upm``),
     Province-vs-Domain orthogonality and ``dom1997`` label-swap detection,
     candidate harmonized Region assignment, ``Country._add_market_index``
     resolution without ``MarketFallbackWarning``, regional price dispersion,
     and the AST / ``_BUILD_TRANSFORMS`` closure / deterministic 64-hex
     no-build-import invariants.
  2. ``@pytest.mark.requires_s3`` held-data verification tests on ``Panama``
     (``1997``, ``2003``, ``2008``): pin ``18,353`` ``sample`` rows (``0`` null
     ``v``), exact presence, value sets, and ``(t, v)`` homogeneity / collision
     counts across ``INFORM.DTA``, ``E97BASE2.DTA``, ``E03BASE.DTA``, and
     ``02hogar.dta``, the current GH ``#1913`` ``MarketFallbackWarning``
     baseline, and simulated ``market='Region'`` coverage.
"""
from __future__ import annotations

import ast
import re
import unicodedata
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import (
    _build_registry,
    _panama_region_lookup_audit as aud,
    country as country_mod,
)
from lsms_library.paths import countries_root

_HEX64_RE = re.compile(r'^[0-9a-f]{64}$')


def _synthetic_panama_like_wave() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Synthetic household frame mirroring Panama 1997/2003 upm reuse and cross-cutting domains."""
    df_cat = pd.DataFrame({
        'hh': ['h1', 'h2', 'h3', 'h4', 'h5', 'h6'],
        'upm': [1, 1, 1, 1, 2, 2],
        'region': ['CENTRAL', 'CENTRAL', 'OCCIDENT', 'OCCIDENT', 'CENTRAL', 'CENTRAL'],
        'area': ['URBANA', 'URBANA', 'INDIGENA', 'INDIGENA', 'RURAL', 'RURAL'],
        'prov': ['Coclé', 'Coclé', 'Chiriquí', 'Chiriquí', 'Coclé', 'Coclé'],
        'dominio': ['Región Central', 'Región Central', 'Indígena', 'Indígena', 'Difícil Acceso', 'Difícil Acceso'],
        'regplan': ['Región Central', 'Región Central', 'Región Occidental', 'Región Occidental', 'Región Central', 'Región Central'],
    })
    df_raw = pd.DataFrame({
        'hh': ['h1', 'h2', 'h3', 'h4', 'h5', 'h6'],
        'upm': [1, 1, 1, 1, 2, 2],
        'region': [2, 2, 1, 1, 2, 2],
        'area': [1, 1, 3, 3, 2, 2],
        'prov': [2, 2, 4, 4, 2, 2],
        'dominio': [2, 2, 4, 4, 5, 5],
        'regplan': [2, 2, 1, 1, 2, 2],
    })
    return df_cat, df_raw


class TestOfflinePanamaRegionAudit:
    def test_cluster_homogeneity_detects_shared_upm_and_composite_key(self):
        df_cat, df_raw = _synthetic_panama_like_wave()
        inv = aud.inventory_geography_columns(
            df_cat, df_raw, ['prov', 'dominio', 'region', 'area', 'regplan'],
            source_key='synth', wave='1997', upm_col='upm',
        ).set_index('column')

        # Raw upm=1 spans both Coclé (CENTRAL/URBANA) and Chiriquí (OCCIDENT/INDIGENA)
        assert inv.loc['prov', 'total_upms'] == 2
        assert inv.loc['prov', 'multi_upms'] == 1
        assert inv.loc['prov', 'rows_in_multi_upms'] == 4
        assert inv.loc['prov', 'max_vals_per_upm'] == 2
        assert bool(inv.loc['prov', 'upm_single_valued']) is False

        # Each column is constant within (region, area, upm); that does not make it a PSU
        comp = aud.check_cluster_homogeneity(
            df_cat, ['region', 'area', 'upm'], ['prov', 'dominio', 'regplan'],
        ).set_index('column')
        assert (comp['n_clusters'] == 3).all()
        assert (comp['multi_cluster_count'] == 0).all()
        assert (comp['rows_in_multi_clusters'] == 0).all()
        assert comp['is_single_valued'].all()

        with pytest.raises(KeyError, match='corregim'):
            aud.inventory_geography_columns(df_cat, df_raw, ['prov', 'corregim'], upm_col='upm')

    def test_province_domain_orthogonality_and_dom1997_swap_detection(self):
        df_cat, _ = _synthetic_panama_like_wave()
        ortho_dom = aud.check_province_domain_orthogonality(
            df_cat, province_col='prov', domain_col='dominio', region_col='regplan', area_col='area',
        )
        assert ortho_dom['provinces_split_across_domains'] == ['Coclé']
        assert ortho_dom['is_domain_function_of_province'] is False
        assert ortho_dom['is_region_function_of_province'] is True

        # Synthetic E03BASE dom1997 code 4/5 swap
        e03_cat = pd.DataFrame({
            'prov': ['Darién', 'Darién', 'Comarca Ngobe Bugle', 'Bocas del Toro'],
            'area': ['Rural No Indígena', 'Urbana', 'Rural Indígena', 'Rural Indígena'],
            'dom1997': ['Indígenas', 'Indígenas', 'Difícil Acceso', 'Difícil Acceso'],
        })
        e03_raw = pd.DataFrame({
            'prov': [5, 5, 12, 1],
            'area': [2, 1, 3, 3],
            'dom1997': [4, 4, 5, 5],
        })
        swap = aud.detect_dom1997_label_swap(e03_cat, e03_raw)
        assert swap['has_label_swap'] is True
        assert swap['code4_provinces'] == ['Darién']
        assert swap['code4_indigenous_area_rows'] == 0
        assert swap['code5_indigenous_area_rows'] == 2
        # Not a swap unless code 5 carries the counterpart label, and code 4 has rows.
        other = e03_cat.assign(dom1997=['Indígenas'] * 2 + ['Región Oriental'] * 2)
        assert not aud.detect_dom1997_label_swap(other, e03_raw)['has_label_swap']
        assert not aud.detect_dom1997_label_swap(e03_cat.iloc[2:], e03_raw.iloc[2:])['has_label_swap']

    def test_assign_candidate_regions_and_unknown_code_refusal(self):
        hh = pd.DataFrame({
            't': ['1997', '2003', '2003', '2008'],
            'i': ['1', '2', '3', '4'],
            'prov_code': [3, 10, 1, 12],
            'area_code': [3, 3, 3, 3],
        })
        out = aud.assign_candidate_regions(hh)
        assert out['prov_comarca'].tolist() == [
            'Colón', 'Comarca Kuna Yala', 'Bocas del Toro', 'Comarca Ngöbe-Buglé',
        ]
        assert out['prov_comarcas_pooled'].tolist() == [
            'Colón', 'Comarcas Indígenas', 'Bocas del Toro', 'Comarcas Indígenas',
        ]
        assert out['regplan_from_prov'].tolist() == [
            'Región Metropolitana', 'Región Oriental', 'Región Occidental', 'Región Occidental',
        ]
        assert out['doprov_indig'].tolist() == ['Área Indígena'] * 4

        bad = hh.assign(prov_code=[99, 1, 2, 3])
        with pytest.raises(ValueError, match='Unexpected Panama province/comarca codes'):
            aud.assign_candidate_regions(bad)
        # A Comarca code in 1997, and a missing or unknown area, have no label.
        with pytest.raises(ValueError, match='province'):
            aud.assign_candidate_regions(hh.assign(prov_code=[10, 10, 1, 12]))
        for area in (pd.NA, 4, 9):
            with pytest.raises(ValueError, match='area'):
                aud.assign_candidate_regions(hh.assign(area_code=[3, 3, 3, area]))

    def test_geography_joins_sample_one_to_one_on_the_same_cluster(self):
        sample = pd.DataFrame({
            'i': ['1', '2'], 't': ['1997', '1997'], 'v': ['7', '8'],
        }).set_index(['i', 't'])
        geo = pd.DataFrame({'t': ['1997', '1997'], 'i': ['2', '1'], 'v_current': ['8', '7'], 'x': ['b', 'a']})
        joined = aud.join_geography_to_sample(sample, geo).set_index('i')
        assert joined['x'].to_dict() == {'1': 'a', '2': 'b'}
        with pytest.raises(ValueError, match='only one'):
            aud.join_geography_to_sample(sample, geo.iloc[:1])
        with pytest.raises(ValueError, match='another v'):
            aud.join_geography_to_sample(sample, geo.assign(v_current=['7', '8']))
        with pytest.raises(pd.errors.MergeError):
            aud.join_geography_to_sample(sample, pd.concat([geo, geo]))

    def test_market_region_resolution_without_warning_and_price_dispersion(self):
        sample_with_region = pd.DataFrame({
            'i': ['a1', 'a2', 'a3', 'a4', 'b1', 'b2', 'b3', 'b4'],
            't': ['2008'] * 8,
            'v': ['1', '1', '1', '1', '2', '2', '2', '2'],
            'Region': ['Panamá'] * 4 + ['Darién'] * 4,
        }).set_index(['i', 't'])

        prices = pd.DataFrame({
            't': ['2008'] * 8,
            'v': ['1', '1', '1', '1', '2', '2', '2', '2'],
            'i': ['a1', 'a2', 'a3', 'a4', 'b1', 'b2', 'b3', 'b4'],
            'j': ['Arroz(Todos)'] * 8,
            'u': ['lbs'] * 8,
            's': ['purchased'] * 8,
            'Price': [1.0, 1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 2.0],
        }).set_index(['t', 'v', 'i', 'j', 'u', 's'])
        before = prices.copy(deep=True)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            resolved = aud.attach_region_via_sample(prices, sample_with_region, column='Region')

        pd.testing.assert_frame_equal(prices, before)
        mf_warns = [w for w in caught if issubclass(w.category, country_mod.MarketFallbackWarning)]
        assert mf_warns == []
        assert 'market_fallback' not in resolved.attrs
        assert 'm' in resolved.index.names and 'v' not in resolved.index.names
        m_series = pd.Series(resolved.index.get_level_values('m'))
        assert int(m_series.isna().sum()) == 0
        assert set(m_series.unique()) == {'Panamá', 'Darién'}
        assert resolved.attrs['n_unlabelled'] == 0
        blank = sample_with_region.assign(Region=['Panamá'] * 4 + [pd.NA] * 4)
        assert aud.attach_region_via_sample(prices, blank).attrs['n_unlabelled'] == 4

        disp = aud.compute_regional_price_dispersion(
            resolved, price_col='Price', market_level='m', group_levels=('t', 'j'),
            min_obs_per_market=4, min_markets=2,
        )
        assert disp['n_cells'] == 1
        assert disp['median_max_min_ratio'] == pytest.approx(2.0)
        assert disp['median_cv'] == pytest.approx(np.std([1.0, 2.0], ddof=1) / 1.5)

    def test_zero_build_closure_coupling_sanctioned_io_and_deterministic_cache_hashes(self):
        target_mod = 'lsms_library._panama_region_lookup_audit'

        # 1. Verify _BUILD_TRANSFORMS closure has zero coupling to the audit module
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f'Expected non-empty closure parts for {name}'
            assert not any(
                p.split('=', 1)[0].startswith(target_mod) for p in parts
            ), f'{target_mod} leaked into _BUILD_TRANSFORMS[{name!r}]'

        # 2. Verify no library core file or Panama config script imports the audit module
        pkg_root = Path(ll.__file__).resolve().parent
        checked_files = [
            pkg_root / 'country.py',
            pkg_root / 'transformations.py',
            pkg_root / 'local_tools.py',
            *sorted((countries_root() / 'Panama').rglob('*.py')),
        ]
        assert len(checked_files) >= 8
        for path in checked_files:
            tree = ast.parse(path.read_text(encoding='utf-8'))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all('_panama_region_lookup_audit' not in a.name for a in node.names), path
                elif isinstance(node, ast.ImportFrom):
                    assert '_panama_region_lookup_audit' not in (node.module or ''), path

        # 3. Verify the audit module itself uses only sanctioned IO (no pyreadstat / read_stata)
        audit_src = (pkg_root / '_panama_region_lookup_audit.py').read_text(encoding='utf-8')
        audit_tree = ast.parse(audit_src)
        for node in ast.walk(audit_tree):
            if isinstance(node, ast.Import):
                assert all(a.name != 'pyreadstat' for a in node.names)
            elif isinstance(node, ast.ImportFrom):
                assert (node.module or '').split('.')[0] != 'pyreadstat'
            elif isinstance(node, ast.Attribute):
                assert node.attr != 'read_stata'

        # 4. Verify Panama table and wave cache hashes are deterministic 64-char hex (no hardcoded hashes)
        pa = ll.Country('Panama')
        for table in ('sample', 'food_acquired'):
            h1 = pa._table_cache_hash(table, list(pa.waves))
            h2 = pa._table_cache_hash(table, list(pa.waves))
            assert _HEX64_RE.match(h1), f'Invalid cache hash for {table}: {h1!r}'
            assert h1 == h2
        for wave_name in ('1997', '2003', '2008'):
            w = pa[wave_name]
            wh1 = w._input_hash('sample')
            wh2 = w._input_hash('sample')
            assert _HEX64_RE.match(wh1), f'Invalid wave input hash for {wave_name}: {wh1!r}'
            assert wh1 == wh2


@pytest.fixture(scope='module')
def held_panama_audit():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return aud.run_panama_region_lookup_audit()


@pytest.mark.requires_s3
class TestHeldDataGH1009Panama:
    def test_sample_spine_counts_and_zero_null_v(self, held_panama_audit):
        ss = held_panama_audit['sample_summary']
        assert ss['total_rows'] == 18353
        assert ss['null_v'] == 0
        assert ss['by_wave']['1997'] == {'rows': 4945, 'unique_v': 148, 'null_v': 0, 'null_weight': 7}
        assert ss['by_wave']['2003'] == {'rows': 6363, 'unique_v': 159, 'null_v': 0, 'null_weight': 0}
        assert ss['by_wave']['2008'] == {'rows': 7045, 'unique_v': 817, 'null_v': 0, 'null_weight': 0}

    def test_held_geography_columns_missingness_and_upm_homogeneity(self, held_panama_audit):
        inv = held_panama_audit['inventory'].set_index(['source', 'column'])

        # Zero missingness across every held geography column in all four files
        assert int(inv['n_missing'].sum()) == 0

        # 1997 INFORM.DTA (4,945 rows, 148 raw upm values, shared across provinces)
        assert inv.loc[('1997_INFORM', 'provinci'), 'n_unique'] == 9
        assert inv.loc[('1997_INFORM', 'dominio'), 'n_unique'] == 5
        assert inv.loc[('1997_INFORM', 'region'), 'n_unique'] == 4
        assert inv.loc[('1997_INFORM', 'area'), 'n_unique'] == 4
        assert inv.loc[('1997_INFORM', 'narea'), 'n_unique'] == 4
        assert inv.loc[('1997_INFORM', 'provinci'), 'multi_upms'] == 73
        assert inv.loc[('1997_INFORM', 'provinci'), 'rows_in_multi_upms'] == 4109
        assert inv.loc[('1997_INFORM', 'region'), 'multi_upms'] == 77
        assert inv.loc[('1997_INFORM', 'region'), 'rows_in_multi_upms'] == 4195
        assert bool(inv.loc[('1997_INFORM', 'provinci'), 'upm_single_valued']) is False

        # 1997 E97BASE2.DTA (4,938 rows) agrees 100% on all 4,938 matched forms; 7 urban covers absent
        ivb = held_panama_audit['inform_vs_base2']
        assert (ivb['inform_rows'], ivb['base2_rows'], ivb['matched_rows'], ivb['unmatched_rows']) == (4945, 4938, 4938, 7)
        assert all(v == 0 for v in ivb['column_diffs'].values())
        assert ivb['area_vs_narea_diff_rows'] == 63

        # 2003 E03BASE.DTA (6,363 rows, 159 raw upm values, shared across provinces)
        assert inv.loc[('2003_E03BASE', 'prov'), 'n_unique'] == 12
        assert inv.loc[('2003_E03BASE', 'rprov'), 'n_unique'] == 10
        assert inv.loc[('2003_E03BASE', 'doprov20'), 'n_unique'] == 10
        assert inv.loc[('2003_E03BASE', 'dom2003'), 'n_unique'] == 14
        assert inv.loc[('2003_E03BASE', 'estrato'), 'n_unique'] == 25
        assert inv.loc[('2003_E03BASE', 'region'), 'n_unique'] == 6
        assert inv.loc[('2003_E03BASE', 'regplan'), 'n_unique'] == 4
        assert inv.loc[('2003_E03BASE', 'dom1997'), 'n_unique'] == 5
        assert inv.loc[('2003_E03BASE', 'prov'), 'multi_upms'] == 103
        assert inv.loc[('2003_E03BASE', 'prov'), 'rows_in_multi_upms'] == 5927
        assert bool(inv.loc[('2003_E03BASE', 'prov'), 'upm_single_valued']) is False

        # 2008 02hogar.dta (7,045 rows, 817 upm values, each with one value of every column)
        assert inv.loc[('2008_02hogar', 'prov'), 'n_unique'] == 12
        assert inv.loc[('2008_02hogar', 'area'), 'n_unique'] == 3
        assert inv.loc[('2008_02hogar', 'indice'), 'n_unique'] == 26
        for col in ('prov', 'distrito', 'correg', 'area', 'indice'):
            assert inv.loc[('2008_02hogar', col), 'multi_upms'] == 0
            assert bool(inv.loc[('2008_02hogar', col), 'upm_single_valued']) is True

        # Every column tested is constant within (region, area, upm).  The counts are of keys;
        # the designs had 495 (1997), 790 (2003) and 800 (2008) PSUs.
        comp = held_panama_audit['composite_psu']
        assert comp['is_single_valued'].all()
        assert (comp['multi_cluster_count'] == 0).all()
        assert set(comp.loc[comp['wave'] == '1997', 'n_clusters']) == {491}
        assert set(comp.loc[comp['wave'] == '2003', 'n_clusters']) == {798}
        assert set(comp.loc[comp['wave'] == '2008', 'n_clusters']) == {817}

    def test_candidate_names_are_the_files_own(self, held_panama_audit):
        def plain(text):
            bare = unicodedata.normalize('NFKD', text.lower())
            return ''.join(c for c in bare if not unicodedata.combining(c))

        native = held_panama_audit['native_labels']
        for wave in ('1997', '2003', '2008'):
            assert set(native[wave]) == aud.PROVINCE_CODES_BY_WAVE[wave]
            for code in range(1, 10):  # 1997's labels are cut at eight characters
                ours, theirs = plain(aud.PROVINCE_CANONICAL_NAMES[code]), plain(native[wave][code])
                assert ours[:8].strip() == theirs[:8].strip(), (wave, code)
        assert [native['2003'][c] for c in (10, 11, 12)] == [
            'Comarca de San Blas', 'Comarca Emberá', 'Comarca Ngobe Bugle',
        ]
        assert [native['2008'][c] for c in (10, 11, 12)] == [
            'comarca kuna yala', 'comarca emberá', 'comarca ngöbe bugle',
        ]
        assert native['2003_regplan'] == dict(aud.PLANNING_REGION_FROM_PROVINCE)
        # The pooled and indigenous-area candidates split 2003 as the file's own columns do.
        for cand, pairs in held_panama_audit['native_2003'].items():
            assert len(pairs) == 10, cand
            assert pairs['candidate'].is_unique and pairs['native'].is_unique, cand

    def test_orthogonality_and_2003_dom1997_label_swap(self, held_panama_audit):
        ortho = held_panama_audit['orthogonality']

        # 1997: fieldwork region splits provinces (COCLE, HERRERA, PANAMA) and dominio splits 8/9 provinces
        assert ortho['1997']['is_region_function_of_province'] is False
        assert ortho['1997']['provinces_split_across_regions'] == ['COCLE', 'HERRERA', 'PANAMA']
        assert ortho['1997']['is_domain_function_of_province'] is False
        assert len(ortho['1997']['provinces_split_across_domains']) == 8  # only LOS SANT is unsplit

        # 2003: regplan is a deterministic function of prov, whereas fieldwork region splits Colón/Panamá/Veraguas
        assert ortho['2003_regplan']['is_region_function_of_province'] is True
        assert ortho['2003_fieldwork_region']['is_region_function_of_province'] is False
        assert ortho['2003_fieldwork_region']['provinces_split_across_regions'] == ['Colón', 'Panamá', 'Veraguas']

        # 2003 dom1997 code 4 ('Indígenas') holds 339 non-indigenous Darién HH; code 5 ('Difícil Acceso') holds 406 indigenous HH
        swap = held_panama_audit['dom1997_swap']
        assert swap['has_label_swap'] is True
        assert swap['code4_rows'] == 339
        assert swap['code4_provinces'] == ['Darién']
        assert swap['code4_indigenous_area_rows'] == 0
        assert swap['code5_rows'] == 406
        assert swap['code5_indigenous_area_rows'] == 406

    def test_current_gh1913_market_fallback_baseline(self, held_panama_audit):
        fb = held_panama_audit['baseline_fallback']
        assert fb['food_expenditures']['n_rows'] == 501480
        assert fb['food_prices']['n_rows'] == 483661
        assert fb['food_quantities']['n_rows'] == 560263
        assert fb['feature_food_expenditures']['n_rows'] == 501480

        for key in ('food_expenditures', 'food_prices', 'food_quantities'):
            assert fb[key]['m_values'] == ['Panama']
            assert fb[key]['market_fallback_attr'] == {'market': 'Panama', 'column': 'Region'}
            assert fb[key]['n_market_fallback_warnings'] == 1
        assert fb['feature_food_expenditures']['market_fallback_attr'] == {
            'Panama': {'market': 'Panama', 'column': 'Region'},
        }
        assert fb['feature_food_expenditures']['n_market_fallback_warnings'] == 1

    def test_simulated_market_region_candidates_coverage_and_dispersion(self, held_panama_audit):
        sim = held_panama_audit['simulations'].set_index('candidate')
        assert list(sim.index) == list(aud.CANDIDATE_REGION_SCHEMES)

        # Every household and food row gets a label under each candidate
        assert (sim['sample_rows'] == 18353).all()
        assert (sim['sample_null_region'] == 0).all()
        assert (sim['food_expenditures_rows'] == 501480).all()
        assert (sim['food_expenditures_null_m'] == 0).all()
        assert (sim['food_prices_kg_rows'] == 483661).all()
        assert (sim['food_prices_kg_null_m'] == 0).all()
        assert (sim['food_quantities_rows'] == 560263).all()
        assert (sim['food_quantities_null_m'] == 0).all()
        assert (sim['food_prices_uv_null_m'] == 0).all()
        assert (sim['n_unlabelled'] == 0).all()
        assert (sim['n_market_fallback_warnings'] == 0).all()
        assert (~sim['has_market_fallback_attr']).all()

        # Market counts per wave
        assert tuple(sim.loc['prov_comarca', ['markets_1997', 'markets_2003', 'markets_2008', 'markets_total_unique']]) == (9, 12, 12, 12)
        assert tuple(sim.loc['prov_comarcas_pooled', ['markets_1997', 'markets_2003', 'markets_2008', 'markets_total_unique']]) == (9, 10, 10, 10)
        assert tuple(sim.loc['regplan_from_prov', ['markets_1997', 'markets_2003', 'markets_2008', 'markets_total_unique']]) == (4, 4, 4, 4)
        assert tuple(sim.loc['doprov_indig', ['markets_1997', 'markets_2003', 'markets_2008', 'markets_total_unique']]) == (10, 10, 10, 10)

        # Spread of market medians, each on its own cells: a description, not a ranking
        assert sim.loc['prov_comarca', 'kgvalue_median_cv'] > sim.loc['regplan_from_prov', 'kgvalue_median_cv']
        assert sim.loc['prov_comarca', 'kgvalue_median_max_min'] > sim.loc['regplan_from_prov', 'kgvalue_median_max_min']
