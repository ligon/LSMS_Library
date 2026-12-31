"""GH #1696 read-only audit: non-ISA EHCVM parcel ``fertilizer_rate``,
``s16a`` parcel rollout readiness, and Guinea-Bissau Portuguese DAP labels.

Standalone diagnostic module.  It is intentionally NOT imported by any
country/wave builder, ``country.py``, ``transformations.py``, or
``_build_registry.py``, so adding or editing it moves zero cache hashes and
changes zero served values.

Ledger: ``.coder/ledger/1696-ehcvm-nonisa-parcel-fertilizer-rates.md``.
"""
from __future__ import annotations

import ast
import functools
import json
import re
import unittest.mock
import warnings
from collections.abc import Mapping, Sequence
from pathlib import Path

import numpy as np
import openpyxl
import pandas as pd

from . import _build_registry, local_tools as tools, transformations as T
from .country import Country
from .data_access import get_data_file
from .ehcvm import served_unit_labels
from .local_tools import get_dataframe
from .paths import countries_root

NONISA_EHCVM_COUNTRIES: tuple[str, ...] = (
    'Senegal',
    'CotedIvoire',
    'Benin',
    'Togo',
    'Guinea-Bissau',
)
PART_A_COUNTRIES: tuple[str, ...] = ('Senegal', 'CotedIvoire')
PART_B_COUNTRIES: tuple[str, ...] = ('Benin', 'Togo', 'Guinea-Bissau')
CILSS_WAVES: tuple[str, ...] = ('1985-86', '1986-87', '1987-88', '1988-89')

S16_SOURCES: dict[tuple[str, str], dict[str, str]] = {
    ('Senegal', '2018-19'): {
        's16a': 'Senegal/2018-19/Data/s16a_me_sen2018.dta',
        's16b': 'Senegal/2018-19/Data/s16b_me_sen2018.dta',
    },
    ('Senegal', '2021-22'): {
        's16a': 'Senegal/2021-22/Data/s16a_me_sen2021.dta',
        's16b': 'Senegal/2021-22/Data/s16b_me_sen2021.dta',
    },
    ('CotedIvoire', '2018-19'): {
        's16a': 'CotedIvoire/2018-19/Data/Menage/s16a_me_CIV2018.dta',
        's16b': 'CotedIvoire/2018-19/Data/Menage/s16b_me_CIV2018.dta',
    },
    ('CotedIvoire', '2021-22'): {
        's16a': 'CotedIvoire/2021-22/Data/s16a_me_civ2021.dta',
        's16b': 'CotedIvoire/2021-22/Data/s16b_me_civ2021.dta',
    },
    ('Benin', '2018-19'): {
        's16a': 'Benin/2018-19/Data/s16a_me_ben2018.dta',
        's16b': 'Benin/2018-19/Data/s16b_me_ben2018.dta',
    },
    ('Benin', '2021-22'): {
        's16a': 'Benin/2021-22/Data/s16a_me_ben2021.dta',
        's16b': 'Benin/2021-22/Data/s16b_me_ben2021.dta',
    },
    ('Togo', '2018'): {
        's16a': 'Togo/2018/Data1/s16a_me_tgo2018.dta',
        's16b': 'Togo/2018/Data1/s16b_me_tgo2018.dta',
    },
    ('Togo', '2021-22'): {
        's16a': 'Togo/2021-22/Data/s16a_me_tgo2021.dta',
        's16b': 'Togo/2021-22/Data/s16b_me_tgo2021.dta',
    },
    ('Guinea-Bissau', '2018-19'): {
        's16a': 'Guinea-Bissau/2018-19/Data/s16a_me_gnb2018.dta',
        's16b': 'Guinea-Bissau/2018-19/Data/s16b_me_gnb2018.dta',
    },
    ('Guinea-Bissau', '2021-22'): {
        's16a': 'Guinea-Bissau/2021-22/Data/s16a_me_gnb2021.dta',
        's16b': 'Guinea-Bissau/2021-22/Data/s16b_me_gnb2021.dta',
    },
}

GNB_EXCEL_SOURCES: tuple[str, str] = (
    'Guinea-Bissau/2018-19/Documentation/gnb_ehcvm1_qnr_household_excel_vague1.xlsx',
    'Guinea-Bissau/2018-19/Documentation/gnb_ehcvm1_qnr_household_excel_vague2.xlsx',
)

GNB_DAP_LABELS: dict[str, str] = {
    '2018-19': 'DAP e outros adubos inorgânicos',
    '2021-22': 'DAP e outros fertilizantes inorgânicos',
}

S16A_USE_SLOTS: tuple[tuple[str, str], ...] = (
    ('s16aq22', 'Manure?'),
    ('s16aq27', 'Inorganic Fertilizer?'),
    ('s16aq30', 'Phytosanitary products?'),
)

S16A_AMOUNT_SLOTS: tuple[tuple[str, str, str], ...] = (
    ('s16aq24a', 's16aq24b', 'Organic manure'),
    ('s16aq29a1', 's16aq29a2', 'Urea'),
    ('s16aq29b1', 's16aq29b2', 'Phosphate'),
    ('s16aq29c1', 's16aq29c2', 'NPK'),
    ('s16aq29d1', 's16aq29d2', 'DAP'),
    ('s16aq31a1', 's16aq31a2', 'Pesticide'),
    ('s16aq31b1', 's16aq31b2', 'Fungicide'),
    ('s16aq31c1', 's16aq31c2', 'Herbicide'),
    ('s16aq31d1', 's16aq31d2', 'Other phytosanitary'),
)

INORGANIC_AMOUNT_COLS: tuple[str, ...] = (
    's16aq29a1',
    's16aq29b1',
    's16aq29c1',
    's16aq29d1',
)

CROP_NA = '(not crop-specific)'
UNIT_NA = 'Unknown'
FARM_LEVEL = 'Farm-level'
_PARCEL_KEY_RE = re.compile(r'^[1-9]\d*_[1-9]\d*$')
_STATED_WEIGHT_SACK_RE = re.compile(
    r'\b(?:sac|saco)\b.*\b\d+(?:[.,]\d+)?\s*k?g\b', re.IGNORECASE
)
_NUMERIC_CODE_STR_RE = re.compile(r'^\d+(?:\.0+)?$')


@functools.lru_cache(maxsize=None)
def load_country_plot_inputs(country: str) -> pd.DataFrame:
    """Load served ``plot_inputs`` once per country via the sanctioned API."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return Country(country).plot_inputs()


@functools.lru_cache(maxsize=None)
def load_country_plot_features(country: str) -> pd.DataFrame:
    """Load served ``plot_features`` once per country via the sanctioned API."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return Country(country).plot_features()


@functools.lru_cache(maxsize=None)
def load_s16a_pair(country: str, wave: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load raw numeric and labelled ``s16a`` frames once per ``(country, wave)``."""
    rel = S16_SOURCES[(country, wave)]['s16a']
    path = str(countries_root() / rel)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        num = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        cat = get_dataframe(path, convert_categoricals=True, missing_codes=False)
    return num, cat


@functools.lru_cache(maxsize=None)
def load_s16b_pair(country: str, wave: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Load raw numeric and labelled ``s16b`` frames once per ``(country, wave)``."""
    rel = S16_SOURCES[(country, wave)]['s16b']
    path = str(countries_root() / rel)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        num = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        cat = get_dataframe(path, convert_categoricals=True, missing_codes=False)
    return num, cat


@functools.lru_cache(maxsize=None)
def load_updated_ids(country: str) -> dict[str, dict[str, str]]:
    """Read a country's committed ``updated_ids.json`` crosswalk if present."""
    path = countries_root() / country / '_' / 'updated_ids.json'
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding='utf-8'))
    return data if isinstance(data, dict) else {}


def format_ehcvm_household_id(
    country: str,
    wave: str,
    df: pd.DataFrame,
    *,
    apply_panel_walk: bool = True,
) -> pd.Series:
    """Construct the wave's exact EHCVM household ID ``i`` from ``(grappe, menage)``.

    Mirrors each country's own ``i()`` formatter and, when ``apply_panel_walk``
    is True, applies ``updated_ids.json`` so the keys match ``Country.plot_features()``.
    """
    g = df['grappe'].map(tools.format_id)
    if country in ('CotedIvoire', 'Benin'):
        m = df['menage'].map(lambda x: tools.format_id(x, zeropadding=3))
        raw = (g + m).astype('string')
        if wave == '2021-22':
            raw = ('E2_' + raw).astype('string')
    else:
        m = df['menage'].map(lambda x: tools.format_id(x, zeropadding=2))
        raw = (g + '0' + m).astype('string')
        if wave == '2021-22' and country in ('Togo', 'Guinea-Bissau'):
            raw = ('E2_' + raw).astype('string')
    if apply_panel_walk:
        upd = load_updated_ids(country)
        wave_map = upd.get(wave, {})
        if isinstance(wave_map, dict) and wave_map:
            raw = raw.map(lambda x: wave_map.get(x, x)).astype('string')
    return raw


def format_parcel_plot_id(df: pd.DataFrame) -> pd.Series:
    """Format the EHCVM parcel key ``{s16aq02}_{s16aq03}`` (field _ parcel)."""
    return (
        df['s16aq02'].map(tools.format_id).astype('string')
        + '_'
        + df['s16aq03'].map(tools.format_id).astype('string')
    )


def _content_mask(s16a_num: pd.DataFrame) -> pd.Series:
    cols = [c for c, _ in S16A_USE_SLOTS if c in s16a_num.columns] + [
        c for c, _, _ in S16A_AMOUNT_SLOTS if c in s16a_num.columns
    ]
    return s16a_num[cols].notna().any(axis=1)


def build_s16a_parcel_plot_inputs(
    country: str,
    waves: Sequence[str],
    *,
    dap_label_by_wave: Mapping[str, str] | None = None,
    mask_98_2021: bool = True,
    skip_benin21_d1: bool = True,
) -> pd.DataFrame:
    """Project raw ``s16a`` parcel inputs onto ``(t, i, plot_id, input, crop, u)``.

    Mirrors the GH #1696 Mali/Niger/Burkina_Faso parcel-input contract for
    read-only counterfactual measurement without mutating any cached table.
    """
    pieces: list[pd.DataFrame] = []
    for wave in waves:
        a_num, a_cat = load_s16a_pair(country, wave)
        mask_c = _content_mask(a_num)
        num = a_num.loc[mask_c].reset_index(drop=True)
        cat = a_cat.loc[mask_c].reset_index(drop=True)
        hh = format_ehcvm_household_id(country, wave, num, apply_panel_walk=True)
        pid = format_parcel_plot_id(num)
        dap_label = (dap_label_by_wave or {}).get(wave, 'DAP')

        for col, label in S16A_USE_SLOTS:
            if col not in num.columns:
                continue
            m = num[col].notna()
            if m.any():
                pieces.append(pd.DataFrame({
                    't': wave,
                    'i': hh[m].to_numpy(),
                    'plot_id': pid[m].to_numpy(),
                    'input': label,
                    'crop': CROP_NA,
                    'u': UNIT_NA,
                    'Quantity': pd.Series(pd.NA, index=range(int(m.sum())), dtype='Float64'),
                    'Applied': num.loc[m, col].map({1: True, 2: False}).astype('boolean').to_numpy(),
                }))

        for qcol, ucol, base_label in S16A_AMOUNT_SLOTS:
            if qcol not in num.columns:
                continue
            if skip_benin21_d1 and country == 'Benin' and wave == '2021-22' and qcol == 's16aq29d1':
                continue
            label = dap_label if qcol == 's16aq29d1' else base_label
            q = pd.to_numeric(num[qcol], errors='coerce').astype('Float64')
            if mask_98_2021 and wave == '2021-22' and qcol == 's16aq24a':
                q = q.mask(q.eq(98))
            m = q.notna()
            if not m.any():
                continue
            raw_u = cat.loc[m, ucol].astype('string').str.strip()
            uniq_u = raw_u.dropna().unique()
            if len(uniq_u):
                served_map = dict(zip(uniq_u, served_unit_labels(country, uniq_u)))
                u_served = raw_u.map(served_map).fillna(UNIT_NA).astype('string')
            else:
                u_served = pd.Series(UNIT_NA, index=raw_u.index, dtype='string')
            pieces.append(pd.DataFrame({
                't': wave,
                'i': hh[m].to_numpy(),
                'plot_id': pid[m].to_numpy(),
                'input': label,
                'crop': CROP_NA,
                'u': u_served.to_numpy(),
                'Quantity': q[m].to_numpy(),
                'Applied': pd.Series(pd.NA, index=range(int(m.sum())), dtype='boolean'),
            }))

    out = pd.concat(pieces, ignore_index=True).set_index(
        ['t', 'i', 'plot_id', 'input', 'crop', 'u']
    )
    if not out.index.is_unique:
        raise ValueError(f'{country} s16a parcel inputs index is not unique')
    out.attrs['country'] = country
    ukg = Country(country)._unit_kg_factors()
    if ukg:
        out.attrs['unit_kg'] = ukg
    return out


def combine_with_farm_level_s16b(
    s16b_df: pd.DataFrame,
    parcel_df: pd.DataFrame,
) -> pd.DataFrame:
    """Place household ``s16b`` rows on ``plot_id='Farm-level'`` beside parcel rows."""
    fl = (
        s16b_df.reset_index()
        .assign(plot_id=FARM_LEVEL)
        .set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])[['Quantity']]
    )
    fl['Applied'] = pd.Series(pd.NA, index=fl.index, dtype='boolean')
    combined = pd.concat([fl, parcel_df[['Quantity', 'Applied']]])
    if not combined.index.is_unique:
        raise ValueError('combined Farm-level and parcel plot_inputs index is not unique')
    combined.attrs = dict(parcel_df.attrs)
    return combined


def inspect_served_grain(country: str) -> dict:
    """Inspect served ``plot_inputs`` / ``plot_features`` grain and current ``fertilizer_rate``."""
    co = Country(country)
    pi = load_country_plot_inputs(country)
    pf = load_country_plot_features(country)
    has_plot_id = 'plot_id' in (pi.index.names or [])
    rate_error = None
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        try:
            T.fertilizer_rate(pi, pf)
        except Exception as exc:  # noqa: BLE001 - intentional diagnostic capture
            rate_error = f'{type(exc).__name__}: {exc}'
        nk = T.nitrogen_kg(pi)
    pp = nk.attrs.get('nitrogen_partial_plots', {})
    return {
        'country': country,
        'waves': list(co.waves),
        'plot_inputs_waves': sorted(str(w) for w in pi.index.get_level_values('t').unique()),
        'plot_features_waves': sorted(str(w) for w in pf.index.get_level_values('t').unique()),
        'plot_inputs_rows': int(len(pi)),
        'plot_features_rows': int(len(pf)),
        'plot_inputs_index': list(pi.index.names),
        'plot_features_index': list(pf.index.names),
        'plot_inputs_has_plot_id': has_plot_id,
        'current_fertilizer_rate_error': rate_error,
        'current_s16b_nitrogen_rows': int(len(nk)),
        'current_s16b_nitrogen_kg_total': float(nk['Nitrogen_kg'].sum()),
        'current_s16b_matched_labels': list(nk.attrs['nitrogen_input_match']['matched_labels']),
        'current_s16b_partial_plots': {
            'served': int(pp.get('plots_served', 0)),
            'partial': int(pp.get('plots_partial', 0)),
            'none': int(pp.get('plots_none', 0)),
            'lines_omitted': dict(pp.get('lines_omitted', {})),
        },
        'current_s16b_assumed_share': dict(nk.attrs.get('nitrogen_assumed_share', {})),
    }


def verify_cotedivoire_cilss_noninteraction() -> dict:
    """Confirm CotedIvoire CILSS 1985-89 waves declare neither plot table."""
    co = Country('CotedIvoire')
    pi = load_country_plot_inputs('CotedIvoire')
    pf = load_country_plot_features('CotedIvoire')
    pi_waves = set(str(w) for w in pi.index.get_level_values('t').unique())
    pf_waves = set(str(w) for w in pf.index.get_level_values('t').unique())
    per_wave = {}
    for w in CILSS_WAVES:
        wdir = countries_root() / 'CotedIvoire' / w / '_'
        declared_scripts = sorted(p.stem for p in wdir.glob('*.py'))
        data_info_text = (wdir / 'data_info.yml').read_text(encoding='utf-8')
        per_wave[w] = {
            'in_country_waves': w in co.waves,
            'has_plot_inputs_script': 'plot_inputs' in declared_scripts,
            'has_plot_features_script': 'plot_features' in declared_scripts,
            'mentions_plot_tables_in_data_info': (
                'plot_inputs' in data_info_text or 'plot_features' in data_info_text
            ),
            'served_plot_inputs_rows': 0 if w not in pi_waves else int(len(pi.xs(w, level='t'))),
            'served_plot_features_rows': 0 if w not in pf_waves else int(len(pf.xs(w, level='t'))),
        }
    return {
        'cilss_waves': list(CILSS_WAVES),
        'per_wave': per_wave,
        'zero_interaction': all(
            not v['has_plot_inputs_script']
            and not v['has_plot_features_script']
            and not v['mentions_plot_tables_in_data_info']
            and v['served_plot_inputs_rows'] == 0
            and v['served_plot_features_rows'] == 0
            for v in per_wave.values()
        ),
    }


def verify_s16a_plot_features_key_identity(country: str, wave: str) -> dict:
    """Verify ``{s16aq02}_{s16aq03}`` whole-key identity against ``plot_features``."""
    a_num, _ = load_s16a_pair(country, wave)
    mask_c = _content_mask(a_num)
    sub = a_num.loc[mask_c]
    key_cols = ['grappe', 'menage', 's16aq02', 's16aq03']
    num_keys = sub[key_cols].apply(pd.to_numeric, errors='coerce')
    bad_keys = int((~(num_keys.gt(0) & num_keys.mod(1).eq(0)).fillna(False).all(axis=1)).sum())
    hh = format_ehcvm_household_id(country, wave, sub, apply_panel_walk=True)
    pid = format_parcel_plot_id(sub)
    valid_format = bool(pid.map(lambda s: bool(_PARCEL_KEY_RE.match(str(s)))).all())
    dup_keys = int(pd.DataFrame({'i': hh, 'plot_id': pid}).duplicated().sum())
    s16a_keys = set(zip(hh.astype(str), pid.astype(str)))

    pf = load_country_plot_features(country)
    pf_waves = set(str(w) for w in pf.index.get_level_values('t').unique())
    if wave not in pf_waves:
        return {
            'country': country,
            'wave': wave,
            's16a_total_rows': int(len(a_num)),
            's16a_content_rows': int(len(sub)),
            'bad_keys': bad_keys,
            'dup_keys': dup_keys,
            'all_keys_field_parcel_format': valid_format,
            'plot_features_wired': False,
            'plot_features_rows': 0,
            'matched_keys': 0,
            'match_pct': 0.0,
            'matched_positive_area': 0,
            'in_s16a_not_pf': int(len(s16a_keys)),
            'in_pf_not_s16a': 0,
        }

    pf_w = pf.xs(wave, level='t')
    pf_keys = set(
        zip(
            pf_w.index.get_level_values('i').astype(str),
            pf_w.index.get_level_values('plot_id').astype(str),
        )
    )
    pf_pos = pf_w[pd.to_numeric(pf_w['Area'], errors='coerce') > 0]
    pf_pos_keys = set(
        zip(
            pf_pos.index.get_level_values('i').astype(str),
            pf_pos.index.get_level_values('plot_id').astype(str),
        )
    )
    matched = len(s16a_keys & pf_keys)
    return {
        'country': country,
        'wave': wave,
        's16a_total_rows': int(len(a_num)),
        's16a_content_rows': int(len(sub)),
        'bad_keys': bad_keys,
        'dup_keys': dup_keys,
        'all_keys_field_parcel_format': valid_format,
        'plot_features_wired': True,
        'plot_features_rows': int(len(pf_keys)),
        'matched_keys': int(matched),
        'match_pct': round(100.0 * matched / len(s16a_keys), 4) if s16a_keys else 0.0,
        'matched_positive_area': int(len(s16a_keys & pf_pos_keys)),
        'in_s16a_not_pf': int(len(s16a_keys - pf_keys)),
        'in_pf_not_s16a': int(len(pf_keys - s16a_keys)),
    }


def _rate_stats(df: pd.DataFrame, col: str) -> dict:
    s = df[col]
    pos = s[s > 0]
    return {
        'rows': int(len(s)),
        'positive_rows': int(len(pos)),
        'median': float(s.median()) if len(s) else None,
        'positive_median': float(pos.median()) if len(pos) else None,
        'p90': float(s.quantile(0.9)) if len(s) else None,
    }


def measure_literal_land_key_fertilizer_rates(
    country: str,
    waves: Sequence[str],
    *,
    dap_label_by_wave: Mapping[str, str] | None = None,
) -> dict:
    """Compare ``fertilizer_rate`` before vs ``on='plot'`` vs literal inclusion.

    Builds counterfactual ``s16a`` parcel rows beside ``Farm-level`` ``s16b`` rows
    in memory, then verifies exact equality (``check_exact=True``) between
    simulated literal ``on='parcel'`` and explicit ``on='plot'`` for both
    ``nutrient='N'`` and ``nutrient='product'``, across both ``Country``
    (``attrs['country']``) and ``Feature`` (``country`` index level) operands.
    """
    pi_s16b = load_country_plot_inputs(country)
    pf = load_country_plot_features(country)
    pi_parcel = build_s16a_parcel_plot_inputs(
        country, waves, dap_label_by_wave=dap_label_by_wave
    )
    pi_both = combine_with_farm_level_s16b(pi_s16b, pi_parcel)

    with warnings.catch_warnings(record=True) as w_cur:
        warnings.simplefilter('always')
        cur_n = T.fertilizer_rate(pi_both, pf, nutrient='N', on='parcel')
        cur_p = T.fertilizer_rate(pi_both, pf, nutrient='product', on='parcel')
    cur_mismatch_warnings = sum(
        1 for w in w_cur if issubclass(w.category, T.PlotGrainMismatchWarning)
    )

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        plot_n = T.fertilizer_rate(pi_both, pf, nutrient='N', on='plot')
        plot_p = T.fertilizer_rate(pi_both, pf, nutrient='product', on='plot')

    sim_set = T._FERTILIZER_LITERAL_LAND_COUNTRIES | frozenset({country})
    with unittest.mock.patch.object(T, '_FERTILIZER_LITERAL_LAND_COUNTRIES', sim_set):
        with warnings.catch_warnings(record=True) as w_sim:
            warnings.simplefilter('always')
            sim_n = T.fertilizer_rate(pi_both, pf, nutrient='N', on='parcel')
            sim_p = T.fertilizer_rate(pi_both, pf, nutrient='product', on='parcel')
    sim_mismatch_warnings = sum(
        1 for w in w_sim if issubclass(w.category, T.PlotGrainMismatchWarning)
    )

    pd.testing.assert_frame_equal(
        sim_n, plot_n.rename_axis(index={'plot_id': 'parcel'}), check_exact=True
    )
    pd.testing.assert_frame_equal(
        sim_p, plot_p.rename_axis(index={'plot_id': 'parcel'}), check_exact=True
    )
    assert FARM_LEVEL not in sim_n.index.get_level_values('parcel')
    assert FARM_LEVEL not in sim_p.index.get_level_values('parcel')

    # Feature-style pooled operand verification (country index level, no scalar attrs)
    pi_feat = pd.concat({country: pi_both}, names=['country'])
    pi_feat.attrs = {}
    pf_feat = pd.concat({country: pf}, names=['country'])
    pf_feat.attrs = {}
    with unittest.mock.patch.object(T, '_FERTILIZER_LITERAL_LAND_COUNTRIES', sim_set):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            feat_sim_n = T.fertilizer_rate(pi_feat, pf_feat, nutrient='N', on='parcel')
            feat_sim_p = T.fertilizer_rate(pi_feat, pf_feat, nutrient='product', on='parcel')
            feat_plot_n = T.fertilizer_rate(pi_feat, pf_feat, nutrient='N', on='plot')
            feat_plot_p = T.fertilizer_rate(pi_feat, pf_feat, nutrient='product', on='plot')
    pd.testing.assert_frame_equal(
        feat_sim_n, feat_plot_n.rename_axis(index={'plot_id': 'parcel'}), check_exact=True
    )
    pd.testing.assert_frame_equal(
        feat_sim_p, feat_plot_p.rename_axis(index={'plot_id': 'parcel'}), check_exact=True
    )

    by_wave = {}
    for w in waves:
        by_wave[w] = {
            'N': _rate_stats(sim_n.xs(w, level='t'), 'Nitrogen_kg_per_ha'),
            'product': _rate_stats(sim_p.xs(w, level='t'), 'Fertilizer_kg_per_ha'),
        }

    return {
        'country': country,
        'currently_in_literal_set': country in T._FERTILIZER_LITERAL_LAND_COUNTRIES,
        'current_on_parcel_n_rows': int(len(cur_n)),
        'current_on_parcel_product_rows': int(len(cur_p)),
        'current_on_parcel_mismatch_warnings': int(cur_mismatch_warnings),
        'simulated_on_parcel_mismatch_warnings': int(sim_mismatch_warnings),
        'check_exact_country_n': True,
        'check_exact_country_product': True,
        'check_exact_feature_n': True,
        'check_exact_feature_product': True,
        'farm_level_excluded': True,
        'pooled': {
            'N': _rate_stats(sim_n, 'Nitrogen_kg_per_ha'),
            'product': _rate_stats(sim_p, 'Fertilizer_kg_per_ha'),
        },
        'by_wave': by_wave,
    }


def measure_partial_mass_parcels(
    country: str,
    waves: Sequence[str],
    *,
    dap_label_by_wave: Mapping[str, str] | None = None,
) -> dict:
    """Measure GH #1696 Item 2 partial-mass numerator disclosure on ``s16a`` parcels."""
    pf = load_country_plot_features(country)
    pi_parcel = build_s16a_parcel_plot_inputs(
        country, waves, dap_label_by_wave=dap_label_by_wave
    )
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        nk = T.nitrogen_kg(pi_parcel)

    inorg_labels = {'Urea', 'Phosphate', 'NPK', 'DAP', 'DAP et autres engrais inorganiques'}
    if dap_label_by_wave:
        inorg_labels |= set(dap_label_by_wave.values())
    inorg_mask = (
        pi_parcel.index.get_level_values('input').isin(inorg_labels)
        & (pi_parcel['Quantity'] > 0)
    )
    pi_inorg = pi_parcel.loc[inorg_mask]
    kg_factors = T._kg_factor_series_with_declared(pi_inorg, volume_as_mass=True)
    flat = pi_inorg.reset_index().assign(has_kg=kg_factors.notna().to_numpy())

    by_wave = {}
    for w in waves:
        sub = flat[flat['t'] == w]
        grp = sub.groupby(['i', 'plot_id'])['has_kg'].agg(['all', 'any', 'count'])
        n_tot = int(len(grp))
        n_full = int(grp['all'].sum())
        n_mixed = int((grp['any'] & ~grp['all']).sum())
        n_none = int((~grp['any']).sum())

        pf_w = pf.xs(w, level='t')
        pf_pos = pf_w[pd.to_numeric(pf_w['Area'], errors='coerce') > 0]
        pf_pos_keys = set(
            zip(
                pf_pos.index.get_level_values('i').astype(str),
                pf_pos.index.get_level_values('plot_id').astype(str),
            )
        )
        grp_pos = grp[[(str(ix[0]), str(ix[1])) in pf_pos_keys for ix in grp.index]]
        n_pt = int(len(grp_pos))
        n_pf = int(grp_pos['all'].sum())
        n_pm = int((grp_pos['any'] & ~grp_pos['all']).sum())
        n_pn = int((~grp_pos['any']).sum())

        sub_n = sub[sub['input'] != 'Phosphate']
        grpn = sub_n.groupby(['i', 'plot_id'])['has_kg'].agg(['all', 'any', 'count'])

        by_wave[w] = {
            'inorganic_positive_parcels': n_tot,
            'full_mass_convertible': n_full,
            'mixed_partial_mass': n_mixed,
            'all_unconvertible': n_none,
            'full_pct': round(100.0 * n_full / n_tot, 2) if n_tot else 0.0,
            'mixed_pct': round(100.0 * n_mixed / n_tot, 2) if n_tot else 0.0,
            'unconvertible_pct': round(100.0 * n_none / n_tot, 2) if n_tot else 0.0,
            'with_positive_area': {
                'total': n_pt,
                'full_mass_convertible': n_pf,
                'mixed_partial_mass': n_pm,
                'all_unconvertible': n_pn,
            },
            'n_bearing_positive_parcels': {
                'total': int(len(grpn)),
                'full_mass_convertible': int(grpn['all'].sum()),
                'mixed_partial_mass': int((grpn['any'] & ~grpn['all']).sum()),
                'all_unconvertible': int((~grpn['any']).sum()),
            },
        }

    pp = nk.attrs['nitrogen_partial_plots']
    return {
        'country': country,
        'nitrogen_partial_plots_summary': {
            'plots_served': int(pp['plots_served']),
            'plots_partial': int(pp['plots_partial']),
            'plots_none': int(pp['plots_none']),
            'lines_omitted': dict(pp['lines_omitted']),
        },
        'nitrogen_assumed_share': dict(nk.attrs.get('nitrogen_assumed_share', {})),
        'by_wave': by_wave,
    }


def audit_s16a_rollout_readiness(country: str, wave: str) -> dict:
    """Audit raw ``s16a`` parcel-input variables, unit cards, sentinels, and anomalies."""
    a_num, a_cat = load_s16a_pair(country, wave)
    key_info = verify_s16a_plot_features_key_identity(country, wave)

    uses = {}
    for col, _ in S16A_USE_SLOTS:
        if col not in a_num.columns:
            uses[col] = None
            continue
        s = pd.to_numeric(a_num[col], errors='coerce')
        uses[col] = {
            'yes_1': int((s == 1).sum()),
            'no_2': int((s == 2).sum()),
            'na': int(s.isna().sum()),
        }

    slots = {}
    unlabelled_unit_codes: dict[str, dict[str, int]] = {}
    stated_weight_sacks: dict[str, dict[str, int]] = {}
    sentinels = {'eq_98': {}, 'eq_9998': {}, 'eq_9999': {}}

    for qcol, ucol, label in S16A_AMOUNT_SLOTS:
        if qcol not in a_num.columns:
            continue
        q = pd.to_numeric(a_num[qcol], errors='coerce')
        m = q.notna()
        n98 = int((q == 98).sum())
        n9998 = int((q == 9998).sum())
        n9999 = int((q == 9999).sum())
        if n98:
            sentinels['eq_98'][qcol] = n98
        if n9998:
            sentinels['eq_9998'][qcol] = n9998
        if n9999:
            sentinels['eq_9999'][qcol] = n9999

        unit_card: dict[str, int] = {}
        if ucol in a_num.columns:
            for un, uc in zip(a_num.loc[m, ucol], a_cat.loc[m, ucol]):
                if pd.isna(un) and pd.isna(uc):
                    k = '<NA>'
                else:
                    code_s = '<NA>' if pd.isna(un) else str(int(un) if float(un).is_integer() else un)
                    lab_s = '<NA>' if pd.isna(uc) else str(uc).strip()
                    k = f'{code_s}:{lab_s}'
                    if _NUMERIC_CODE_STR_RE.match(lab_s):
                        unlabelled_unit_codes.setdefault(ucol, {})[code_s] = (
                            unlabelled_unit_codes.get(ucol, {}).get(code_s, 0) + 1
                        )
                    if _STATED_WEIGHT_SACK_RE.search(lab_s):
                        stated_weight_sacks.setdefault(ucol, {})[lab_s] = (
                            stated_weight_sacks.get(ucol, {}).get(lab_s, 0) + 1
                        )
                unit_card[k] = unit_card.get(k, 0) + 1

        slots[qcol] = {
            'label': label,
            'non_null': int(m.sum()),
            'positive': int((q > 0).sum()),
            'zero': int((q == 0).sum()),
            'eq_98': n98,
            'eq_9999': n9999,
            'unit_card': unit_card,
        }

    # Explicit anomaly diagnostic for Benin 2021-22 s16aq29d1 binary corruption
    q29d1_num = pd.to_numeric(a_num['s16aq29d1'], errors='coerce')
    q27_num = pd.to_numeric(a_num['s16aq27'], errors='coerce')
    q29d2_nn = a_num['s16aq29d2'].notna()
    uniq_d1 = set(q29d1_num.dropna().unique().tolist())
    q29d1_anomaly = {
        'is_binary_01_only': uniq_d1.issubset({0, 1, 0.0, 1.0}) and len(uniq_d1) == 2,
        'positive_when_q27_no': int(((q27_num == 2) & (q29d1_num > 0)).sum()),
        'positive_when_q27_yes': int(((q27_num == 1) & (q29d1_num > 0)).sum()),
        'zero_when_q29d2_populated': int((q29d2_nn & (q29d1_num == 0)).sum()),
        'q29d2_populated_total': int(q29d2_nn.sum()),
    }

    return {
        'country': country,
        'wave': wave,
        'key_identity': key_info,
        'uses': uses,
        'slots': slots,
        'sentinels': sentinels,
        'unlabelled_unit_codes': unlabelled_unit_codes,
        'stated_weight_sacks': stated_weight_sacks,
        's16aq29d1_anomaly': q29d1_anomaly,
    }


def audit_guinea_bissau_portuguese_dap() -> dict:
    """Audit Guinea-Bissau's Portuguese DAP catch-all across ``s16a``, ``s16b``, and Excel forms."""
    s16b_summary = {}
    for wave in ('2018-19', '2021-22'):
        b_num, b_cat = load_s16b_pair('Guinea-Bissau', wave)
        applied = b_num['s16bq02'] == 1
        inorg = {}
        for code in (3, 4, 5, 6):
            m = applied & (b_num['s16bq01'] == code)
            labels = sorted(set(b_cat.loc[m, 's16bq01'].dropna().astype(str).str.strip()))
            q = pd.to_numeric(b_num.loc[m, 's16bq03a'], errors='coerce')
            u = b_cat.loc[m, 's16bq03b'].astype('string').str.strip()
            units = u.value_counts(dropna=False).to_dict()
            is_kg = u.eq('Quilograma').fillna(False).to_numpy(dtype=bool)
            is_g = u.eq('Grama').fillna(False).to_numpy(dtype=bool)
            q_arr = q.to_numpy(dtype=float, na_value=np.nan)
            kg = np.where(is_kg, q_arr, np.where(is_g, q_arr * 0.001, np.nan))
            inorg[code] = {
                'labels': labels,
                'applied_rows': int(m.sum()),
                'positive_rows': int((q > 0).sum()),
                'units': {str(k): int(v) for k, v in units.items()},
                'kg_convertible_rows': int(np.isfinite(kg).sum()),
                'product_kg': float(np.nansum(kg)),
                'n_kg_at_018': float(np.nansum(kg) * 0.18) if code == 6 else None,
            }
        s16b_summary[wave] = {
            'total_rows': int(len(b_num)),
            'applied_rows': int(applied.sum()),
            'inorganic_codes': inorg,
        }

    # Counterfactual nitrogen_kg delta on served 2018-19 s16b plot_inputs
    pi18 = load_country_plot_inputs('Guinea-Bissau')
    ext_content = dict(T._NITROGEN_CONTENT)
    for lbl in GNB_DAP_LABELS.values():
        ext_content[lbl.lower()] = 0.18
    ext_ukg = dict(Country('Guinea-Bissau')._unit_kg_factors())
    ext_ukg.update({'tonelada': 1000.0, 'litro': 1.0, 'litros': 1.0})

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        nk_base = T.nitrogen_kg(pi18)
        nk_dap = T.nitrogen_kg(pi18, nitrogen_content=ext_content)
        nk_dap_ukg = T.nitrogen_kg(pi18, nitrogen_content=ext_content, unit_kg=ext_ukg)

    # Counterfactual s16a parcel fertilizer_rate on 2018-19 (where plot_features is wired)
    pf18 = load_country_plot_features('Guinea-Bissau')
    pi_a18 = build_s16a_parcel_plot_inputs(
        'Guinea-Bissau',
        ['2018-19'],
        dap_label_by_wave={'2018-19': GNB_DAP_LABELS['2018-19']},
    )
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        fr_a18_base = T.fertilizer_rate(pi_a18, pf18, nutrient='N', on='plot')
        with unittest.mock.patch.object(T, '_NITROGEN_CONTENT', ext_content):
            fr_a18_dap_n = T.fertilizer_rate(pi_a18, pf18, nutrient='N', on='plot')
            fr_a18_dap_p = T.fertilizer_rate(pi_a18, pf18, nutrient='product', on='plot')

    # Verbatim questionnaire check on held 2018-19 Excel workbooks (vague1 & vague2)
    excel_audit = {}
    for rel in GNB_EXCEL_SOURCES:
        resolved = get_data_file(str(countries_root() / rel))
        wb = openpyxl.load_workbook(resolved, data_only=True, read_only=True)
        ws_a = wb['S16a_Agri']
        rows_a = list(ws_a.iter_rows(min_row=1, max_row=12, values_only=True))
        q29d_text = None
        for row in rows_a:
            for cell in row:
                if cell is not None and 'dap' in str(cell).lower():
                    q29d_text = ' '.join(str(cell).split())
                    break
            if q29d_text:
                break
        ws_b = wb['S16b_Agri']
        code6_text = None
        for row in ws_b.iter_rows(min_row=1, max_row=35, values_only=True):
            vals = [str(c).strip() for c in row if c is not None and str(c).strip()]
            if any('dap' in v.lower() for v in vals):
                code6_text = ' | '.join(vals)
                break
        wb.close()
        excel_audit[Path(rel).name] = {
            's16a_q29d_prompt': q29d_text,
            's16b_code6_row': code6_text,
        }

    # s16a parcel DAP summary for both waves
    s16a_dap = {}
    for wave in ('2018-19', '2021-22'):
        a_num, a_cat = load_s16a_pair('Guinea-Bissau', wave)
        q = pd.to_numeric(a_num['s16aq29d1'], errors='coerce')
        m = q > 0
        u = a_cat.loc[m, 's16aq29d2'].astype('string').str.strip()
        q47 = pd.to_numeric(a_num['s16aq47'], errors='coerce')
        is_kg = u.eq('Quilograma').fillna(False).to_numpy(dtype=bool)
        q_arr = q[m].to_numpy(dtype=float, na_value=np.nan)
        kg = np.where(is_kg, q_arr, np.nan)
        s16a_dap[wave] = {
            'positive_parcels': int(m.sum()),
            'units': {str(k): int(v) for k, v in u.value_counts(dropna=False).items()},
            'kg_convertible_parcels': int(np.isfinite(kg).sum()),
            'product_kg_quilograma_only': float(np.nansum(kg)),
            'n_kg_at_018_quilograma_only': float(np.nansum(kg) * 0.18),
            's16aq47_non_null': int(q47.notna().sum()),
            's16aq47_gt_100': int((q47 > 100).sum()),
            's16aq47_gt_1000': int((q47 > 1000).sum()),
        }

    return {
        'dap_labels': dict(GNB_DAP_LABELS),
        'in_current_nitrogen_content': {
            w: (lbl.lower() in T._NITROGEN_CONTENT) for w, lbl in GNB_DAP_LABELS.items()
        },
        's16b': s16b_summary,
        's16a_dap': s16a_dap,
        'served_2018_19_s16b_counterfactual': {
            'base_rows': int(len(nk_base)),
            'base_nitrogen_kg': float(nk_base['Nitrogen_kg'].sum()),
            'with_portuguese_dap_rows': int(len(nk_dap)),
            'with_portuguese_dap_nitrogen_kg': float(nk_dap['Nitrogen_kg'].sum()),
            'delta_rows': int(len(nk_dap) - len(nk_base)),
            'delta_nitrogen_kg': float(nk_dap['Nitrogen_kg'].sum() - nk_base['Nitrogen_kg'].sum()),
            'with_dap_and_tonelada_litro_rows': int(len(nk_dap_ukg)),
            'with_dap_and_tonelada_litro_nitrogen_kg': float(nk_dap_ukg['Nitrogen_kg'].sum()),
        },
        'served_2018_19_s16a_counterfactual': {
            'base_n': _rate_stats(fr_a18_base, 'Nitrogen_kg_per_ha'),
            'with_portuguese_dap_n': _rate_stats(fr_a18_dap_n, 'Nitrogen_kg_per_ha'),
            'with_portuguese_dap_product': _rate_stats(fr_a18_dap_p, 'Fertilizer_kg_per_ha'),
        },
        'excel_questionnaires_2018_19': excel_audit,
        'unit_kg_factors': dict(Country('Guinea-Bissau')._unit_kg_factors()),
    }


def verify_zero_cache_closure_coupling() -> dict:
    """Prove zero ``_BUILD_TRANSFORMS`` and ``framework_imports_fingerprint`` coupling.

    Adding ``'Senegal'`` and ``'CotedIvoire'`` to ``_FERTILIZER_LITERAL_LAND_COUNTRIES``
    (and keeping this audit module unimported) moves zero build-time hashes.
    """
    watched = (
        '_FERTILIZER_LITERAL_LAND_COUNTRIES',
        'fertilizer_rate',
        '_ehcvm_nonisa_parcel_fertilizer_audit',
    )
    bt_hits: list[str] = []
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f'empty closure parts for {name}'
        joined = '\n'.join(str(p) for p in parts)
        if any(tok in joined for tok in watched):
            bt_hits.append(name)

    root = countries_root()
    country_dirs = sorted(p for p in root.iterdir() if p.is_dir() and (p / '_').is_dir())
    ast_import_hits: list[str] = []
    text_hits: list[str] = []
    fp_before: dict[str, str] = {}
    for cdir in country_dirs:
        pys = tuple(sorted(cdir.rglob('*.py')))
        if not pys:
            continue
        fp_before[cdir.name] = _build_registry.framework_imports_fingerprint(pys)
        for p in pys:
            src = p.read_text(encoding='utf-8', errors='replace')
            if any(tok in src for tok in watched):
                text_hits.append(str(p.relative_to(root)))
            try:
                tree = ast.parse(src, filename=str(p))
            except SyntaxError:
                continue
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom):
                    mod = node.module or ''
                    names = [a.name for a in node.names]
                    if '_ehcvm_nonisa_parcel_fertilizer_audit' in mod or any(
                        n in watched for n in names
                    ):
                        ast_import_hits.append(str(p.relative_to(root)))
                elif isinstance(node, ast.Import):
                    if any('_ehcvm_nonisa_parcel_fertilizer_audit' in a.name for a in node.names):
                        ast_import_hits.append(str(p.relative_to(root)))

    # Verify framework_imports_fingerprint is strictly invariant when
    # _FERTILIZER_LITERAL_LAND_COUNTRIES is patched in memory.
    sim_set = T._FERTILIZER_LITERAL_LAND_COUNTRIES | frozenset(PART_A_COUNTRIES)
    fp_moved: list[str] = []
    with unittest.mock.patch.object(T, '_FERTILIZER_LITERAL_LAND_COUNTRIES', sim_set):
        _build_registry.framework_imports_fingerprint.cache_clear()
        for cdir in country_dirs:
            pys = tuple(sorted(cdir.rglob('*.py')))
            if not pys:
                continue
            fp_after = _build_registry.framework_imports_fingerprint(pys)
            if fp_after != fp_before[cdir.name]:
                fp_moved.append(cdir.name)
    _build_registry.framework_imports_fingerprint.cache_clear()

    # Also verify no framework module under lsms_library/ imports this audit module.
    pkg_dir = Path(__file__).resolve().parent
    framework_importers: list[str] = []
    for p in sorted(pkg_dir.glob('*.py')):
        if p.name == Path(__file__).name:
            continue
        src = p.read_text(encoding='utf-8')
        if '_ehcvm_nonisa_parcel_fertilizer_audit' in src:
            framework_importers.append(p.name)

    return {
        'build_transforms_checked': len(_build_registry._BUILD_TRANSFORMS),
        'build_transforms_hits': bt_hits,
        'countries_checked': len(fp_before),
        'country_script_ast_hits': ast_import_hits,
        'country_script_text_hits': text_hits,
        'framework_imports_fingerprint_moved': fp_moved,
        'framework_importers_of_audit_module': framework_importers,
        'zero_cache_movement': (
            not bt_hits
            and not ast_import_hits
            and not text_hits
            and not fp_moved
            and not framework_importers
        ),
    }


def run_full_audit() -> dict:
    """Run the complete read-only GH #1696 non-ISA audit and return a JSON-safe report dict."""
    part_a_dap = {
        'Senegal': {'2018-19': 'DAP', '2021-22': 'DAP et autres engrais inorganiques'},
        'CotedIvoire': {'2018-19': 'DAP', '2021-22': 'DAP'},
    }
    served = {c: inspect_served_grain(c) for c in NONISA_EHCVM_COUNTRIES}
    key_identity = {
        f'{c}/{w}': verify_s16a_plot_features_key_identity(c, w)
        for (c, w) in S16_SOURCES
    }
    part_a_rates = {
        c: measure_literal_land_key_fertilizer_rates(
            c, ['2018-19', '2021-22'], dap_label_by_wave=part_a_dap[c]
        )
        for c in PART_A_COUNTRIES
    }
    part_a_partial = {
        c: measure_partial_mass_parcels(
            c, ['2018-19', '2021-22'], dap_label_by_wave=part_a_dap[c]
        )
        for c in PART_A_COUNTRIES
    }
    part_b_s16a = {
        f'{c}/{w}': audit_s16a_rollout_readiness(c, w)
        for (c, w) in S16_SOURCES
        if c in PART_B_COUNTRIES
    }
    return {
        'served_grain': served,
        'cotedivoire_cilss': verify_cotedivoire_cilss_noninteraction(),
        'key_identity': key_identity,
        'part_a_fertilizer_rates': part_a_rates,
        'part_a_partial_mass': part_a_partial,
        'part_b_s16a_readiness': part_b_s16a,
        'guinea_bissau_portuguese_dap': audit_guinea_bissau_portuguese_dap(),
        'cache_closure': verify_zero_cache_closure_coupling(),
    }
