"""Panama's geography columns and candidate ``Region`` labels (GH #1009, before a ruling).

Reads the held household files of 1997, 2003 and 2008 and reports which geography columns
are constant within which cluster keys, and what ``market='Region'`` would return under
four candidate labels.  A column that is constant within ``(region, area, upm)`` shows
that the key does not contradict it.  It does not show that the key identifies a primary
sampling unit: two units in one place would look the same.

No builder imports this module.  Ledger: ``.coder/ledger/1009-panama-region-lookup.md``.
"""
from __future__ import annotations

import warnings
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd

from .country import Country, MarketFallbackWarning
from .feature import Feature
from .local_tools import format_id, get_dataframe
from .paths import countries_root


@dataclass(frozen=True)
class GeoSourceSpec:
    """Metadata for one held Panama household/cover source table."""

    key: str
    wave: str
    rel_path: str
    hh_col: str
    upm_col: str
    geo_columns: tuple[str, ...]


PANAMA_GEO_SOURCES: tuple[GeoSourceSpec, ...] = (
    GeoSourceSpec(
        key='1997_INFORM',
        wave='1997',
        rel_path='Panama/1997/Data/INFORM.DTA',
        hh_col='form',
        upm_col='upm',
        geo_columns=('dominio', 'region', 'provinci', 'distrito', 'corregim', 'area', 'narea', 'upm'),
    ),
    GeoSourceSpec(
        key='1997_E97BASE2',
        wave='1997',
        rel_path='Panama/1997/Data/E97BASE2.DTA',
        hh_col='form',
        upm_col='upm',
        geo_columns=('dominio', 'region', 'provinci', 'distrito', 'corregim', 'area', 'area2', 'upm'),
    ),
    GeoSourceSpec(
        key='2003_E03BASE',
        wave='2003',
        rel_path='Panama/2003/Data/E03BASE.DTA',
        hh_col='form',
        upm_col='upm',
        geo_columns=(
            'prov', 'dist', 'corr', 'area', 'area1', 'estrato', 'dom2003',
            'doprov20', 'rprov', 'region', 'regplan', 'reg1997', 'dom1997', 'upm',
        ),
    ),
    GeoSourceSpec(
        key='2008_02hogar',
        wave='2008',
        rel_path='Panama/2008/Data/02hogar.dta',
        hh_col='hogar',
        upm_col='upm',
        geo_columns=('prov', 'distrito', 'correg', 'area', 'indice', 'upm'),
    ),
)

#: Canonical Spanish names for Panama's 1st-level administrative units
#: (9 provinces in 1997/2003/2008 + 3 indigenous Comarcas separated in 2003/2008).
PROVINCE_CANONICAL_NAMES: Mapping[int, str] = {
    1: 'Bocas del Toro',
    2: 'Coclé',
    3: 'Colón',
    4: 'Chiriquí',
    5: 'Darién',
    6: 'Herrera',
    7: 'Los Santos',
    8: 'Panamá',
    9: 'Veraguas',
    10: 'Comarca Kuna Yala',
    11: 'Comarca Emberá',
    12: 'Comarca Ngöbe-Buglé',
}

#: 10-unit variant collapsing codes 10-12 into ``Comarcas Indígenas``
#: (exact match to ``E03BASE.DTA`` ``rprov``).
PROVINCE_COMARCAS_POOLED_NAMES: Mapping[int, str] = {
    **{code: name for code, name in PROVINCE_CANONICAL_NAMES.items() if code <= 9},
    10: 'Comarcas Indígenas',
    11: 'Comarcas Indígenas',
    12: 'Comarcas Indígenas',
}

#: Province codes each wave's file uses; the 1997 file has no Comarca codes.
PROVINCE_CODES_BY_WAVE: Mapping[str, frozenset[int]] = {
    '1997': frozenset(range(1, 10)),
    '2003': frozenset(range(1, 13)),
    '2008': frozenset(range(1, 13)),
}

#: ``area`` codes per wave.  3 is the indigenous area in all three; 4 is difficult access.
AREA_CODES_BY_WAVE: Mapping[str, frozenset[int]] = {
    '1997': frozenset({1, 2, 3, 4}),
    '2003': frozenset({1, 2, 3}),
    '2008': frozenset({1, 2, 3}),
}

#: Planning region of each province code, as in the 2003 file (``prov -> regplan``).
#: Applying it to 1997 and 2008, whose files have no such column, is an assumption.
PLANNING_REGION_FROM_PROVINCE: Mapping[int, str] = {
    1: 'Región Occidental',
    2: 'Región Central',
    3: 'Región Metropolitana',
    4: 'Región Occidental',
    5: 'Región Oriental',
    6: 'Región Central',
    7: 'Región Central',
    8: 'Región Metropolitana',
    9: 'Región Central',
    10: 'Región Oriental',
    11: 'Región Oriental',
    12: 'Región Occidental',
}

CANDIDATE_REGION_SCHEMES: tuple[str, ...] = (
    'prov_comarca',
    'prov_comarcas_pooled',
    'regplan_from_prov',
    'doprov_indig',
)


def _format_value_summary(
    raw_series: pd.Series,
    cat_series: pd.Series,
    *,
    max_distinct: int = 30,
) -> str:
    """Return a deterministic ``raw -> label (n)`` summary for low-cardinality columns."""
    n_unique = int(cat_series.nunique(dropna=True))
    if n_unique > max_distinct:
        return f'<{n_unique} distinct values>'
    pairs = (
        pd.DataFrame({'raw': raw_series, 'cat': cat_series})
        .value_counts(dropna=False)
        .reset_index(name='n')
    )
    pairs['_raw_sort'] = pairs['raw'].map(lambda v: (pd.isna(v), str(v) if not isinstance(v, (int, float, np.number)) else f'{float(v):020.6f}'))
    pairs = pairs.sort_values(['_raw_sort', 'n'], ascending=[True, False])
    parts = []
    for _, row in pairs.iterrows():
        rv = row['raw']
        cv = row['cat']
        if isinstance(rv, (float, np.floating)) and not pd.isna(rv) and float(rv).is_integer():
            rv_str = str(int(rv))
        else:
            rv_str = str(rv)
        cv_str = str(cv)
        parts.append(f'{rv_str}:{cv_str}({int(row["n"])})')
    return '; '.join(parts)


def check_cluster_homogeneity(
    df: pd.DataFrame,
    cluster_cols: Sequence[str],
    target_cols: Sequence[str],
) -> pd.DataFrame:
    """Test whether each *target_cols* column is constant within *cluster_cols*.

    A functional dependency, key -> column.  It says nothing of the reverse, nor that the
    key is a sampling unit.

    Does not mutate *df*.  Returns one row per column in *target_cols* with:
    ``column``, ``cluster_key``, ``n_rows``, ``n_clusters``, ``n_unique_target``,
    ``multi_cluster_count``, ``rows_in_multi_clusters``, ``max_values_per_cluster``,
    and ``is_single_valued``.
    """
    cluster_list = list(cluster_cols)
    key_label = '+'.join(cluster_list)
    n_rows = len(df)
    if n_rows == 0:
        return pd.DataFrame(columns=[
            'column', 'cluster_key', 'n_rows', 'n_clusters', 'n_unique_target',
            'multi_cluster_count', 'rows_in_multi_clusters',
            'max_values_per_cluster', 'is_single_valued',
        ])

    cluster_sizes = df.groupby(cluster_list, observed=True, dropna=False).size()
    n_clusters = int(len(cluster_sizes))

    rows = []
    for col in target_cols:
        if col not in df.columns:
            raise KeyError(f'Column {col!r} not found in DataFrame')
        per_cluster = df.groupby(cluster_list, observed=True, dropna=False)[col].nunique(dropna=False)
        multi_mask = per_cluster > 1
        multi_count = int(multi_mask.sum())
        rows_in_multi = int(cluster_sizes.loc[multi_mask].sum()) if multi_count else 0
        max_vals = int(per_cluster.max()) if len(per_cluster) else 0
        rows.append({
            'column': col,
            'cluster_key': key_label,
            'n_rows': n_rows,
            'n_clusters': n_clusters,
            'n_unique_target': int(df[col].nunique(dropna=True)),
            'multi_cluster_count': multi_count,
            'rows_in_multi_clusters': rows_in_multi,
            'max_values_per_cluster': max_vals,
            'is_single_valued': multi_count == 0,
        })
    return pd.DataFrame(rows)


def inventory_geography_columns(
    df_cat: pd.DataFrame,
    df_raw: pd.DataFrame,
    columns: Sequence[str],
    *,
    source_key: str = '',
    wave: str = '',
    upm_col: str = 'upm',
) -> pd.DataFrame:
    """One row per declared column; a declared column the file lacks raises ``KeyError``."""
    target_cols = list(columns)
    homog = check_cluster_homogeneity(df_cat, [upm_col], target_cols).set_index('column')
    records = []
    for col in target_cols:
        s_cat = df_cat[col]
        s_raw = df_raw[col]
        h = homog.loc[col]
        records.append({
            'source': source_key,
            'wave': wave,
            'column': col,
            'dtype_cat': str(s_cat.dtype),
            'dtype_raw': str(s_raw.dtype),
            'n_rows': len(df_cat),
            'n_missing': int(s_cat.isna().sum()),
            'n_unique': int(s_cat.nunique(dropna=True)),
            'total_upms': int(h['n_clusters']),
            'multi_upms': int(h['multi_cluster_count']),
            'rows_in_multi_upms': int(h['rows_in_multi_clusters']),
            'max_vals_per_upm': int(h['max_values_per_cluster']),
            'upm_single_valued': bool(h['is_single_valued']),
            'values_summary': _format_value_summary(s_raw, s_cat),
        })
    return pd.DataFrame(records)


def check_province_domain_orthogonality(
    df: pd.DataFrame,
    *,
    province_col: str,
    domain_col: str | None = None,
    region_col: str | None = None,
    area_col: str | None = None,
) -> dict:
    """Measure cross-cutting relationships among province, domain, region, and area.

    Returns a dictionary of scalar flags/counts plus cross-tabulation frames.
    Never mutates *df*.
    """
    out: dict = {
        'n_rows': len(df),
        'n_provinces': int(df[province_col].nunique(dropna=True)),
    }

    if domain_col is not None and domain_col in df.columns:
        prov_to_dom = df.groupby(province_col, observed=True)[domain_col].nunique(dropna=True)
        dom_to_prov = df.groupby(domain_col, observed=True)[province_col].nunique(dropna=True)
        out['n_domains'] = int(df[domain_col].nunique(dropna=True))
        out['provinces_split_across_domains'] = sorted(prov_to_dom[prov_to_dom > 1].index.astype(str).tolist())
        out['domains_spanning_multiple_provinces'] = sorted(dom_to_prov[dom_to_prov > 1].index.astype(str).tolist())
        out['is_domain_function_of_province'] = bool((prov_to_dom <= 1).all())
        out['is_province_function_of_domain'] = bool((dom_to_prov <= 1).all())
        out['crosstab_province_domain'] = pd.crosstab(df[province_col], df[domain_col])

    if region_col is not None and region_col in df.columns:
        prov_to_reg = df.groupby(province_col, observed=True)[region_col].nunique(dropna=True)
        reg_to_prov = df.groupby(region_col, observed=True)[province_col].nunique(dropna=True)
        out['n_regions'] = int(df[region_col].nunique(dropna=True))
        out['provinces_split_across_regions'] = sorted(prov_to_reg[prov_to_reg > 1].index.astype(str).tolist())
        out['regions_spanning_multiple_provinces'] = sorted(reg_to_prov[reg_to_prov > 1].index.astype(str).tolist())
        out['is_region_function_of_province'] = bool((prov_to_reg <= 1).all())
        out['crosstab_province_region'] = pd.crosstab(df[province_col], df[region_col])

    if area_col is not None and area_col in df.columns:
        out['crosstab_province_area'] = pd.crosstab(df[province_col], df[area_col])
        if domain_col is not None and domain_col in df.columns:
            out['crosstab_domain_area'] = pd.crosstab(df[domain_col], df[area_col])

    return out


def assign_candidate_regions(hh_geo: pd.DataFrame) -> pd.DataFrame:
    """Assign candidate harmonized ``Region`` labels from ``(t, i, prov_code, area_code)``.

    Parameters
    ----------
    hh_geo : pd.DataFrame
        Must contain columns ``t``, ``i``, ``prov_code`` (int codes ``1..12``),
        and ``area_code`` (int code where ``3`` is indigenous in all three ENV waves).

    Returns
    -------
    pd.DataFrame
        Copy of *hh_geo* with four candidate columns appended:
        - ``prov_comarca``: 1st-level ``Provincia / Comarca`` (9 in 1997; 12 in 2003/2008).
        - ``prov_comarcas_pooled``: 9 provinces + ``Comarcas Indígenas`` (9 in 1997; 10 in 2003/2008).
        - ``regplan_from_prov``: 4 Panamanian Planning Regions per ``E03BASE.regplan``.
        - ``doprov_indig``: 9 non-indigenous provinces + ``Área Indígena`` (10 in all 3 waves).

    A wave, province or area code that the wave's file does not use, or a missing one,
    raises: none of the candidates has a label for it.
    """
    required = {'t', 'i', 'prov_code', 'area_code'}
    missing = required - set(hh_geo.columns)
    if missing:
        raise KeyError(f'hh_geo missing required columns: {sorted(missing)}')

    out = hh_geo.copy()
    codes = pd.to_numeric(out['prov_code'], errors='coerce').astype('Int64')
    areas = pd.to_numeric(out['area_code'], errors='coerce').astype('Int64')
    waves = out['t'].astype(str)
    for what, values, allowed in (
        ('province/comarca', codes, PROVINCE_CODES_BY_WAVE),
        ('area', areas, AREA_CODES_BY_WAVE),
    ):
        pairs = pd.DataFrame({'t': waves, 'code': values}).drop_duplicates()
        bad = [(t, c) for t, c in pairs.itertuples(index=False) if pd.isna(c) or c not in allowed.get(t, ())]
        if bad:
            raise ValueError(f'Unexpected Panama {what} codes: {bad}')

    out['prov_comarca'] = codes.map(PROVINCE_CANONICAL_NAMES).astype('string')
    out['prov_comarcas_pooled'] = codes.map(PROVINCE_COMARCAS_POOLED_NAMES).astype('string')
    out['regplan_from_prov'] = codes.map(PLANNING_REGION_FROM_PROVINCE).astype('string')
    out['doprov_indig'] = pd.Series(
        np.where(areas.eq(3).fillna(False), 'Área Indígena', out['prov_comarca']),
        index=out.index,
        dtype='string',
    )
    return out


def attach_region_via_sample(
    df: pd.DataFrame,
    sample_with_region: pd.DataFrame,
    *,
    column: str = 'Region',
    country_name: str = 'Panama',
) -> pd.DataFrame:
    """Apply ``Country._add_market_index`` using a caller-supplied ``sample`` frame.

    Runs ``Country._add_market_index``'s household lookup on ``(i, t)`` with no cluster
    fallback.  ``attrs['n_unlabelled']`` is the number of rows it left with ``m`` NA.
    """
    class _SimulatedCountry:
        name = country_name
        data_scheme = {'sample': {}}
        waves = sorted(pd.Series(sample_with_region.index.get_level_values('t')).astype(str).unique().tolist())

        def sample(self):
            return sample_with_region

        def _market_lookup(self, col='Region'):
            return None

        n_unlabelled = 0

        def _report_unlabelled_markets(self, flat, unlabelled, *, column, table, asked=None, cluster_grain=False):
            self.n_unlabelled += int(unlabelled.sum())

    sim = _SimulatedCountry()
    result = Country._add_market_index(sim, df, column=column, table='simulated')
    result.attrs['n_unlabelled'] = sim.n_unlabelled
    return result


def compute_regional_price_dispersion(
    price_df: pd.DataFrame,
    *,
    price_col: str = 'Price',
    market_level: str = 'm',
    group_levels: Sequence[str] = ('t', 'j'),
    min_obs_per_market: int = 5,
    min_markets: int = 2,
) -> dict:
    """Describe the spread of market median prices (CV and max/min ratio) over cells.

    Only cells with ``min_markets`` markets of ``min_obs_per_market`` prices enter, so two
    ways of drawing markets are measured on different cells.  Neither figure is a share of
    price variation kept.

    Does not mutate *price_df*.
    """
    flat = price_df.reset_index()
    valid = flat[flat[price_col].notna() & (flat[price_col] > 0) & flat[market_level].notna()]
    cell_keys = list(group_levels)
    med = (
        valid.groupby(cell_keys + [market_level], observed=True)[price_col]
        .agg(median='median', count='count')
        .reset_index()
    )
    qualified = med[med['count'] >= min_obs_per_market]
    if qualified.empty:
        return {
            'n_cells': 0,
            'n_market_cells': int(len(med)),
            'median_cv': float('nan'),
            'q25_cv': float('nan'),
            'q75_cv': float('nan'),
            'median_max_min_ratio': float('nan'),
            'q25_max_min_ratio': float('nan'),
            'q75_max_min_ratio': float('nan'),
        }

    stats = (
        qualified.groupby(cell_keys, observed=True)['median']
        .agg(n_markets='count', mean='mean', std='std', min='min', max='max')
        .reset_index()
    )
    stats = stats[(stats['n_markets'] >= min_markets) & (stats['mean'] > 0) & (stats['min'] > 0)]
    if stats.empty:
        return {
            'n_cells': 0,
            'n_market_cells': int(len(med)),
            'median_cv': float('nan'),
            'q25_cv': float('nan'),
            'q75_cv': float('nan'),
            'median_max_min_ratio': float('nan'),
            'q25_max_min_ratio': float('nan'),
            'q75_max_min_ratio': float('nan'),
        }

    stats['cv'] = stats['std'] / stats['mean']
    stats['max_min_ratio'] = stats['max'] / stats['min']
    return {
        'n_cells': int(len(stats)),
        'n_market_cells': int(len(med)),
        'median_cv': float(stats['cv'].median()),
        'q25_cv': float(stats['cv'].quantile(0.25)),
        'q75_cv': float(stats['cv'].quantile(0.75)),
        'median_max_min_ratio': float(stats['max_min_ratio'].median()),
        'q25_max_min_ratio': float(stats['max_min_ratio'].quantile(0.25)),
        'q75_max_min_ratio': float(stats['max_min_ratio'].quantile(0.75)),
    }


def detect_dom1997_label_swap(e03_cat: pd.DataFrame, e03_raw: pd.DataFrame) -> dict:
    """Whether ``E03BASE.DTA`` ``dom1997`` codes 4 and 5 carry each other's labels.

    True when code 4 is labelled indigenous and has rows, none in an indigenous area, and
    code 5 is labelled difficult access and has rows, all of them in one.
    """
    tbl = pd.crosstab(e03_cat['dom1997'], e03_cat['area'])
    dom4_mask = e03_raw['dom1997'] == 4
    dom5_mask = e03_raw['dom1997'] == 5
    dom4_provs = sorted(e03_cat.loc[dom4_mask, 'prov'].dropna().astype(str).unique().tolist())
    dom4_indig = int((e03_raw.loc[dom4_mask, 'area'] == 3).sum())
    dom5_indig = int((e03_raw.loc[dom5_mask, 'area'] == 3).sum())
    dom4_label = str(e03_cat.loc[dom4_mask, 'dom1997'].iloc[0]) if dom4_mask.any() else ''
    dom5_label = str(e03_cat.loc[dom5_mask, 'dom1997'].iloc[0]) if dom5_mask.any() else ''
    return {
        'code4_label': dom4_label,
        'code4_rows': int(dom4_mask.sum()),
        'code4_provinces': dom4_provs,
        'code4_indigenous_area_rows': dom4_indig,
        'code5_label': dom5_label,
        'code5_rows': int(dom5_mask.sum()),
        'code5_indigenous_area_rows': dom5_indig,
        'has_label_swap': (
            'indíg' in dom4_label.lower()
            and 'difícil' in dom5_label.lower()
            and dom4_mask.any()
            and dom4_indig == 0
            and dom5_indig == int(dom5_mask.sum())
            and dom5_indig > 0
        ),
        'crosstab': tbl,
    }


def load_panama_geo_sources() -> dict[str, tuple[pd.DataFrame, pd.DataFrame]]:
    """Read all four held Panama household/cover files via sanctioned ``get_dataframe``."""
    root = countries_root()
    loaded: dict[str, tuple[pd.DataFrame, pd.DataFrame]] = {}
    for spec in PANAMA_GEO_SOURCES:
        path = root / spec.rel_path
        df_cat = get_dataframe(path, convert_categoricals=True)
        df_raw = get_dataframe(path, convert_categoricals=False)
        loaded[spec.key] = (df_cat, df_raw)
    return loaded


def build_panama_hh_geography(
    loaded: Mapping[str, tuple[pd.DataFrame, pd.DataFrame]] | None = None,
) -> pd.DataFrame:
    """Assemble the 18,353-household geography spine across 1997, 2003, and 2008.

    Uses ``INFORM.DTA`` for 1997 (all 4,945 covers), ``E03BASE.DTA`` for 2003
    (6,363), and ``02hogar.dta`` for 2008 (7,045).
    """
    if loaded is None:
        loaded = load_panama_geo_sources()
    _, inf_r = loaded['1997_INFORM']
    _, e03_r = loaded['2003_E03BASE']
    _, h08_r = loaded['2008_02hogar']

    spine = pd.concat([
        pd.DataFrame({
            't': '1997',
            'i': inf_r['form'].map(format_id).astype(str),
            'v_current': inf_r['upm'].map(format_id).astype(str),
            'prov_code': inf_r['provinci'].astype(int),
            'area_code': inf_r['area'].astype(int),
        }),
        pd.DataFrame({
            't': '2003',
            'i': e03_r['form'].map(format_id).astype(str),
            'v_current': e03_r['upm'].map(format_id).astype(str),
            'prov_code': e03_r['prov'].astype(int),
            'area_code': e03_r['area'].astype(int),
        }),
        pd.DataFrame({
            't': '2008',
            'i': h08_r['hogar'].map(format_id).astype(str),
            'v_current': h08_r['upm'].map(format_id).astype(str),
            'prov_code': h08_r['prov'].astype(int),
            'area_code': h08_r['area'].astype(int),
        }),
    ], ignore_index=True)
    return assign_candidate_regions(spine)


def measure_current_market_fallback(country: Country | None = None) -> dict:
    """Measure live GH #1913 ``MarketFallbackWarning`` and ``attrs['market_fallback']``."""
    pa = country if country is not None else Country('Panama')
    results: dict = {}
    for method in ('food_expenditures', 'food_prices', 'food_quantities'):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            df = getattr(pa, method)(market='Region')
        mf_warns = [w for w in caught if issubclass(w.category, MarketFallbackWarning)]
        m_vals = sorted(pd.Series(df.index.get_level_values('m')).dropna().unique().tolist())
        results[method] = {
            'n_rows': int(len(df)),
            'm_values': m_vals,
            'market_fallback_attr': dict(df.attrs.get('market_fallback') or {}),
            'n_market_fallback_warnings': len(mf_warns),
            'warning_message': str(mf_warns[0].message) if mf_warns else '',
        }

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        feat_fe = Feature('food_expenditures')(['Panama'], market='Region')
    mf_warns = [w for w in caught if issubclass(w.category, MarketFallbackWarning)]
    results['feature_food_expenditures'] = {
        'n_rows': int(len(feat_fe)),
        'market_fallback_attr': dict(feat_fe.attrs.get('market_fallback') or {}),
        'n_market_fallback_warnings': len(mf_warns),
        'warning_message': str(mf_warns[0].message) if mf_warns else '',
    }
    return results


def join_geography_to_sample(sample: pd.DataFrame, hh_geo: pd.DataFrame) -> pd.DataFrame:
    """Join ``sample`` to the geography one to one on ``(t, i)``, with equal cluster ids.

    Raises if a household is on one side only or if ``v`` and ``v_current`` differ.
    """
    flat = sample.reset_index()
    flat['t'] = flat['t'].astype(str)
    flat['i'] = flat['i'].astype(str)
    joined = flat.merge(hh_geo, on=['t', 'i'], how='outer', validate='one_to_one', indicator=True)
    one_sided = int((joined['_merge'] != 'both').sum())
    if one_sided:
        raise ValueError(f'{one_sided} households are in only one of sample and geography')
    moved = int((joined['v'].astype(str) != joined['v_current']).sum())
    if moved:
        raise ValueError(f'{moved} households have another v in sample than in the geography')
    return joined.drop(columns='_merge')


def simulate_panama_market_candidates(
    hh_geo: pd.DataFrame,
    country: Country | None = None,
    *,
    candidates: Iterable[str] = CANDIDATE_REGION_SCHEMES,
) -> pd.DataFrame:
    """Simulate ``market='Region'`` across candidate schemes on Panama's served food tables.

    Reports household and food row coverage, markets per wave, warnings from
    ``Country._add_market_index``, and the spread of median prices across markets on
    ``kgvalue`` and ``unitvalue`` prices (descriptive: see
    :func:`compute_regional_price_dispersion`).
    """
    pa = country if country is not None else Country('Panama')
    sample = pa.sample()
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        fe = pa.food_expenditures()
        fp_kg = pa.food_prices(units='kgvalue')
        fp_uv = pa.food_prices(units='unitvalue')
        fq = pa.food_quantities()

    s_merged = join_geography_to_sample(sample, hh_geo)

    records = []
    for cand in candidates:
        sim_sample = s_merged.set_index(['i', 't'])[['v', 'weight', 'panel_weight', cand]].rename(
            columns={cand: 'Region'}
        )

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            fe_m = attach_region_via_sample(fe, sim_sample, column='Region')
            fp_kg_m = attach_region_via_sample(fp_kg, sim_sample, column='Region')
            fp_uv_m = attach_region_via_sample(fp_uv, sim_sample, column='Region')
            fq_m = attach_region_via_sample(fq, sim_sample, column='Region')
        mf_warns = [w for w in caught if issubclass(w.category, MarketFallbackWarning)]

        by_wave = s_merged.groupby('t')[cand].nunique().to_dict()
        disp_kg = compute_regional_price_dispersion(
            fp_kg_m, price_col='Price', market_level='m', group_levels=('t', 'j'),
        )
        disp_uv = compute_regional_price_dispersion(
            fp_uv_m, price_col='Price', market_level='m', group_levels=('t', 'j', 'u'),
        )
        records.append({
            'candidate': cand,
            'markets_1997': int(by_wave.get('1997', 0)),
            'markets_2003': int(by_wave.get('2003', 0)),
            'markets_2008': int(by_wave.get('2008', 0)),
            'markets_total_unique': int(s_merged[cand].nunique(dropna=True)),
            'sample_rows': int(len(sim_sample)),
            'sample_null_region': int(sim_sample['Region'].isna().sum()),
            'food_expenditures_rows': int(len(fe_m)),
            'food_expenditures_null_m': int(pd.Series(fe_m.index.get_level_values('m')).isna().sum()),
            'food_prices_kg_rows': int(len(fp_kg_m)),
            'food_prices_kg_null_m': int(pd.Series(fp_kg_m.index.get_level_values('m')).isna().sum()),
            'food_prices_uv_null_m': int(pd.Series(fp_uv_m.index.get_level_values('m')).isna().sum()),
            'n_unlabelled': sum(f.attrs['n_unlabelled'] for f in (fe_m, fp_kg_m, fp_uv_m, fq_m)),
            'food_quantities_rows': int(len(fq_m)),
            'food_quantities_null_m': int(pd.Series(fq_m.index.get_level_values('m')).isna().sum()),
            'n_market_fallback_warnings': len(mf_warns),
            'has_market_fallback_attr': any('market_fallback' in f.attrs for f in (fe_m, fp_kg_m, fp_uv_m, fq_m)),
            'kgvalue_cells': disp_kg['n_cells'],
            'kgvalue_median_cv': disp_kg['median_cv'],
            'kgvalue_iqr_cv': (disp_kg['q25_cv'], disp_kg['q75_cv']),
            'kgvalue_median_max_min': disp_kg['median_max_min_ratio'],
            'unitvalue_cells': disp_uv['n_cells'],
            'unitvalue_median_cv': disp_uv['median_cv'],
            'unitvalue_median_max_min': disp_uv['median_max_min_ratio'],
        })
    return pd.DataFrame(records)


def run_panama_region_lookup_audit() -> dict:
    """Run the GH #1009 audit on the held Panama files."""
    pa = Country('Panama')
    sample = pa.sample()
    loaded = load_panama_geo_sources()

    # 1. Declared geography columns, and whether each is constant within upm
    inv_frames = []
    for spec in PANAMA_GEO_SOURCES:
        df_cat, df_raw = loaded[spec.key]
        inv_frames.append(inventory_geography_columns(
            df_cat, df_raw, spec.geo_columns,
            source_key=spec.key, wave=spec.wave, upm_col=spec.upm_col,
        ))
    inventory = pd.concat(inv_frames, ignore_index=True)

    # 2. The same test within (region, area, upm)
    inf_c, inf_r = loaded['1997_INFORM']
    e97_c, e97_r = loaded['1997_E97BASE2']
    e03_c, e03_r = loaded['2003_E03BASE']
    h08_c, h08_r = loaded['2008_02hogar']

    composite_psu = pd.concat([
        check_cluster_homogeneity(
            inf_c, ['region', 'area', 'upm'],
            ['dominio', 'provinci', 'distrito', 'corregim', 'narea'],
        ).assign(wave='1997'),
        check_cluster_homogeneity(
            e03_c, ['region', 'area', 'upm'],
            ['prov', 'dist', 'corr', 'estrato', 'dom2003', 'doprov20', 'rprov', 'dom1997', 'reg1997', 'regplan'],
        ).assign(wave='2003'),
        check_cluster_homogeneity(
            h08_c, ['upm'],
            ['prov', 'distrito', 'correg', 'area', 'indice'],
        ).assign(wave='2008'),
    ], ignore_index=True)

    # 3. 1997 INFORM vs E97BASE2 agreement
    m97 = inf_r[['form', 'upm', 'dominio', 'region', 'provinci', 'distrito', 'corregim', 'area']].merge(
        e97_r[['form', 'upm', 'dominio', 'region', 'provinci', 'distrito', 'corregim', 'area']],
        on='form', how='left', suffixes=('_inf', '_base'), validate='one_to_one', indicator=True,
    )
    matched = m97['_merge'].eq('both')
    unmatched_counts = (
        inf_c.loc[~inf_r['form'].isin(e97_r['form']), ['provinci', 'dominio', 'region', 'area']]
        .value_counts()
        .reset_index(name='n')
    )
    inform_vs_base2 = {
        'inform_rows': int(len(inf_r)),
        'base2_rows': int(len(e97_r)),
        'matched_rows': int(matched.sum()),
        'unmatched_rows': int((~matched).sum()),
        'column_diffs': {
            col: int((m97.loc[matched, f'{col}_inf'] != m97.loc[matched, f'{col}_base']).sum())
            for col in ('upm', 'dominio', 'region', 'provinci', 'distrito', 'corregim', 'area')
        },
        'unmatched_province_counts': unmatched_counts.to_dict('records'),
        'area_vs_narea_diff_rows': int((inf_r['area'] != inf_r['narea']).sum()),
    }

    # 4. Orthogonality checks across Province, Domain, Region, Area
    ortho = {
        '1997': check_province_domain_orthogonality(
            inf_c, province_col='provinci', domain_col='dominio',
            region_col='region', area_col='area',
        ),
        '2003_regplan': check_province_domain_orthogonality(
            e03_c, province_col='prov', domain_col='doprov20',
            region_col='regplan', area_col='area',
        ),
        '2003_fieldwork_region': check_province_domain_orthogonality(
            e03_c, province_col='prov', domain_col='dom2003',
            region_col='region', area_col='area',
        ),
        '2008': check_province_domain_orthogonality(
            h08_c, province_col='prov', area_col='area',
        ),
    }

    dom1997_swap = detect_dom1997_label_swap(e03_c, e03_r)

    # 5. Household geography spine, baseline fallback, and candidate simulations
    hh_geo = build_panama_hh_geography(loaded)
    baseline = measure_current_market_fallback(pa)
    simulations = simulate_panama_market_candidates(hh_geo, pa)

    sample_summary = {
        'total_rows': int(len(sample)),
        'null_v': int(sample['v'].isna().sum()),
        'by_wave': {
            str(t): {
                'rows': int(len(grp)),
                'unique_v': int(grp['v'].nunique()),
                'null_v': int(grp['v'].isna().sum()),
                'null_weight': int(grp['weight'].isna().sum()),
            }
            for t, grp in sample.groupby(level='t')
        },
    }

    # 6. The files' own names for the codes the candidate tables label
    def names(codes, labels):
        pairs = pd.DataFrame({'code': codes, 'label': labels.astype(str)}).drop_duplicates()
        if pairs['code'].duplicated().any():
            raise ValueError('a code has two labels')
        return {int(c): x.strip() for c, x in pairs.sort_values('code').itertuples(index=False)}

    native_labels = {
        '1997': names(inf_r['provinci'], inf_c['provinci']),
        '2003': names(e03_r['prov'], e03_c['prov']),
        '2008': names(h08_r['prov'], h08_c['prov']),
        '2003_regplan': names(e03_r['prov'], e03_c['regplan']),
    }
    geo_2003 = hh_geo[hh_geo['t'] == '2003']
    native_2003 = {
        cand: pd.DataFrame({
            'candidate': geo_2003[cand].to_numpy(), 'native': e03_c[col].astype(str).to_numpy(),
        }).drop_duplicates()
        for cand, col in (('prov_comarcas_pooled', 'rprov'), ('doprov_indig', 'doprov20'))
    }

    return {
        'native_labels': native_labels,
        'native_2003': native_2003,
        'sample_summary': sample_summary,
        'inventory': inventory,
        'composite_psu': composite_psu,
        'inform_vs_base2': inform_vs_base2,
        'orthogonality': ortho,
        'dom1997_swap': dom1997_swap,
        'hh_geo': hh_geo,
        'baseline_fallback': baseline,
        'simulations': simulations,
    }
