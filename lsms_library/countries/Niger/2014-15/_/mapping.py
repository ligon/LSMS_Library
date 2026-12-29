# Formatting functions for Niger 2014-15 (ECVMA2)
import pandas as pd

from lsms_library.build_transforms import GrainConflict, reduce_to_agreed
from lsms_library.consumption import melt_aggregates as _melt_aggregates
from lsms_library.ehcvm import StratumError


class SampleCoverError(Exception):
    """A household cover cannot be paired with exactly one welfare row."""


def _sample_source(row):
    """Mark a row from a file with all required headers, even for blank answers.

    The multi-file reader supplies a null marker without calling this function
    if any named column is missing. Only the cluster key must have a value.
    """
    return row.iloc[0]


def df_welfare(df):
    """Match the first cover on (t, v, i) before the panel walk (GH #2626).

    The wave reader stacks the two sources in file order. Its Niger household
    formatter includes EXTENSION in i, so movers and split-offs remain distinct.
    The subsequent stratum join uses v alone and must see one row per household.
    """
    welfare = df["welfare_grappe"].notna()
    cover = df["cover_grappe"].notna()
    # Niger's general i formatter substitutes 0 for a missing EXTENSION.
    # Keep that case distinct from an explicit zero on either source.
    if not (welfare ^ cover).all():
        raise SampleCoverError(
            "Niger/2014-15/sample requires GRAPPE on every row, hhweight in the "
            "welfare file and MS00Q10 and MS00Q11 in the first cover"
        )
    if (not df["raw_extension"].isin([0, 1, 2]).all()
            or df.index.to_frame(index=False).isna().any().any()):
        raise SampleCoverError("Niger/2014-15/sample requires a complete household key in each file")
    sample = df.loc[welfare, ["weight", "panel_weight", "Rural"]]
    geography = df.loc[cover, ["Region", "District"]]
    if (not sample.index.is_unique or not geography.index.is_unique
            or len(sample) != len(geography) or not sample.index.isin(geography.index).all()):
        raise SampleCoverError("Niger/2014-15/sample needs one first-visit cover per welfare household")
    return sample.join(geography, how="left", validate="one_to_one")


def df_strate(df):
    '''`sample`'s second sub-df (GH #812).  `ECVMA2014_P1P2_Conso.dta` repeats a
    grappe's `strate` on every consumption row, and merging that on `v` against
    household rows would be a cartesian product, so reduce it to one row per
    grappe first.  A grappe holding two strata raises `StratumError`: `GrainConflict`
    is a `ValueError`, which `_join_v_from_sample` swallows.'''
    try:
        return reduce_to_agreed(df, country='Niger', table='sample', wave='2014-15')
    except GrainConflict as exc:
        raise StratumError(f'Niger/2014-15/sample: {exc}') from exc


# GH #2585. The adjustment is inferred from the producer's annual items.
# The release gives no price base. See test_ecvma_annual_items_and_price_adjustment.
_CONSUMPTION = {
    "series": {
        "dtot": ("total", "household", "year", "temporally adjusted", None),
        "dalim": ("food", "household", "year", "temporally adjusted", None),
        "dnali": ("nonfood", "household", "year", None, None),
        "pcexp": ("total", "per capita", "year", "spatially and temporally adjusted", None),
    },
    "household_size": "hhsize",
}

_CONSUMPTION_EVIDENCE = {
    "dtot": {
        "Component": ("variable-label", "Dépense totale"),
        "Basis": ("derived-from-data", "dtot = f32(dalim + dnali). The matching ConsoMen file "
                  "labels dtet per person and dtet = f32(dtot / hhsize)."),
        "Period": ("variable-label", "ECVMA2014_P1P2_Conso.depan, Dépense annuelle. The "
                   "adjusted annual components reproduce dtot exactly."),
        "Prices": ("regional-price-fit", "Inferred from the visit 2 food adjustment in dalim. "
                   "The two components reproduce dtot at single precision on all 3,617 keys."),
    },
    "dalim": {
        "Component": ("variable-label", "Dépense alimentaire"),
        "Basis": ("derived-from-data", "dtot = f32(dalim + dnali). In ConsoMen the per-person "
                  "food amount dalimt = f32(dalim / hhsize)."),
        "Period": ("variable-label", "ECVMA2014_P1P2_Conso.depan, Dépense annuelle."),
        "Prices": ("regional-price-fit", "Inferred. One multiplier per milieu on visit 2 codes "
                   "701–797 reproduces dalim exactly after rounding each item to single precision. "
                   "The reference period for prices is unknown."),
    },
    "dnali": {
        "Component": ("variable-label", "Dépense non alimentaire"),
        "Basis": ("derived-from-data", "dtot = f32(dalim + dnali). In ConsoMen the per-person "
                  "nonfood amount dnalit = f32(dnali / hhsize)."),
        "Period": ("variable-label", "ECVMA2014_P1P2_Conso.depan, Dépense annuelle."),
        "Prices": ("not-stated", "Sums of annual nonfood items agree. No price convention stated."),
    },
    "pcexp": {
        "Component, Basis": ("derived-from-data", "pcexp = f32(f32(dtot / hhsize) / deflator)."),
        "Period": ("variable-label", "The total uses the annual ECVMA2014_P1P2_Conso.depan "
                   "items labelled Dépense annuelle."),
        "Prices": ("regional-price-fit", "Inherits the inferred visit 2 adjustment from dtot. "
                   "Division by the stratum deflator adds the spatial adjustment."),
    },
    "hhsize": {"HouseholdSize": ("variable-label", "Taille du ménage")},
}


def consumption(df):
    """Keep the four welfare series and the published household size."""
    return _melt_aggregates(df, **_CONSUMPTION)


_FIES_ITEMS = ['Worried', 'HealthyDiet', 'FewFoods', 'SkippedMeal',
               'AteLess', 'RanOut', 'Hungry', 'WholeDay']


def _to_fies_bool(s):
    '''Coerce a FIES item column to nullable boolean.  The YAML
    ``mapping: {Oui: True, Non: False}`` runs through df_data_grabber,
    which leaves UNMAPPED values (NSP / Refus / NaN) UNCHANGED rather
    than turning them into NaN.  So we keep only genuine True/False and
    send everything else (residual strings, NaN) to pd.NA.'''
    return s.map(lambda x: True if x is True else (False if x is False else pd.NA)).astype('boolean')


def food_security(df):
    '''food_security post-processor: coerce the 8 FIES items to nullable
    boolean and compute FIES_score (count of True across the 8 items;
    NaN only when ALL 8 items are NaN).  See the food_security block in
    data_info.yml for the ECVMA2 MS14Q01..Q08 -> FAO item mapping.
    '''
    for c in _FIES_ITEMS:
        df[c] = _to_fies_bool(df[c])
    items = df[_FIES_ITEMS]
    all_na = items.isna().all(axis=1)
    score = items.eq(True).sum(axis=1)
    df['FIES_score'] = score.where(~all_na).astype('Int64')
    return df


def plantings(frame):
    """Niger 2014-15 stand and crop observations (GH #2575)."""
    from lsms_library.countries.Niger._.ecvma_plantings import ecvma_from_yaml
    return ecvma_from_yaml(frame, '2014-15')
