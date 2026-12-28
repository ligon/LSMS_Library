"""Wave-specific mappings for the IHS2 cover."""

import os
import sys

import pandas as pd

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '_'))


def interview_date(df):
    from _malawi_interview_dates import parsed_interview_dates

    return parsed_interview_dates(df, '2004-05', components=True)


# IHS2 sampling strata (GH #1577)
_IHS2_STRATUM_KEY = "Malawi::sample::ihs2-stratum-label"


def _stratum_label_changed(original, served):
    original = original.astype("string")
    served = served.astype("string")
    if not original.isna().equals(served.isna()):
        raise RuntimeError("IHS2 stratum mapping changed label availability")
    return original.ne(served).fillna(False)


def sample(df):
    """Mark only the labels changed by the existing district lookup."""
    result = df.copy()
    changed = _stratum_label_changed(result.pop("_strata_label"), result["strata"])
    result["Derivation"] = pd.Series(pd.NA, index=result.index, dtype="string")
    result.loc[changed, "Derivation"] = _IHS2_STRATUM_KEY
    return result


def derive_stratum(strata_label, district):
    """Replay the sample block's lookup on the producer's value labels."""
    names = district.set_index("Alternate Spelling")["Preferred Label"].to_dict()
    return strata_label.astype("string").replace(names)


def inputs_stratum(wave):
    """Return the numeric source and its original label for changed rows."""
    from lsms_library import Country
    from lsms_library.local_tools import format_id, get_dataframe

    if wave != "2004-05":
        raise ValueError("This stratum mapping is specific to IHS2")
    w = Country("Malawi", preload_panel_ids=False)[wave]
    path = w.file_path / "Data" / w.resources["sample"]["file"]
    columns = ["case_id", "strata"]
    codes = get_dataframe(path, columns=columns, convert_categoricals=False,
                          missing_codes=False)
    labels = get_dataframe(path, columns=columns)
    if not codes["case_id"].equals(labels["case_id"]):
        raise RuntimeError("IHS2 codes and labels have different household keys")
    frame = codes.assign(t=wave, i=codes["case_id"].map(format_id),
                         strata_label=labels["strata"].astype("string"))
    frame = frame.set_index(["t", "i"], verify_integrity=True)
    mapped = derive_stratum(frame["strata_label"], w.categorical_mapping["district"])
    changed = _stratum_label_changed(frame["strata_label"], mapped)
    return frame.loc[changed, ["strata", "strata_label"]]


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'rexpagg': ('total', 'household', 'year', 'spatially and temporally adjusted', 'national February/March 2004'),
        'rexpfood': ('food', 'household', 'year', 'spatially and temporally adjusted', 'national February/March 2004'),
        'rexpnfd': ('nonfood', 'household', 'year', 'spatially and temporally adjusted', 'national February/March 2004'),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'rexpagg': {
        'Period': ('variable-label', 'Total Annual HH exp'),
        'Basis': ('derived-from-data',
             'poor = (rexpagg / hhsize < povline) for every household, so '
             'rexpagg is the household total'),
        'Prices': ('derived-from-data',
             'rexpagg = rexp_cat01 + ... + rexp_cat12 exactly, each labelled '
             '"(real) Annual HH exp"; the index of the file is price_index, a '
             '"Spatial and temporal deflator"'),
        'PriceBase': ('variable-label',
             'price_index: Spatial and temporal deflator with base national '
             'February/March 2004'),
    },
    'rexpfood': {
        'Basis, Period, Prices': ('derived-from-data',
             'rexpfood = rexp_cat01 + rexp_cat11 exactly (food and drink at '
             'home, and hotels and restaurants), "(real) Annual HH exp"'),
        'PriceBase': ('variable-label',
             'price_index: Spatial and temporal deflator with base national '
             'February/March 2004'),
    },
    'rexpnfd': {
        'Basis, Period, Prices, PriceBase': ('derived-from-data', 'rexpagg = rexpfood + rexpnfd exactly'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)
