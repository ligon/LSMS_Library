"""GH #2336: ``derivation_inputs`` filters rows on decoded values while returning native values.

``Country.derivation_inputs`` runs each registered ``inputs`` callable inside
``missing_codes.native()`` so returned frames preserve stored survey values (missing-value
codes intact).  Four callables selected rows by presence/positivity directly on those native
values, causing a coded missing cell to pass the filter even though the build decoded it to
NA and did not stamp the key on that row:

* ``CotedIvoire`` ``2021-22`` ``hh-crop-sale-single-row``: 7,675 -> 7,674
* ``CotedIvoire`` ``2021-22`` ``harvest-to-date``: 3,595 -> 3,589
* ``Mali`` ``2014-15`` ``gram-centilitre-poids``: 3,090 -> 3,089
* ``Niger`` ``2021-22`` ``survey-kg-estimate``: 11,942 -> 11,941

Fast unit tests verify decoded-presence selection + native value retention without survey
files.  Data-backed tests (``requires_s3``) verify the four repaired entries and sweep
registered wave-scoped ``derivations.yml`` entries for all held waves, skipping waves whose
source blobs are unavailable in minimal offline environments.
"""
from __future__ import annotations

import importlib
import os
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import missing_codes as mc
from lsms_library.ehcvm import is_crop_sale
from lsms_library.paths import countries_root, data_root

importlib.import_module("lsms_library.derivations")
_deriv = sys.modules["lsms_library.derivations"]

REPAIRED = [
    ("CotedIvoire", "2021-22", "crop_production",
     "CotedIvoire::crop_production::hh-crop-sale-single-row", 7674),
    ("CotedIvoire", "2021-22", "crop_production",
     "CotedIvoire::crop_production::harvest-to-date", 3589),
    ("Mali", "2014-15", "community_prices",
     "Mali::community_prices::gram-centilitre-poids", 3089),
    ("Niger", "2021-22", "crop_production",
     "Niger::crop_production::survey-kg-estimate", 11941),
]

#: Entries whose ``inputs`` callable intentionally returns a different grain from keyed served
#: rows (e.g., whole raw source files before reshape/aggregation, 1-source-row-to-many-served-
#: rows food entries, or cover files including non-interviewed households).
_NON_ONE_TO_ONE_KEYS = {
    "CotedIvoire::crop_production::harvest-from-dispositions",
    "CotedIvoire::food_acquired::7day-purchase-at-last-purchase-unit-value",
    "CotedIvoire::food_acquired::s07bq03a-outlier-replaced-withheld",
    "CotedIvoire::food_acquired::s07bq03a-partial-triplet-conversion",
    "CotedIvoire::sample::region-milieu-stratum-upper-region",
    "Mali::crop_production::tree-sale-window",
    "Mali::crop_production::tree-twelve-month-total",
    "Mali::plantings::later-crop",
    "Niger::food_acquired::7day-purchase-at-last-purchase-unit-value",
    "Niger::food_acquired::nsu-national-unit-weight",
    "Niger::private_transfers::gate-zero",
}


@pytest.fixture(autouse=True)
def _fresh_specs():
    mc._load_country.cache_clear()
    yield
    mc._load_country.cache_clear()


class TestUnitDecodedPresenceFiltering:
    """Data-free synthetic tests of decoded-presence row selection + native value retention."""

    def test_civ_sale_selection_excludes_double_coded_and_retains_partial_native_code(self):
        """A sale row where BOTH s16dq05a and s16dq06 are 9999 is excluded once decoded;
        a row where ONE is 9999 and the other is valid positive is kept WITH native 9999."""
        raw = pd.DataFrame({
            "s16dq02a": [10.0, np.nan, np.nan, 5.0],
            "s16dq05a": [9999.0, 9999.0, 20.0, 15.0],
            "s16dq06": [9999.0, 50000.0, 9999.0, 30000.0],
            "s16dq13a": [np.nan, np.nan, np.nan, np.nan],
        })
        with mc.native():
            decoded, mask, _ = mc.decode(raw, "CotedIvoire", "2021-22/Data/s16d_me_civ2021.dta")
            keep = is_crop_sale(decoded["s16dq05a"], decoded["s16dq06"])
            selected = raw.loc[keep].copy()

        assert mask is not None
        assert keep.tolist() == [False, True, True, True]
        assert len(selected) == 3
        # Native recorded values (9999) survive intact on the selected rows.
        assert selected.loc[1, "s16dq05a"] == 9999.0
        assert selected.loc[2, "s16dq06"] == 9999.0
        # decode() did not mutate raw.
        assert raw.loc[0, "s16dq05a"] == 9999.0

    def test_civ_harvest_to_date_excludes_coded_9999_under_native(self):
        raw = pd.DataFrame({
            "s16cq11": ["Non", "Non", "Oui", "Non"],
            "s16cq16a": [9999.0, 12.5, 10.0, np.nan],
        })
        with mc.native():
            decoded, _, _ = mc.decode(raw, "CotedIvoire", "2021-22/Data/s16c_me_civ2021.dta")
            keep = decoded["s16cq11"].astype("string").str.strip().eq("Non") & decoded["s16cq16a"].notna()
            selected = raw.loc[keep]

        assert keep.tolist() == [False, True, False, False]
        assert selected["s16cq16a"].tolist() == [12.5]

    def test_mali_poids_excludes_decoded_price_and_retains_sibling_native_code(self):
        """A reading whose own price is coded 99999 is excluded; a valid reading on the same
        source row whose sibling reading carries 999999 is kept with native 999999 intact."""
        raw = pd.DataFrame({
            "s04q03": [2.0, 2.0],
            "s04q04": [250.0, 250.0],
            "s04q05": [350.0, 999999.0],
            "s04q06": [2.0, 2.0],
            "s04q07": [250.0, 250.0],
            "s04q08": [99999.0, 400.0],
            "s04q09": [99.0, 99.0],
            "s04q10": [np.nan, np.nan],
            "s04q11": [np.nan, np.nan],
        })
        with mc.native():
            decoded, _, _ = mc.decode(raw, "Mali", "2014-15/Data/EACIS04_p1.dta")
            keep_obs1 = (pd.to_numeric(decoded["s04q03"], errors="coerce").isin({2, 4})
                         & pd.to_numeric(decoded["s04q05"], errors="coerce").gt(0)
                         & pd.to_numeric(decoded["s04q04"], errors="coerce").ge(5.0))
            keep_obs2 = (pd.to_numeric(decoded["s04q06"], errors="coerce").isin({2, 4})
                         & pd.to_numeric(decoded["s04q08"], errors="coerce").gt(0)
                         & pd.to_numeric(decoded["s04q07"], errors="coerce").ge(5.0))
            out_obs1 = raw.loc[keep_obs1]
            out_obs2 = raw.loc[keep_obs2]

        assert keep_obs1.tolist() == [True, False]
        assert keep_obs2.tolist() == [False, True]
        # Selected obs1 row retains native 99999 in sibling s04q08; selected obs2 retains 999999 in s04q05.
        assert out_obs1.loc[0, "s04q08"] == 99999.0
        assert out_obs2.loc[1, "s04q05"] == 999999.0

    def test_niger_survey_kg_excludes_decoded_999_under_native(self):
        raw = pd.DataFrame({
            "s16cq16a": [36.0, 10.0, 5.0],
            "s16cq16c": [999.0, 25.0, np.nan],
        })
        with mc.native():
            decoded, _, _ = mc.decode(raw, "Niger", "2021-22/Data/s16c_me_ner2021.dta")
            keep = pd.to_numeric(decoded["s16cq16c"], errors="coerce").notna()
            selected = raw.loc[keep]

        assert keep.tolist() == [False, True, False]
        assert selected["s16cq16c"].tolist() == [25.0]

    def test_civ_derivations_yml_harvest_to_date_count_updated_to_3589(self):
        rec = _deriv.derivation_records("CotedIvoire")[
            "CotedIvoire::crop_production::harvest-to-date"
        ]
        texts = " ".join(a["text"] for a in rec.assumptions)
        assert "3,589" in texts
        assert "3,595" not in texts


def _has_s3_credentials() -> bool:
    if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
        return True
    from lsms_library.config import s3_creds_path
    creds_file = s3_creds_path()
    try:
        return creds_file.exists() and "aws_access_key_id" in creds_file.read_text()
    except OSError:
        return False


def _wave_blobs_available_locally(country: str, wave: str) -> bool:
    """True when all DVC-tracked data blobs for (country, wave) exist in the local L1 cache."""
    wave_data = countries_root() / country / wave / "Data"
    if not wave_data.exists():
        return False
    dvc_files = list(wave_data.rglob("*.dvc"))
    if not dvc_files:
        return any(wave_data.rglob("*.dta")) or any(wave_data.rglob("*.csv"))
    l1 = data_root() / "dvc-cache"
    for dvc in dvc_files:
        try:
            meta = yaml.safe_load(dvc.read_text(encoding="utf-8")) or {}
            outs = meta.get("outs") or []
            if not outs:
                continue
            md5 = outs[0].get("md5", "")
            if not md5 or md5.endswith(".dir"):
                continue
            if not (l1 / md5[:2] / md5[2:]).exists():
                return False
        except Exception:
            return False
    return True


def _require_wave_data(country: str, wave: str) -> None:
    if not _wave_blobs_available_locally(country, wave) and not _has_s3_credentials():
        pytest.skip(f"{country}/{wave}: source blobs absent in offline local L1 cache")


def _served_key_count(df: pd.DataFrame, key: str) -> int:
    if "Derivation" not in df.columns:
        return 0
    return int(
        df["Derivation"]
        .astype("string")
        .fillna("")
        .str.split("+")
        .apply(lambda ks: key in ks)
        .sum()
    )


def _registered_wave_scoped_entries() -> list[tuple[str, str, str, str]]:
    """All (country, wave, table, key) entries with an explicit wave list and non-deletion scope."""
    root = countries_root()
    entries = []
    for yml in sorted(root.glob("*/_/derivations.yml")):
        country = yml.parent.parent.name
        for key, rec in sorted(_deriv.derivation_records(country).items()):
            if rec.rows == 0 or rec.waves == "all" or not rec.table:
                continue
            if key in _NON_ONE_TO_ONE_KEYS:
                continue
            for wave in rec.waves:
                entries.append((country, str(wave), rec.table, key))
    return entries


@pytest.mark.parametrize("country,wave,table,key,expected", REPAIRED,
                         ids=[r[3] for r in REPAIRED])
def test_four_repaired_entries_match_served_counts_and_keep_native_values(
    country, wave, table, key, expected
):
    _require_wave_data(country, wave)
    c = ll.Country(country)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = getattr(c[wave], table)()
        inp = c.derivation_inputs(key, wave=wave)

    n_served = _served_key_count(df, key)
    assert len(inp) == n_served == expected

    # Verify native recorded cell values survive on selected rows while excluded coded rows are gone.
    if key == "CotedIvoire::crop_production::hh-crop-sale-single-row":
        assert ("2021-22", "E2_703007", "Coton") not in inp.index
        assert int(pd.to_numeric(inp["s16dq05a"], errors="coerce").eq(9999).sum()) == 2
        assert int(pd.to_numeric(inp["s16dq06"], errors="coerce").eq(9999).sum()) == 4
    elif key == "CotedIvoire::crop_production::harvest-to-date":
        assert not pd.to_numeric(inp["s16cq16a"], errors="coerce").eq(9999).any()
    elif key == "Mali::community_prices::gram-centilitre-poids":
        idx_df = inp.index.to_frame(index=False)
        dropped = (
            idx_df["v"].astype(str).eq("334")
            & idx_df["variety"].astype(str).eq("5211")
            & idx_df["visit"].eq(1)
            & idx_df["obs"].eq(2)
        )
        assert not dropped.any()
        # Sibling obs column still retains its native recorded 99999/999999 code.
        sibling_codes = inp[["s04q05", "s04q08", "s04q11"]].apply(
            lambda s: pd.to_numeric(s, errors="coerce").isin([99999, 999999])
        )
        assert int(sibling_codes.sum().sum()) >= 1
    elif key == "Niger::crop_production::survey-kg-estimate":
        assert not pd.to_numeric(inp["s16cq16c"], errors="coerce").eq(999).any()


@pytest.mark.parametrize(
    "country,wave,table,key",
    _registered_wave_scoped_entries(),
    ids=[f"{c}:{w}:{k}" for c, w, _, k in _registered_wave_scoped_entries()],
)
def test_registered_wave_scoped_entries_match_served_counts(country, wave, table, key):
    """Parametrized sweep over wave-scoped derivations.yml entries: derivation_inputs row count
    must equal the served keyed row count on every 1-to-1 entry whose wave data is held."""
    _require_wave_data(country, wave)
    c = ll.Country(country)
    if wave not in c.waves or not hasattr(c[wave], table):
        pytest.skip(f"{country}/{wave}: wave table {table!r} not exposed on Wave")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            df = getattr(c[wave], table)()
            inp = c.derivation_inputs(key, wave=wave)
    except Exception as exc:
        if type(exc).__name__ in ("NoCredentialsError", "FileNotFoundError"):
            pytest.skip(f"{country}/{wave}/{key}: dependent source unavailable offline ({exc})")
        raise

    n_served = _served_key_count(df, key)
    assert len(inp) == n_served, (
        f"{country} {wave} {key}: derivation_inputs returned {len(inp)} rows "
        f"vs {n_served} served rows carrying the key"
    )
