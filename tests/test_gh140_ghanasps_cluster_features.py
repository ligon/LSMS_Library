"""GH #140 Item 1: GhanaSPS source-backed cluster_features & sample geography tests.

Two tiers:
1. Offline schema/config & synthetic ``market='Region'`` tests (data-free; runs
   under ``-m "not requires_s3"``):
   - Verifies ``GhanaSPS/_/data_scheme.yml`` declares ``cluster_features`` at
     canonical ``(t, v)`` grain with ``Region: str`` and canonical ``Rural: str``
     (matching ``lsms_library/data_info.yml``), plus household-grain
     ``sample.Region`` (required) and ``sample.District`` (optional).
   - Verifies wave YAML wiring: ``2009-10`` wires ``cluster_features`` from
     ``key_hhld_info.dta`` (``id3`` formatted as 3-digit zero-padded EA codes,
     ``Region: id1``, ``Rural: urbrur``, omitting ``id2``) and ``sample.Region``;
     ``2013-14`` declares no geography; ``2017-18`` wires household-grain
     ``sample.Region: region`` and ``sample.District: district`` and omits
     ``(t, v)`` ``cluster_features``.
   - Verifies ``GhanaSPS/_/absent_columns.yml`` parses cleanly and suppresses
     Site B for ``sample.Region`` in ``2013-14`` (``asked-not-distributed``).
   - Verifies ``_BUILD_TRANSFORMS`` closure coupling.
   - Synthetic ``Country`` stub (prefixed ``'syn_hh_*'`` / ``'syn_ea_*'`` IDs)
     verifying ``_add_market_index(..., column='Region')`` prefers HH-level
     ``sample.Region`` for panel movers, falls back to ``cluster_features``
     where ``sample`` lacks ``Region``, and leaves a geography-absent wave as
     ``m = NA`` with ``NullIndexKeyWarning`` (no ``MarketFallbackWarning``).
2. Held-data verification tests (``@pytest.mark.requires_s3``):
   - Loads each multi-wave GhanaSPS frame ONCE via module-scoped fixtures and
     verifies ``cluster_features()``, single-wave reads,
     ``Feature('cluster_features')(['GhanaSPS'])``, ``sample()``,
     ``sample(market='District')``, ``Feature('sample')(['GhanaSPS'], market='District')``,
     ``household_characteristics()``, ``household_characteristics(market='Region')``,
     ``food_expenditures(market='Region')``,
     ``food_expenditures(market='District')``,
     ``food_expenditures(waves=['2017-18'], market='District')``,
     ``food_prices(market='Region', units='unitvalue')``, and ``KeyError`` on
     undeclared ``market='NonExistentCol'``.
"""
from __future__ import annotations

import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library.absent_columns import (
    absent_columns,
    check_against_scheme,
    site_b_absent_columns,
)
from lsms_library.country import Country, MarketFallbackWarning
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.null_index_audit import NullIndexKeyWarning
from lsms_library.null_read_audit import null_read_reports
from lsms_library.paths import countries_root


EXPECTED_REGIONS = frozenset({
    "Ashanti Region",
    "Brong Ahafo Region",
    "Central Region",
    "Eastern Region",
    "Greater Accra Region",
    "Northern Region",
    "Upper East Region",
    "Upper West Region",
    "Volta Region",
    "Western Region",
})

EXPECTED_2009_EA_REGION_COUNTS = {
    "Ashanti Region": 60,
    "Eastern Region": 42,
    "Greater Accra Region": 39,
    "Northern Region": 39,
    "Brong Ahafo Region": 34,
    "Volta Region": 33,
    "Western Region": 31,
    "Central Region": 28,
    "Upper East Region": 16,
    "Upper West Region": 12,
}


def _load_yaml(path: Path) -> dict:
    class _Loader(yaml.SafeLoader):
        pass

    _Loader.add_constructor("!make", lambda loader, node: "!make")
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_Loader)


# ---------------------------------------------------------------------------
# Tier 1: Offline schema/config & synthetic unit tests (data-free)
# ---------------------------------------------------------------------------


class TestGH140OfflineConfigAndSynthetic:
    def test_data_scheme_declares_cluster_features_and_sample_geography(self):
        root = countries_root() / "GhanaSPS" / "_"
        scheme = _load_yaml(root / "data_scheme.yml")["Data Scheme"]
        global_info = _load_yaml(Path(ll.__file__).parent / "data_info.yml")
        cf_global = global_info["Columns"]["cluster_features"]

        assert "cluster_features" in scheme
        cf = scheme["cluster_features"]
        assert str(cf["index"]).replace(" ", "") == "(t,v)"
        assert cf["Region"] == "str"
        assert cf["Rural"] == cf_global["Rural"]["type"] == "str"

        sample = scheme["sample"]
        assert str(sample["index"]).replace(" ", "") == "(i,t)"
        assert sample["Region"] == "str"
        assert isinstance(sample["District"], dict)
        assert sample["District"]["type"] == "str"
        assert sample["District"]["optional"] is True

    def test_wave_data_info_wiring_matches_source_geography_grain(self):
        gsps = countries_root() / "GhanaSPS"
        di09 = _load_yaml(gsps / "2009-10" / "_" / "data_info.yml")
        di13 = _load_yaml(gsps / "2013-14" / "_" / "data_info.yml")
        di17 = _load_yaml(gsps / "2017-18" / "_" / "data_info.yml")

        # 2009-10: cluster_features + sample.Region from key_hhld_info.dta; no id2 District
        assert di09["sample"]["myvars"]["Region"] == "id1"
        assert "District" not in di09["sample"]["myvars"]
        cf09 = di09["cluster_features"]
        assert cf09["file"] == "key_hhld_info.dta"
        assert cf09["myvars"]["Region"] == "id1"
        assert cf09["myvars"]["Rural"] == "urbrur"
        assert "District" not in cf09["myvars"]
        v_spec = cf09["idxvars"]["v"]
        assert isinstance(v_spec, list) and v_spec[0] == "id3"
        v_map = v_spec[1]["mapping"]
        assert len(v_map) == 99 and all(
            len(v_map[k]) == 3 and v_map[k].isdigit() and int(v_map[k]) == k
            for k in range(1, 100)
        )

        # 2013-14: no geography shipped or fabricated
        assert "cluster_features" not in di13
        assert "Region" not in di13["sample"]["myvars"]
        assert "District" not in di13["sample"]["myvars"]

        # 2017-18: HH-grain Region & District on sample; no household-keyed cluster_features
        assert "cluster_features" not in di17
        assert di17["sample"]["file"] == "00_hh_info.dta"
        assert di17["sample"]["myvars"]["Region"] == "region"
        assert di17["sample"]["myvars"]["District"] == "district"

    def test_absent_columns_yaml_evidences_2013_14_sample_region(self):
        listed = absent_columns("GhanaSPS", "sample")
        assert "2013-14" in listed
        assert "Region" in listed["2013-14"]

        site_b = site_b_absent_columns("GhanaSPS", "sample")
        assert site_b["2013-14"]["Region"]["status"] == "asked-not-distributed"
        assert "w2_hh_geodata_w3preloads" in site_b["2013-14"]["Region"]["evidence"]

        check_against_scheme(
            listed,
            country="GhanaSPS",
            table="sample",
            waves=["2009-10", "2013-14", "2017-18"],
            required={"v", "weight", "panel_weight", "strata", "Rural", "Region"},
        )

    def test_build_transforms_closure_coupling(self):
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f"Empty closure parts for {name}"

    def test_synthetic_market_region_prefers_hh_sample_and_honors_wave_gap(self):
        """Synthetic HH/EA IDs verify mover accuracy, cluster fallback, and wave-2 NA."""

        class _SynCountry(Country):
            def __init__(self):
                self.name = "SynGhana"

            @property
            def waves(self):
                return ["2009-10", "2013-14", "2017-18"]

            @property
            def data_scheme(self):
                return ["sample", "cluster_features", "food_acquired"]

            def sample(self, waves=None):
                idx = pd.MultiIndex.from_tuples(
                    [
                        ("syn_hh_01", "2009-10"),
                        ("syn_hh_02", "2009-10"),
                        ("syn_hh_01", "2013-14"),
                        ("syn_hh_01", "2017-18"),
                        ("syn_hh_02", "2017-18"),
                    ],
                    names=["i", "t"],
                )
                return pd.DataFrame(
                    {
                        "v": ["syn_ea_01", "syn_ea_01", "syn_ea_01", "syn_ea_01", "syn_ea_01"],
                        # syn_hh_02 lacks sample.Region in 2009-10 -> falls back to cluster_features;
                        # syn_hh_02 moved to Greater Accra in 2017-18 while keeping origin syn_ea_01.
                        "Region": [
                            "Ashanti Region",
                            pd.NA,
                            pd.NA,
                            "Ashanti Region",
                            "Greater Accra Region",
                        ],
                    },
                    index=idx,
                )

            def _market_lookup(self, column: str = "Region"):
                if column != "Region":
                    raise KeyError(column)
                return pd.DataFrame(
                    {"t": ["2009-10"], "v": ["syn_ea_01"], "m": ["Ashanti Region"]}
                )

        food = pd.DataFrame(
            {"Expenditure": [10.0, 20.0, 30.0, 40.0, 50.0]},
            index=pd.MultiIndex.from_tuples(
                [
                    ("syn_hh_01", "2009-10", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_02", "2009-10", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_01", "2013-14", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_01", "2017-18", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_02", "2017-18", "syn_ea_01", "Maize", "purchased"),
                ],
                names=["i", "t", "v", "j", "s"],
            ),
        )

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = _SynCountry()._add_market_index(food, column="Region", table="food_expenditures")

        assert "market_fallback" not in out.attrs
        assert not any(issubclass(w.category, MarketFallbackWarning) for w in caught)
        assert any(issubclass(w.category, NullIndexKeyWarning) for w in caught)

        by_key = {
            (i, t): m
            for i, t, m, _j, _s in out.index.tolist()
        }
        # 2009-10: syn_hh_01 from sample, syn_hh_02 from cluster_features fallback
        assert by_key[("syn_hh_01", "2009-10")] == "Ashanti Region"
        assert by_key[("syn_hh_02", "2009-10")] == "Ashanti Region"
        # 2013-14: no geography -> honestly NA (never fabricated 'SynGhana')
        assert pd.isna(by_key[("syn_hh_01", "2013-14")])
        # 2017-18: mover syn_hh_02 keeps Greater Accra rather than origin EA Ashanti
        assert by_key[("syn_hh_01", "2017-18")] == "Ashanti Region"
        assert by_key[("syn_hh_02", "2017-18")] == "Greater Accra Region"

    def test_synthetic_market_district_sample_only_and_nonexistent_raises(self):
        """sample-declared District absent from cluster_features works multi-wave;
        undeclared market='NonExistentCol' still raises KeyError."""

        class _SynCountry(Country):
            def __init__(self):
                self.name = "SynGhana"

            @property
            def waves(self):
                return ["2009-10", "2013-14", "2017-18"]

            @property
            def data_scheme(self):
                return ["sample", "cluster_features", "food_acquired"]

            def sample(self, waves=None):
                idx = pd.MultiIndex.from_tuples(
                    [
                        ("syn_hh_01", "2009-10"),
                        ("syn_hh_01", "2013-14"),
                        ("syn_hh_01", "2017-18"),
                        ("syn_hh_02", "2017-18"),
                    ],
                    names=["i", "t"],
                )
                return pd.DataFrame(
                    {
                        "v": ["syn_ea_01", "syn_ea_01", "syn_ea_01", "syn_ea_01"],
                        "Region": ["Ashanti Region", pd.NA, "Ashanti Region", "Greater Accra Region"],
                        "District": [pd.NA, pd.NA, "Kumasi Metro", "Accra Metro"],
                    },
                    index=idx,
                )

            def _market_lookup(self, column: str = "Region"):
                if column != "Region":
                    raise KeyError(
                        f"'{column}' not in cluster_features columns. Available: ['Region', 'Rural']"
                    )
                return pd.DataFrame(
                    {"t": ["2009-10"], "v": ["syn_ea_01"], "m": ["Ashanti Region"]}
                )

        food = pd.DataFrame(
            {"Expenditure": [10.0, 30.0, 40.0, 50.0]},
            index=pd.MultiIndex.from_tuples(
                [
                    ("syn_hh_01", "2009-10", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_01", "2013-14", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_01", "2017-18", "syn_ea_01", "Maize", "purchased"),
                    ("syn_hh_02", "2017-18", "syn_ea_01", "Maize", "purchased"),
                ],
                names=["i", "t", "v", "j", "s"],
            ),
        )

        country = _SynCountry()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out_all = country._add_market_index(
                food, column="District", table="food_expenditures"
            )

        assert "market_fallback" not in out_all.attrs
        assert not any(issubclass(w.category, MarketFallbackWarning) for w in caught)
        assert any(issubclass(w.category, NullIndexKeyWarning) for w in caught)
        by_key = {(i, t): m for i, t, m, _j, _s in out_all.index.tolist()}
        assert pd.isna(by_key[("syn_hh_01", "2009-10")])
        assert pd.isna(by_key[("syn_hh_01", "2013-14")])
        assert by_key[("syn_hh_01", "2017-18")] == "Kumasi Metro"
        assert by_key[("syn_hh_02", "2017-18")] == "Accra Metro"

        # Single-wave slice where sample['District'] is NA still keeps m = NA
        # without KeyError or fabricated national market.
        food_09 = food.xs("2009-10", level="t", drop_level=False)
        with warnings.catch_warnings(record=True) as caught_09:
            warnings.simplefilter("always")
            out_09 = country._add_market_index(
                food_09, column="District", table="food_expenditures"
            )
        assert "market_fallback" not in out_09.attrs
        assert not any(issubclass(w.category, MarketFallbackWarning) for w in caught_09)
        assert any(issubclass(w.category, NullIndexKeyWarning) for w in caught_09)
        assert out_09.index.get_level_values("m").isna().all()

        # Undeclared column (neither in sample() nor in cluster_features) still raises KeyError.
        with pytest.raises(KeyError, match="NonExistentCol"):
            country._add_market_index(
                food, column="NonExistentCol", table="food_expenditures"
            )


# ---------------------------------------------------------------------------
# Tier 2: Held-data GhanaSPS verification (loaded ONCE via module fixtures)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ghanasps_country():
    return ll.Country("GhanaSPS")


@pytest.fixture(scope="module")
def ghanasps_cluster_features(ghanasps_country):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        cf_all = ghanasps_country.cluster_features()
        cf_09 = ghanasps_country.cluster_features(waves=["2009-10"])
        cf_13 = ghanasps_country.cluster_features(waves=["2013-14"])
        cf_17 = ghanasps_country.cluster_features(waves=["2017-18"])
        feat_cf = ll.Feature("cluster_features")(["GhanaSPS"])
    return {
        "all": cf_all,
        "2009-10": cf_09,
        "2013-14": cf_13,
        "2017-18": cf_17,
        "feature": feat_cf,
        "warnings": caught,
    }


@pytest.fixture(scope="module")
def ghanasps_sample(ghanasps_country):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        s_all = ghanasps_country.sample()
        s_09 = ghanasps_country.sample(waves=["2009-10"])
        s_13 = ghanasps_country.sample(waves=["2013-14"])
        s_17 = ghanasps_country.sample(waves=["2017-18"])
    with warnings.catch_warnings(record=True) as caught_dist:
        warnings.simplefilter("always")
        s_dist_all = ghanasps_country.sample(market="District")
        feat_s_dist = ll.Feature("sample")(["GhanaSPS"], market="District")
    return {
        "all": s_all,
        "2009-10": s_09,
        "2013-14": s_13,
        "2017-18": s_17,
        "warnings": caught,
        "dist_all": s_dist_all,
        "feat_dist": feat_s_dist,
        "dist_warnings": caught_dist,
    }


@pytest.fixture(scope="module")
def ghanasps_derived(ghanasps_country):
    with warnings.catch_warnings(record=True) as w_fe:
        warnings.simplefilter("always")
        fe_reg = ghanasps_country.food_expenditures(market="Region")
    with warnings.catch_warnings(record=True) as w_fe_dist_all:
        warnings.simplefilter("always")
        fe_dist_all = ghanasps_country.food_expenditures(market="District")
    with warnings.catch_warnings(record=True) as w_fe_dist:
        warnings.simplefilter("always")
        fe_dist17 = ghanasps_country.food_expenditures(waves=["2017-18"], market="District")
    with warnings.catch_warnings(record=True) as w_fp:
        warnings.simplefilter("always")
        fp_reg = ghanasps_country.food_prices(market="Region", units="unitvalue")
    with warnings.catch_warnings(record=True) as w_hc:
        warnings.simplefilter("always")
        hc = ghanasps_country.household_characteristics()
        hc_reg = ghanasps_country.household_characteristics(market="Region")
    return {
        "fe_reg": fe_reg,
        "fe_reg_warnings": w_fe,
        "fe_dist_all": fe_dist_all,
        "fe_dist_all_warnings": w_fe_dist_all,
        "fe_dist17": fe_dist17,
        "fe_dist17_warnings": w_fe_dist,
        "fp_reg": fp_reg,
        "fp_reg_warnings": w_fp,
        "hc": hc,
        "hc_reg": hc_reg,
        "hc_warnings": w_hc,
    }


@pytest.mark.requires_s3
class TestGH140HeldGhanaSPS:
    def test_cluster_features_2009_10_counts_vocab_and_sanity(
        self, ghanasps_cluster_features, ghanasps_sample
    ):
        cf = ghanasps_cluster_features["all"]
        cf09 = ghanasps_cluster_features["2009-10"]
        cf13 = ghanasps_cluster_features["2013-14"]
        cf17 = ghanasps_cluster_features["2017-18"]

        assert list(cf.index.names) == ["t", "v"]
        assert cf.index.is_unique
        assert len(cf) == 334
        assert cf.index.get_level_values("t").unique().tolist() == ["2009-10"]
        assert list(cf.columns) == ["Region", "Rural"]
        assert cf["Region"].notna().all() and cf["Rural"].notna().all()
        assert cf["Region"].value_counts().to_dict() == EXPECTED_2009_EA_REGION_COUNTS
        assert cf["Rural"].value_counts().to_dict() == {"Rural": 200, "Urban": 134}

        # Exact 1:1 3-digit zero-padded cluster-id parity with 2009-10 sample().v
        s09 = ghanasps_sample["2009-10"]
        assert set(cf.index.get_level_values("v")) == set(s09["v"].unique())

        # Single-wave behavior: 2009-10 matches all-waves; 2013-14 & 2017-18 empty
        assert cf09.equals(cf)
        assert len(cf13) == 0
        assert len(cf17) == 0

        # Zero grain-collapse or null-read warnings on cluster_features
        assert null_read_reports(country="GhanaSPS", table="cluster_features") == []
        assert not any(
            type(w.message).__name__ == "GrainCollapseWarning"
            for w in ghanasps_cluster_features["warnings"]
        )

        report = is_this_feature_sane(cf, country="GhanaSPS", feature="cluster_features")
        assert report.ok, [(c.name, c.status, c.message) for c in report.checks if c.status == "fail"]

    def test_feature_cluster_features_ghanasps(self, ghanasps_cluster_features):
        feat_cf = ghanasps_cluster_features["feature"]
        cf = ghanasps_cluster_features["all"]
        assert list(feat_cf.index.names) == ["country", "t", "v"]
        assert len(feat_cf) == 334
        assert feat_cf.xs("GhanaSPS", level="country").equals(cf)

    def test_sample_household_geography_cross_wave_parity_and_site_b(self, ghanasps_sample):
        s_all = ghanasps_sample["all"]
        s09 = ghanasps_sample["2009-10"]
        s13 = ghanasps_sample["2013-14"]
        s17 = ghanasps_sample["2017-18"]

        assert len(s_all) == 5009 + 4774 + 5669
        assert len(s09) == 5009 and len(s13) == 4774 and len(s17) == 5669

        # 10-region cross-wave spelling parity (2009-10 == 2017-18)
        assert set(s09["Region"].dropna().unique()) == EXPECTED_REGIONS
        assert set(s17["Region"].dropna().unique()) == EXPECTED_REGIONS
        assert s09["Region"].notna().all()
        assert s17["Region"].notna().all()

        # 2013-14 has Region column present (PR #2501 required column) and 100% NA
        assert "Region" in s13.columns
        assert s13["Region"].isna().all()

        # 2017-18 District: 5,669 non-null, 207 distinct district names
        assert s17["District"].notna().all()
        assert s17["District"].nunique() == 207

        # Confirm 215/334 EAs carry >1 Region in 2017-18 (why HH grain is required)
        assert s17.groupby("v", observed=True)["Region"].nunique().gt(1).sum() == 215
        assert s17.groupby("v", observed=True)["District"].nunique().gt(1).sum() == 301

        # absent_columns.yml suppresses Site B for Region; optional suppresses District
        nr_cols = {r["column"] for r in null_read_reports(country="GhanaSPS", table="sample")}
        assert "Region" not in nr_cols
        assert "District" not in nr_cols

        report = is_this_feature_sane(s_all, country="GhanaSPS", feature="sample")
        assert report.ok, [(c.name, c.status, c.message) for c in report.checks if c.status == "fail"]

    def test_food_expenditures_and_prices_market_region_and_district(
        self, ghanasps_derived, ghanasps_sample
    ):
        fe = ghanasps_derived["fe_reg"]
        fp = ghanasps_derived["fp_reg"]
        fe_dist17 = ghanasps_derived["fe_dist17"]

        for df, caught in (
            (fe, ghanasps_derived["fe_reg_warnings"]),
            (fp, ghanasps_derived["fp_reg_warnings"]),
            (fe_dist17, ghanasps_derived["fe_dist17_warnings"]),
        ):
            assert "market_fallback" not in df.attrs
            assert not any(issubclass(w.category, MarketFallbackWarning) for w in caught)

        # food_expenditures(market='Region')
        fe09_m = fe.xs("2009-10", level="t").index.get_level_values("m")
        fe13_m = fe.xs("2013-14", level="t").index.get_level_values("m")
        fe17 = fe.xs("2017-18", level="t")
        fe17_m = fe17.index.get_level_values("m")

        assert len(fe09_m) == 96513 and fe09_m.notna().sum() == 96008 and fe09_m.isna().sum() == 505
        assert set(fe09_m.dropna().unique()) == EXPECTED_REGIONS
        assert len(fe13_m) == 104543 and fe13_m.isna().all()
        assert len(fe17_m) == 117347 and fe17_m.notna().all()
        assert set(fe17_m.unique()) == EXPECTED_REGIONS

        # Verify 0 movers mislabelled in 2017-18: every HH's market m == sample.Region
        s17_reg = ghanasps_sample["2017-18"].xs("2017-18", level="t")["Region"]
        fe17_pairs = fe17.reset_index()[["i", "m"]].drop_duplicates().set_index("i")["m"]
        assert (fe17_pairs == s17_reg.reindex(fe17_pairs.index)).all()

        # food_prices(market='Region', units='unitvalue')
        fp09_m = fp.xs("2009-10", level="t").index.get_level_values("m")
        fp13_m = fp.xs("2013-14", level="t").index.get_level_values("m")
        fp17_m = fp.xs("2017-18", level="t").index.get_level_values("m")

        assert len(fp09_m) == 113722 and fp09_m.notna().sum() == 113072
        assert set(fp09_m.dropna().unique()) == EXPECTED_REGIONS
        assert len(fp13_m) == 135620 and fp13_m.isna().all()
        assert len(fp17_m) == 138098 and fp17_m.notna().all()
        assert set(fp17_m.unique()) == EXPECTED_REGIONS

        # food_expenditures(waves=['2017-18'], market='District') and all-wave market='District'
        d17_m = fe_dist17.xs("2017-18", level="t").index.get_level_values("m")
        assert len(d17_m) == 117347 and d17_m.notna().all() and d17_m.nunique() == 207

        fe_dist_all = ghanasps_derived["fe_dist_all"]
        assert "market_fallback" not in fe_dist_all.attrs
        assert not any(
            issubclass(w.category, MarketFallbackWarning)
            for w in ghanasps_derived["fe_dist_all_warnings"]
        )
        assert any(
            issubclass(w.category, NullIndexKeyWarning)
            for w in ghanasps_derived["fe_dist_all_warnings"]
        )
        assert fe_dist_all.xs("2009-10", level="t").index.get_level_values("m").isna().all()
        assert fe_dist_all.xs("2013-14", level="t").index.get_level_values("m").isna().all()
        d_all_17 = fe_dist_all.xs("2017-18", level="t").index.get_level_values("m")
        assert len(d_all_17) == 117347 and d_all_17.notna().all() and d_all_17.nunique() == 207

    def test_all_wave_sample_and_feature_market_district_and_nonexistent_raises(
        self, ghanasps_country, ghanasps_sample
    ):
        s_dist = ghanasps_sample["dist_all"]
        feat_dist = ghanasps_sample["feat_dist"]
        s17 = ghanasps_sample["2017-18"]

        assert "market_fallback" not in s_dist.attrs
        assert not any(
            issubclass(w.category, MarketFallbackWarning)
            for w in ghanasps_sample["dist_warnings"]
        )
        assert any(
            issubclass(w.category, NullIndexKeyWarning)
            for w in ghanasps_sample["dist_warnings"]
        )

        assert len(s_dist) == 5009 + 4774 + 5669
        assert s_dist.xs("2009-10", level="t").index.get_level_values("m").isna().all()
        assert s_dist.xs("2013-14", level="t").index.get_level_values("m").isna().all()
        s_dist_17 = s_dist.xs("2017-18", level="t")
        m17 = s_dist_17.index.get_level_values("m")
        assert len(m17) == 5669 and m17.notna().all() and m17.nunique() == 207
        s17_expected = s17.xs("2017-18", level="t")["District"]
        s17_served = s_dist_17.reset_index().set_index("i")["m"]
        assert (s17_served == s17_expected.reindex(s17_served.index)).all()

        # Feature('sample')(['GhanaSPS'], market='District') succeeds across all waves
        assert len(feat_dist) == 5009 + 4774 + 5669
        feat_gsps = feat_dist.xs("GhanaSPS", level="country")
        assert feat_gsps.xs("2009-10", level="t").index.get_level_values("m").isna().all()
        assert feat_gsps.xs("2013-14", level="t").index.get_level_values("m").isna().all()
        feat_m17 = feat_gsps.xs("2017-18", level="t").index.get_level_values("m")
        assert len(feat_m17) == 5669 and feat_m17.notna().all() and feat_m17.nunique() == 207

        # Undeclared market column still raises KeyError
        with pytest.raises(KeyError, match="NonExistentCol"):
            ghanasps_country.sample(market="NonExistentCol")

    def test_household_characteristics_with_and_without_market_region(self, ghanasps_derived):
        hc = ghanasps_derived["hc"]
        hc_reg = ghanasps_derived["hc_reg"]

        assert len(hc) == 5007 + 4762 + 5661
        assert len(hc_reg) == len(hc)
        assert "market_fallback" not in hc_reg.attrs
        assert not any(
            issubclass(w.category, MarketFallbackWarning)
            for w in ghanasps_derived["hc_warnings"]
        )

        m09 = hc_reg.xs("2009-10", level="t").index.get_level_values("m")
        m13 = hc_reg.xs("2013-14", level="t").index.get_level_values("m")
        m17 = hc_reg.xs("2017-18", level="t").index.get_level_values("m")

        assert len(m09) == 5007 and m09.notna().all() and set(m09.unique()) == EXPECTED_REGIONS
        assert len(m13) == 4762 and m13.isna().all()
        assert len(m17) == 5661 and m17.notna().all() and set(m17.unique()) == EXPECTED_REGIONS
