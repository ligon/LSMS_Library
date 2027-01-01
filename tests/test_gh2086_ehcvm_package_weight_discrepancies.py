"""Regression tests for GH #2086: per-(product, unit, size) stated-mass vs NSU weight audit.

Two tiers:
- Fast offline synthetic unit tests (no ``requires_s3``): verify both directions
  of multiplicative discrepancy (``> 2x`` and ``< 0.5x``), the package-wide
  median agreement control (a package-wide screen misses a product outlier),
  relative-difference sensitivity (``rel_tolerance=0.20``), latest-year
  selection, dictionary agreement/disagreement, input validation, and zero
  build-path closure coupling.
- ``@pytest.mark.requires_s3`` integration tests: reproduce and pin the Burkina
  Faso and Niger empirical discrepancies from GH #2086 and verify that served
  ``food_acquired`` consumption kilograms and missing bills remain unchanged.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as build_registry
from lsms_library import ehcvm
from lsms_library._ehcvm_package_audit import (
    audit_country_purchase_package_weights,
    audit_nsu_stated_package_weights,
)


def _nsu_df(rows, *, with_year: bool = False) -> pd.DataFrame:
    cols = ["p", "u", "z", "w"] + (["y"] if with_year else [])
    return pd.DataFrame(rows, columns=cols)


class TestAuditNsuStatedPackageWeights:
    """Fast offline unit tests for ``audit_nsu_stated_package_weights``."""

    def test_flags_both_over_2x_and_under_half_stated_mass(self):
        table = _nsu_df([
            # Cell (139, 137, 0): stated 5 kg, median 25.0 kg -> 5.0x (over)
            (139, 137, 0, 5000.0),
            (139, 137, 0, 25000.0),
            (139, 137, 0, 25000.0),
            # Cell (114, 135, 0): stated 100 kg, median 42.509 kg -> 0.425x (under)
            (114, 135, 0, 30000.0),
            (114, 135, 0, 42509.0),
            (114, 135, 0, 60000.0),
            # Control cell (10, 137, 0): stated 5 kg, median 5.0 kg -> 1.0x (ok)
            (10, 137, 0, 5000.0),
            # Exact boundary cells: 2.0x and 0.5x are NOT strictly beyond 2.0x
            (20, 137, 0, 10000.0),
            (21, 135, 0, 50000.0),
        ])
        nsu_labels = {137: "Sac (5 Kg)", 135: "Sac (100 Kg)"}
        lp_labels = {137: "Sac (5kg)", 135: "135. Sac (100 Kg)"}

        got = audit_nsu_stated_package_weights(
            table,
            product="p",
            unit="u",
            size="z",
            weight="w",
            nsu_unit_labels=nsu_labels,
            purchase_unit_labels=lp_labels,
            factor_tolerance=ehcvm.STATED_LABEL_TOLERANCE,
        )

        over = got.loc[(139, 137, 0)]
        assert over["nsu_kg"] == pytest.approx(25.0)
        assert over["stated_kg"] == pytest.approx(5.0)
        assert over["ratio"] == pytest.approx(5.0)
        assert over["direction"] == "over"
        assert over["nsu_rows"] == 3
        assert over["dictionary_status"] == "both_agree"
        assert bool(over["exceeds_factor_tolerance"]) is True

        under = got.loc[(114, 135, 0)]
        assert under["nsu_kg"] == pytest.approx(42.509)
        assert under["stated_kg"] == pytest.approx(100.0)
        assert under["ratio"] == pytest.approx(0.42509)
        assert under["direction"] == "under"
        assert under["nsu_rows"] == 3
        assert under["dictionary_status"] == "both_agree"
        assert bool(under["exceeds_factor_tolerance"]) is True

        assert bool(got.loc[(10, 137, 0), "exceeds_factor_tolerance"]) is False
        assert got.loc[(10, 137, 0), "direction"] == "equal"
        # Strict inequality matches ehcvm._report_overruled_labels (> tol or < 1/tol)
        assert bool(got.loc[(20, 137, 0), "exceeds_factor_tolerance"]) is False
        assert bool(got.loc[(21, 135, 0), "exceeds_factor_tolerance"]) is False

    def test_package_wide_median_agreement_control_catches_product_cell(self):
        """A package-wide screen over (unit, size) sees 5.0 kg and misses (139, 137, 0)."""
        rows = [
            (1, 137, 0, 5000.0),
            (2, 137, 0, 5000.0),
            (3, 137, 0, 5000.0),
            (4, 137, 0, 5000.0),
            (5, 137, 0, 5000.0),
            # Product 139 outlier: 25.0 kg in a 5 kg sack
            (139, 137, 0, 5000.0),
            (139, 137, 0, 25000.0),
            (139, 137, 0, 25000.0),
        ]
        got = audit_nsu_stated_package_weights(
            _nsu_df(rows),
            product="p",
            unit="u",
            size="z",
            weight="w",
            nsu_unit_labels={137: "Sac (5 Kg)"},
            purchase_unit_labels={137: "Sac (5kg)"},
        )

        # Package-wide median across the 6 product cells is 5.0 kg -> 1.0x (unflagged)
        outlier = got.loc[(139, 137, 0)]
        assert outlier["package_product_cells"] == 6
        assert outlier["package_median_kg"] == pytest.approx(5.0)
        assert outlier["package_ratio"] == pytest.approx(1.0)
        assert bool(outlier["package_exceeds_factor_tolerance"]) is False
        # Per-(product, unit, size) check catches the 25.0 kg outlier
        assert outlier["nsu_kg"] == pytest.approx(25.0)
        assert bool(outlier["exceeds_factor_tolerance"]) is True
        # Other products remain unflagged
        for prod in (1, 2, 3, 4, 5):
            assert bool(got.loc[(prod, 137, 0), "exceeds_factor_tolerance"]) is False

    def test_relative_tolerance_sensitivity_20_percent(self):
        """20% sensitivity flags 15.4975 vs 25 and 37.5 vs 50 while 2.0x leaves them unflagged."""
        rows = [
            (12, 136, 0, 15497.5),
            (1, 138, 0, 25000.0),
            (1, 138, 0, 50000.0),
            (99, 136, 0, 22000.0),  # 12% off: unflagged at 20%
        ]
        labels = {136: "Sac (25 Kg)", 138: "Sac (50 Kg)"}

        without_rel = audit_nsu_stated_package_weights(
            _nsu_df(rows),
            product="p",
            unit="u",
            size="z",
            weight="w",
            nsu_unit_labels=labels,
            purchase_unit_labels=labels,
            factor_tolerance=2.0,
            rel_tolerance=None,
        )
        assert without_rel["exceeds_rel_tolerance"].isna().all()
        assert (~without_rel["exceeds_factor_tolerance"]).all()

        with_rel = audit_nsu_stated_package_weights(
            _nsu_df(rows),
            product="p",
            unit="u",
            size="z",
            weight="w",
            nsu_unit_labels=labels,
            purchase_unit_labels=labels,
            factor_tolerance=2.0,
            rel_tolerance=0.20,
        )
        for key, want_rel in [((12, 136, 0), 0.3801), ((1, 138, 0), 0.25)]:
            row = with_rel.loc[key]
            assert row["rel_diff"] == pytest.approx(want_rel)
            assert bool(row["exceeds_factor_tolerance"]) is False
            assert bool(row["exceeds_rel_tolerance"]) is True

        ctrl = with_rel.loc[(99, 136, 0)]
        assert ctrl["rel_diff"] == pytest.approx(0.12)
        assert bool(ctrl["exceeds_factor_tolerance"]) is False
        assert bool(ctrl["exceeds_rel_tolerance"]) is False

    def test_latest_year_selection_and_nonpositive_filter(self):
        rows = [
            # Key (114, 135, 0): 2018 only (with an invalid 0 row excluded)
            (114, 135, 0, 0.0, 2018),
            (114, 135, 0, 40000.0, 2018),
            (114, 135, 0, 45000.0, 2018),
            # Key (2, 135, 0): both 2018 (bad 10 kg) and 2021 (good 100 kg) -> 2021 wins
            (2, 135, 0, 10000.0, 2018),
            (2, 135, 0, 100000.0, 2021),
        ]
        got = audit_nsu_stated_package_weights(
            _nsu_df(rows, with_year=True),
            product="p",
            unit="u",
            size="z",
            weight="w",
            year="y",
            nsu_unit_labels={135: "Sac (100 Kg)"},
            purchase_unit_labels={135: "Sac (100 Kg)"},
        )
        assert got.loc[(114, 135, 0), "nsu_kg"] == pytest.approx(42.5)
        assert got.loc[(114, 135, 0), "nsu_rows"] == 2
        assert got.loc[(114, 135, 0), "nsu_year"] == 2018
        assert bool(got.loc[(114, 135, 0), "exceeds_factor_tolerance"]) is True

        assert got.loc[(2, 135, 0), "nsu_kg"] == pytest.approx(100.0)
        assert got.loc[(2, 135, 0), "nsu_rows"] == 1
        assert got.loc[(2, 135, 0), "nsu_year"] == 2021
        assert bool(got.loc[(2, 135, 0), "exceeds_factor_tolerance"]) is False

    def test_records_dictionary_disagreement_and_single_dictionary_cases(self):
        table = _nsu_df([
            (1, 137, 0, 5000.0),   # NSU says 5 kg, purchase says 25 kg -> disagree & flags!
            (2, 136, 0, 25000.0),  # NSU only
            (3, 138, 0, 50000.0),  # purchase only
            (4, 143, 0, 250.0),    # neither states a mass
        ])
        got = audit_nsu_stated_package_weights(
            table,
            product="p",
            unit="u",
            size="z",
            weight="w",
            nsu_unit_labels={137: "Sac (5 Kg)", 136: "Sac (25 Kg)", 143: "Tas"},
            purchase_unit_labels={137: "Sac (25 Kg)", 138: "Sac (50 Kg)", 143: "Tas"},
            only_stated=False,
        )
        assert got.loc[(1, 137, 0), "dictionary_status"] == "both_disagree"
        assert bool(got.loc[(1, 137, 0), "dictionary_disagreement"]) is True
        # nsu_ratio=1.0, purchase_ratio=0.2 (< 0.5) -> flagged because purchase dictionary disagrees > 2x
        assert bool(got.loc[(1, 137, 0), "exceeds_factor_tolerance"]) is True
        assert got.loc[(2, 136, 0), "dictionary_status"] == "nsu_only"
        assert got.loc[(3, 138, 0), "dictionary_status"] == "purchase_only"
        assert got.loc[(4, 143, 0), "dictionary_status"] == "neither"
        assert pd.isna(got.loc[(4, 143, 0), "exceeds_factor_tolerance"])

    def test_validation_errors(self):
        table = _nsu_df([(1, 137, 0, 5000.0)])
        with pytest.raises(ValueError, match="factor_tolerance"):
            audit_nsu_stated_package_weights(
                table, product="p", unit="u", size="z", weight="w", factor_tolerance=1.0
            )
        with pytest.raises(ValueError, match="rel_tolerance"):
            audit_nsu_stated_package_weights(
                table, product="p", unit="u", size="z", weight="w", rel_tolerance=0.0
            )
        with pytest.raises(ValueError, match="no EHCVM unit-weight table"):
            audit_country_purchase_package_weights("Togo")

    def test_audit_module_never_enters_build_fingerprint_closures(self):
        """Keeping this module out of build closures guarantees zero cache-hash movement."""
        for fn in (ehcvm.food_acquired_ehcvm, ehcvm.food_acquired_with_unit_weights):
            names = {p.split("=", 1)[0] for p in build_registry._closure_parts(fn, set())}
            assert not {n for n in names if "_ehcvm_package_audit" in n}, names


@pytest.mark.requires_s3
class TestEmpiricalBurkinaFasoAndNiger:
    """Empirical GH #2086 pins on held Burkina Faso and Niger EHCVM waves."""

    # nightly: table from _ehcvm_package_audit against literals; the module is in no build closure
    # (test_audit_module_never_enters_build_fingerprint_closures) and its rules are tested per
    # pull request in TestAuditNsuStatedPackageWeights.
    # test_served_consumption_and_missing_bills_preserved, the check on served rows, stays.
    @pytest.mark.nightly
    def test_burkina_faso_2x_and_20pct_discrepancies(self):
        summary = audit_country_purchase_package_weights(
            "Burkina_Faso", waves=["2018-19", "2021-22"], rel_tolerance=0.20
        )
        by_comp = audit_country_purchase_package_weights(
            "Burkina_Faso", waves=["2018-19", "2021-22"], rel_tolerance=0.20, by_component=True
        )

        # 1. > 2x cell with latest-purchase exposure: (139, 137, 0) Sel, Sac (5 Kg) vs 25.0 kg
        sel = summary.loc[(139, 137, 0)]
        assert sel["stated_kg"] == pytest.approx(5.0)
        assert sel["nsu_kg"] == pytest.approx(25.0)
        assert sel["nsu_rows"] == 3
        assert sel["ratio"] == pytest.approx(5.0)
        assert sel["direction"] == "over"
        assert sel["dictionary_status"] == "both_agree"
        assert sel["package_median_kg"] == pytest.approx(5.0)
        assert bool(sel["exceeds_factor_tolerance"]) is True
        assert bool(sel["package_exceeds_factor_tolerance"]) is False
        assert sel["consumption_rows"] == 0
        assert sel["purchase_rows_all"] == 5
        assert sel["purchase_rows_unmatched"] == 5
        assert sel["purchase_rows_two_lot_convertible"] == 5

        # Component split: 0 in 2018-19, 2 in 2021-22 Panel, 3 in 2021-22 Cross_Section
        assert by_comp.loc[("2018-19", "", 139, 137, 0), "purchase_rows_unmatched"] == 0
        assert by_comp.loc[("2021-22", "Panel", 139, 137, 0), "purchase_rows_unmatched"] == 2
        assert by_comp.loc[("2021-22", "Cross_Section", 139, 137, 0), "purchase_rows_unmatched"] == 3
        assert by_comp.loc[("2021-22", "Panel", 139, 137, 0), "consumption_rows"] == 0
        assert by_comp.loc[("2021-22", "Cross_Section", 139, 137, 0), "consumption_rows"] == 0

        # Confirm (139, 137, 0) is the ONLY > 2x cell in Burkina Faso with purchase exposure
        over_2x_exposed = summary[
            summary["exceeds_factor_tolerance"].fillna(False)
            & (summary["purchase_rows_unmatched"] > 0)
        ]
        assert list(over_2x_exposed.index) == [(139, 137, 0)]

        # 2. > 20% sensitivity cells passing 2.0x with latest-purchase exposure
        farine = summary.loc[(12, 136, 0)]
        assert farine["stated_kg"] == pytest.approx(25.0)
        assert farine["nsu_kg"] == pytest.approx(15.4975)
        assert farine["nsu_rows"] == 26
        assert farine["package_median_kg"] == pytest.approx(25.0)
        assert bool(farine["exceeds_factor_tolerance"]) is False
        assert bool(farine["exceeds_rel_tolerance"]) is True
        assert farine["purchase_rows_unmatched"] == 34
        assert farine["purchase_rows_two_lot_convertible"] == 34
        assert by_comp.loc[("2018-19", "", 12, 136, 0), "purchase_rows_unmatched"] == 9
        assert (
            by_comp.loc[("2021-22", "Panel", 12, 136, 0), "purchase_rows_unmatched"]
            + by_comp.loc[("2021-22", "Cross_Section", 12, 136, 0), "purchase_rows_unmatched"]
            == 25
        )

        riz = summary.loc[(1, 138, 0)]
        assert riz["stated_kg"] == pytest.approx(50.0)
        assert riz["nsu_kg"] == pytest.approx(37.5)
        assert riz["nsu_rows"] == 2
        assert riz["package_median_kg"] == pytest.approx(50.0)
        assert bool(riz["exceeds_factor_tolerance"]) is False
        assert bool(riz["exceeds_rel_tolerance"]) is True
        assert riz["purchase_rows_unmatched"] == 25
        assert riz["purchase_rows_two_lot_convertible"] == 22
        assert by_comp.loc[("2018-19", "", 1, 138, 0), "purchase_rows_two_lot_convertible"] == 0
        assert (
            by_comp.loc[("2021-22", "Panel", 1, 138, 0), "purchase_rows_two_lot_convertible"]
            + by_comp.loc[("2021-22", "Cross_Section", 1, 138, 0), "purchase_rows_two_lot_convertible"]
            == 22
        )

        sens_exposed = summary[
            (~summary["exceeds_factor_tolerance"].fillna(False))
            & summary["exceeds_rel_tolerance"].fillna(False)
            & (summary["purchase_rows_two_lot_convertible"] > 0)
        ]
        assert sorted(sens_exposed.index.tolist()) == [(1, 138, 0), (12, 136, 0)]
        assert int(sens_exposed["purchase_rows_two_lot_convertible"].sum()) == 56

    # nightly: as the Burkina Faso test above: audit table against literals; the served-rows test
    # stays.
    @pytest.mark.nightly
    def test_niger_2x_discrepancy(self):
        summary = audit_country_purchase_package_weights(
            "Niger", waves=["2018-19", "2021-22"], rel_tolerance=0.20
        )
        by_comp = audit_country_purchase_package_weights(
            "Niger", waves=["2018-19", "2021-22"], rel_tolerance=0.20, by_component=True
        )

        arach = summary.loc[(114, 135, 0)]
        assert arach["stated_kg"] == pytest.approx(100.0)
        assert arach["nsu_kg"] == pytest.approx(42.50944444444445, rel=1e-5)
        assert arach["nsu_rows"] == 13
        assert arach["nsu_year"] == 2018
        assert arach["direction"] == "under"
        assert arach["dictionary_status"] == "both_agree"
        assert arach["package_median_kg"] == pytest.approx(95.39319444444445, rel=1e-4)
        assert bool(arach["exceeds_factor_tolerance"]) is True
        assert bool(arach["package_exceeds_factor_tolerance"]) is False
        assert arach["consumption_rows"] == 0
        assert arach["purchase_rows_all"] == 1
        assert arach["purchase_rows_unmatched"] == 1
        assert arach["purchase_rows_two_lot_convertible"] == 1

        assert by_comp.loc[("2018-19", "", 114, 135, 0), "purchase_rows_unmatched"] == 1
        assert by_comp.loc[("2021-22", "", 114, 135, 0), "purchase_rows_unmatched"] == 0
        assert by_comp.loc[("2018-19", "", 114, 135, 0), "consumption_rows"] == 0
        assert by_comp.loc[("2021-22", "", 114, 135, 0), "consumption_rows"] == 0

        over_2x_exposed = summary[
            summary["exceeds_factor_tolerance"].fillna(False)
            & (summary["purchase_rows_unmatched"] > 0)
        ]
        assert list(over_2x_exposed.index) == [(114, 135, 0)]

    def test_served_consumption_and_missing_bills_preserved(self):
        """GH #2086: preserve reported consumption kg and missing bills on all 6 exposed lines."""
        import lsms_library as ll

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            bf_fa = ll.Country("Burkina_Faso").food_acquired(waves=["2021-22"]).reset_index()
            ner_fa = ll.Country("Niger").food_acquired(waves=["2018-19"]).reset_index()

        bf_ids = {"364086", "368037", "CS_1000031", "CS_1000103", "CS_1135069"}
        bf_rows = bf_fa[
            bf_fa["i"].astype(str).isin(bf_ids)
            & bf_fa["j"].astype(str).eq("Sel")
            & bf_fa["s"].astype(str).eq("purchased")
        ]
        assert len(bf_rows) == 5
        assert bf_rows["Expenditure"].isna().all()
        assert bf_rows["Quantity_kg"].notna().all()
        assert (bf_rows["Quantity_kg"] > 0).all()
        # Consumption unit is Sachet (Petit/Moyen), never the discrepant 25 kg sack
        assert bf_rows["u"].astype(str).str.startswith("Sachet (").all()

        ner_rows = ner_fa[
            ner_fa["i"].astype(str).eq("E_113006")
            & ner_fa["j"].astype(str).str.contains("Arachides", case=False, na=False)
            & ner_fa["s"].astype(str).eq("purchased")
        ]
        assert len(ner_rows) == 1
        assert ner_rows["Expenditure"].isna().all()
        assert ner_rows["Quantity_kg"].iloc[0] == pytest.approx(1.0113333333333334, rel=1e-5)
        assert ner_rows["u"].iloc[0] == "Tiya (Entier)"
