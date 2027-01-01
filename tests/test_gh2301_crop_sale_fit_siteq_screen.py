"""GH #2301: Site Q crop-sale screen prototype and fit sensitivity.

Invented frames compare the prototype with ``quantity_audit`` and exercise the
harvest-unit fallback, country separation and the fit comparison.  ``requires_s3``
tests count flags and fit changes in Tanzania, Benin, Cote d'Ivoire and Togo.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _crop_sale_siteq_fit_audit as audit
from lsms_library import quantity_audit as qa
from lsms_library.country import Country
from lsms_library.metrology import Metrology
from lsms_library.metrology._fit_sales import SALE_DONOR_CLASSES
from lsms_library.transformations import PURCHASE_GAP_NON_DONOR_CLASSES


# ---------------------------------------------------------------------------
# Synthetic frame builders (offline)
# ---------------------------------------------------------------------------


def _make_sale_frame(
    *,
    n_kg: int = 35,
    n_sac: int = 35,
    extras: list[dict] | None = None,
    with_season: bool = True,
    with_condition: bool = True,
    drop_unit_sold_col: bool = False,
) -> pd.DataFrame:
    """Build a synthetic ``crop_production`` frame with >= 30-row cells."""
    rows: list[dict] = []
    # 35 normal Kg sales: qty 10..44 kg, price ~100/kg
    for k in range(n_kg):
        qty = float(10 + k)
        price = 100.0 * (1.0 + 0.005 * ((k % 5) - 2))
        rows.append(
            dict(
                t="2020-21",
                v="V1",
                i=f"HK{k:03d}",
                plot_id="P1",
                j="Maize",
                season="long rains",
                production_obs=f"obs_k_{k}",
                u="Kg",
                Quantity=qty * 1.2,
                Quantity_sold=qty,
                Value_sold=qty * price,
                Unit_sold="Kg",
                Condition_sold="dried",
            )
        )
    # 35 normal Sac sales: qty 2..5 sac, price ~5000/sac (50 kg equivalent)
    for k in range(n_sac):
        qty = float(2 + (k % 4))
        price = 5000.0 * (1.0 + 0.005 * ((k % 5) - 2))
        rows.append(
            dict(
                t="2020-21",
                v="V1",
                i=f"HS{k:03d}",
                plot_id="P1",
                j="Maize",
                season="long rains",
                production_obs=f"obs_s_{k}",
                u="Sac",
                Quantity=qty * 1.2,
                Quantity_sold=qty,
                Value_sold=qty * price,
                Unit_sold="Sac",
                Condition_sold="dried",
            )
        )
    if extras:
        rows.extend(extras)

    df = pd.DataFrame(rows)
    idx_cols = ["t", "v", "i", "plot_id", "j"]
    if with_season:
        idx_cols.append("season")
    else:
        df = df.drop(columns=["season"])
    idx_cols.append("production_obs")
    df = df.set_index(idx_cols)
    if not with_condition:
        df = df.drop(columns=["Condition_sold"])
    if drop_unit_sold_col:
        df = df.drop(columns=["Unit_sold"])
    for col in ("Quantity", "Quantity_sold", "Value_sold"):
        df[col] = df[col].astype("float64")
    for col in ("u", "Unit_sold", "Condition_sold"):
        if col in df.columns:
            df[col] = df[col].astype("string")
    return df


def _extra_row(
    obs: str,
    *,
    i: str,
    j: str = "Maize",
    season: str = "long rains",
    u: str | None = "Kg",
    qs: float = 20.0,
    vs: float = 2000.0,
    unit_sold: str | None = "Kg",
    cond: str | None = "dried",
    t: str = "2020-21",
    v: str = "V1",
) -> dict:
    return dict(
        t=t,
        v=v,
        i=i,
        plot_id="P1",
        j=j,
        season=season,
        production_obs=obs,
        u=u,
        Quantity=qs,
        Quantity_sold=qs,
        Value_sold=vs,
        Unit_sold=unit_sold,
        Condition_sold=cond,
    )


# ---------------------------------------------------------------------------
# Part A — Offline synthetic unit tests
# ---------------------------------------------------------------------------


class TestImplausibleCropSalesSynthetic:
    def test_exact_parity_with_audit_crop_sales_and_tail_overlap(self):
        """Strict mode matches quantity_audit._audit_crop_sales on all 4 cells."""
        extras = [
            # 1) Inflated qty, normal value -> QS_hi AND SP_lo (overlap!)
            _extra_row("slip_qs_hi_sp_lo", i="EX1", qs=50000.0, vs=2000.0),
            # 2) Inflated qty WITH proportional value -> QS_hi ONLY (normal price)
            _extra_row("large_normal_price", i="EX2", qs=50000.0, vs=5000000.0),
            # 3) Near-zero qty, normal value -> QS_lo AND SP_hi (overlap!)
            _extra_row("slip_qs_lo_sp_hi", i="EX3", qs=0.05, vs=2000.0),
            # 4) Normal qty, inflated value -> SP_hi ONLY
            _extra_row("slip_val_hi", i="EX4", qs=20.0, vs=5000000.0),
            # 5) Normal qty, deflated value -> SP_lo ONLY
            _extra_row("slip_val_lo", i="EX5", qs=20.0, vs=5.0),
            # 6) Different Condition_sold (thin cell <30) -> silent!
            _extra_row("thin_cond", i="EX6", qs=50000.0, vs=2000.0, cond="fresh"),
            # 7) Different season (thin cell <30) -> silent!
            _extra_row("thin_season", i="EX7", qs=50000.0, vs=2000.0, season="short rains"),
            # 8) Different crop in same (t, season, Unit_sold, Condition_sold) -> base rung!
            _extra_row("base_rung_crop", i="EX8", j="Beans", qs=50000.0, vs=2000.0),
        ]
        df = _make_sale_frame(extras=extras)
        before = df.copy(deep=True)

        bd = audit.crop_sale_siteq_breakdown(df, fallback_to_harvest_u=False)
        pd.testing.assert_frame_equal(df, before)  # non-mutation

        # Verify 100% positional parity with quantity_audit.audit_quantities
        for key, col, tail in (
            ("qs_high", "Quantity_sold", "high"),
            ("qs_low", "Quantity_sold", "low"),
            ("sp_high", "Sale_price", "high"),
            ("sp_low", "Sale_price", "low"),
        ):
            reps = qa.audit_quantities(
                df, col, country="Synthland", table="crop_production", tails=(tail,)
            )
            qa_mask = np.zeros(len(df), dtype=bool)
            for rep in reps:
                for off in rep["offenders"]:
                    qa_mask[off["row_position"]] = True
            assert np.array_equal(bd[key].to_numpy(), qa_mask), f"Mismatch on {key}"

        obs = df.index.get_level_values("production_obs")
        flagged_names = lambda col: set(obs[bd[col].to_numpy()])
        assert flagged_names("qs_high") == {
            "slip_qs_hi_sp_lo",
            "large_normal_price",
            "base_rung_crop",
        }
        assert flagged_names("qs_low") == {"slip_qs_lo_sp_hi"}
        assert flagged_names("sp_high") == {"slip_qs_lo_sp_hi", "slip_val_hi"}
        assert flagged_names("sp_low") == {
            "slip_qs_hi_sp_lo",
            "slip_val_lo",
            "base_rung_crop",
        }

        # Check summary overlap accounting
        summ = audit.summarize_siteq_sales(
            df, country="Synthland", fallback_to_harvest_u=False
        )
        assert summ["qa_parity_diffs"] == {
            "qs_high": 0, "qs_low": 0, "sp_high": 0, "sp_low": 0
        }
        ov = summ["overlaps"]
        assert ov["qs_high_and_sp_high"] == 0
        assert ov["qs_high_and_sp_low"] == 2
        assert ov["qs_low_and_sp_high"] == 1
        assert ov["qs_low_and_sp_low"] == 0
        assert ov["qs_any_and_sp_any"] == 3

    @pytest.mark.parametrize("label, normal", [
        # 20 'Kg' and 20 'Kg ' rows are two cells below the support floor, not one above it.
        ("Kg ", 20),
        # A currency label is a unit to quantity_audit.
        ("Value", 35),
    ])
    def test_strict_mode_reads_the_labels_quantity_audit_reads(self, label, normal):
        extras = [
            _extra_row(f"n{k}", i=f"N{k}", qs=10.0 + k, vs=1000.0, unit_sold=label)
            for k in range(normal)
        ]
        extras.append(_extra_row("large", i="BIG", qs=50000.0, vs=5000000.0, unit_sold=label))
        df = _make_sale_frame(n_kg=20, n_sac=0, extras=extras)
        reports = qa.audit_quantities(
            df, "Quantity_sold", country="Synthland", table="crop_production", tails=("high",)
        )
        named = np.zeros(len(df), dtype=bool)
        for report in reports:
            for offender in report["offenders"]:
                named[offender["row_position"]] = True
        assert named.sum() == (label == "Value")
        strict = audit.implausible_crop_sales(df, fallback_to_harvest_u=False)
        assert np.array_equal(strict.to_numpy(), named)

    def test_fallback_comparison_is_absent_without_the_fallback(self):
        df = _make_sale_frame()
        off = audit.summarize_siteq_sales(df, country="Synthland", fallback_to_harvest_u=False)
        on = audit.summarize_siteq_sales(df, country="Synthland")
        assert off["fallback_diffs"] is None
        assert set(on["fallback_diffs"].values()) == {0}

    def test_policies_refuse_a_frame_with_non_donor_sales(self):
        key = next(k for k, c in SALE_DONOR_CLASSES.items()
                   if c in PURCHASE_GAP_NON_DONOR_CLASSES)
        df = _make_sale_frame()
        df["Derivation"] = pd.array([key] + [pd.NA] * (len(df) - 1), dtype="string")
        with pytest.raises(ValueError, match="donor rule"):
            audit.compare_sale_fit_policies(df, country="Tanzania")

    def test_q2210_2_harvest_u_fallback_and_sentinel_refusal(self):
        """Missing Unit_sold borrows valid harvest u; refuses Unknown and Value."""
        extras = [
            # Missing Unit_sold, valid harvest u='Kg' -> screened only when fallback=True
            _extra_row("borrow_kg_hi", i="FB1", u="Kg", unit_sold=None, qs=50000.0, vs=2000.0),
            # Missing Unit_sold, sentinel harvest u='Unknown' -> never screened
            _extra_row("borrow_unknown", i="FB2", u="Unknown", unit_sold=None, qs=50000.0, vs=2000.0),
            # Missing Unit_sold, currency harvest u='Value' -> never screened
            _extra_row("borrow_value", i="FB3", u="Value", unit_sold=None, qs=50000.0, vs=2000.0),
            # Missing Unit_sold, missing harvest u -> never screened
            _extra_row("borrow_none", i="FB4", u=None, unit_sold=None, qs=50000.0, vs=2000.0),
        ]
        df = _make_sale_frame(extras=extras)
        obs = df.index.get_level_values("production_obs")

        m_strict = audit.implausible_crop_sales(
            df, columns=("Quantity_sold",), tails=("high",), fallback_to_harvest_u=False
        )
        m_fb = audit.implausible_crop_sales(
            df, columns=("Quantity_sold",), tails=("high",), fallback_to_harvest_u=True
        )
        assert set(obs[m_strict.to_numpy()]) == set()
        assert set(obs[m_fb.to_numpy()]) == {"borrow_kg_hi"}

        # Also works when Unit_sold column is completely absent
        df_no_us = _make_sale_frame(
            extras=[_extra_row("borrow_only", i="FB5", u="Kg", qs=50000.0, vs=2000.0)],
            drop_unit_sold_col=True,
        )
        m_absent_strict = audit.implausible_crop_sales(
            df_no_us, columns=("Quantity_sold",), tails=("high",), fallback_to_harvest_u=False
        )
        m_absent_fb = audit.implausible_crop_sales(
            df_no_us, columns=("Quantity_sold",), tails=("high",), fallback_to_harvest_u=True
        )
        assert not m_absent_strict.any()
        assert set(df_no_us.index.get_level_values("production_obs")[m_absent_fb.to_numpy()]) == {
            "borrow_only"
        }

    def test_feature_stacked_frame_isolates_countries(self):
        """A stacked Feature frame with country index keeps countries apart."""
        df_a = _make_sale_frame(
            extras=[_extra_row("out_a", i="XA", qs=50000.0, vs=2000.0)]
        )
        # Country B has larger scale (1000..4400 kg) so 50,000 is normal there
        df_b = _make_sale_frame()
        df_b["Quantity_sold"] = df_b["Quantity_sold"] * 100.0
        df_b["Value_sold"] = df_b["Value_sold"] * 100.0
        extra_b = _make_sale_frame(
            n_kg=0, n_sac=0, extras=[_extra_row("norm_b", i="XB", qs=50000.0, vs=5000000.0)]
        )
        df_b = pd.concat([df_b, extra_b])

        stacked = pd.concat({"Aland": df_a, "Bland": df_b}, names=["country"])
        m_stacked = audit.implausible_crop_sales(
            stacked, columns=("Quantity_sold", "Sale_price"), tails=("high", "low")
        )
        m_a = audit.implausible_crop_sales(
            df_a, columns=("Quantity_sold", "Sale_price"), tails=("high", "low")
        )
        m_b = audit.implausible_crop_sales(
            df_b, columns=("Quantity_sold", "Sale_price"), tails=("high", "low")
        )
        assert np.array_equal(m_stacked.loc["Aland"].to_numpy(), m_a.to_numpy())
        assert np.array_equal(m_stacked.loc["Bland"].to_numpy(), m_b.to_numpy())
        assert int(m_a.sum()) == 1 and int(m_b.sum()) == 0

    def test_eligible_integration_with_capeau_dercon_sales_and_policy_comparison(self):
        """Passing eligible=~mask drops poisoned sales and recovers true factor/price."""
        if _fit_screens_site_q():
            pytest.skip("the fit drops these sales itself")
        extras = [
            # Poisoned Kg sale (1000x qty slip -> 0.1/kg instead of 100/kg)
            _extra_row("poison_kg", i="BAD1", u="Kg", unit_sold="Kg", qs=50000.0, vs=5000.0),
            # Poisoned Sac sale (value-only slip -> 10/sac instead of 5000/sac)
            _extra_row("poison_sac_val", i="BAD2", u="Sac", unit_sold="Sac", qs=3.0, vs=30.0),
        ]
        df = _make_sale_frame(extras=extras)

        # Direct eligible=~mask integration
        mask_all = audit.implausible_crop_sales(
            df, columns=("Quantity_sold", "Sale_price"), tails=("high", "low")
        )
        assert int(mask_all.sum()) == 2
        fit_base = Metrology.capeau_dercon_sales(df, country="Synthland", currency="TZS")
        fit_clean = Metrology.capeau_dercon_sales(
            df, country="Synthland", currency="TZS", eligible=~mask_all
        )
        assert fit_base.manifest["options"]["observations"] == 72
        assert fit_clean.manifest["options"]["observations"] == 70
        # Price recovers toward 100.0 and Sac price_equivalent recovers toward 50.0
        p_base = float(fit_base.prices()["price"].iloc[0])
        p_clean = float(fit_clean.prices()["price"].iloc[0])
        assert abs(p_clean - 100.0) < abs(p_base - 100.0)

        # compare_sale_fit_policies end-to-end (using Tanzania as currency lookup country)
        pol = audit.compare_sale_fit_policies(
            df,
            country="Tanzania",
            policies=("baseline", "qs_high", "qs_both", "qs_sp_high", "qs_sp_both"),
            holdout_stride=7,
        )
        assert pol["baseline"]["observations"] == 72
        assert pol["qs_high"]["observations"] == 71
        assert pol["qs_both"]["observations"] == 71
        assert pol["qs_sp_high"]["observations"] == 71
        assert pol["qs_sp_both"]["observations"] == 70
        assert pol["qs_sp_both"]["prices_changed"] == 1
        assert pol["qs_sp_both"]["price_equivalents_changed"] == 1
        assert pol["qs_sp_both"]["in_sample_rmse"] < pol["qs_high"]["in_sample_rmse"]
        assert pol["qs_high"]["in_sample_rmse"] < pol["baseline"]["in_sample_rmse"]

    def test_validation_guards(self):
        df = _make_sale_frame()
        with pytest.raises(TypeError, match="DataFrame"):
            audit.implausible_crop_sales([1, 2, 3])  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="columns"):
            audit.implausible_crop_sales(df, columns=("Quantity",))
        with pytest.raises(ValueError, match="columns"):
            audit.implausible_crop_sales(df, columns=())
        with pytest.raises(ValueError, match="tails"):
            audit.implausible_crop_sales(df, tails=("both",))
        with pytest.raises(ValueError, match="Unknown policy"):
            audit.compare_sale_fit_policies(df, country="Tanzania", policies=("baseline", "bogus"))
        with pytest.raises(ValueError, match="baseline"):
            audit.compare_sale_fit_policies(df, country="Tanzania", policies=("qs_high",))
        with pytest.raises(ValueError, match="holdout_stride"):
            audit.compare_sale_fit_policies(df, country="Tanzania", holdout_stride=1)


# ---------------------------------------------------------------------------
# Part B — Static reachability
# ---------------------------------------------------------------------------


class TestStaticReach:
    def test_prototype_module_is_unimported_and_outside_build_transforms_closure(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_crop_sale_siteq_fit_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if target in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected production import(s) of {target}: {importers}"

        # Verify zero _BUILD_TRANSFORMS registration or closure coupling.
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            assert target not in name
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0
            assert not any(target in str(p) for p in parts)

    def test_sale_country_cache_hashes_are_deterministic_64_hex(self):
        """Deterministic 64-hex hash computation without hardcoding hex strings."""
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for country_name in ("Tanzania", "Benin", "CotedIvoire", "Togo"):
            ctry = Country(country_name, preload_panel_ids=False)
            h1 = ctry._table_cache_hash("crop_production", ctry.waves)
            h2 = ctry._table_cache_hash("crop_production", ctry.waves)
            assert hex64.match(h1), f"{country_name} table hash invalid: {h1!r}"
            assert h1 == h2
            wave_name = ctry.waves[-1]
            wh1 = ctry[wave_name]._input_hash("crop_production")
            wh2 = ctry[wave_name]._input_hash("crop_production")
            assert hex64.match(wh1), f"{country_name}/{wave_name} hash invalid: {wh1!r}"
            assert wh1 == wh2


# ---------------------------------------------------------------------------
# Part C — Held data
# ---------------------------------------------------------------------------


def _fit_screens_site_q() -> bool:
    """Whether the sales fit drops Site Q flags itself, as a ruling on #2301 may ask."""
    src = Path(audit.__file__).resolve().parent / "metrology" / "_fit_sales.py"
    text = src.read_text(encoding="utf-8")
    return "quantity_audit" in text or "implausible" in text


@pytest.mark.requires_s3
# nightly: decision numbers for open issue #2301 from _crop_sale_siteq_fit_audit (off the build
# path, TestStaticReach). The prototype's parity with quantity_audit is asserted per pull request
# in TestImplausibleCropSalesSynthetic.
@pytest.mark.nightly
class TestGH2301HeldTanzaniaSiteQSales:
    def test_tanzania_post_2270_siteq_counts_overlaps_and_fit_deltas(self):
        res = audit.audit_country_sales(
            "Tanzania",
            policies=("baseline", "qs_high", "qs_both", "qs_sp_high", "qs_sp_both", "sp_both"),
        )
        s = res["summary"]
        p = res["policies"]

        # Exact post-#2270 Tanzania baseline counts (all 6 waves 2008-09..2020-21)
        assert s["rows"] == 89177
        assert s["sales"] == 19418
        assert s["incomplete_keys"] == 58
        assert s["sellers"] == 5422
        assert s["unit_source"] == {"recorded": 19408, "harvest-record": 6, "none": 4}
        assert s["derivation_nondonor"] == 0
        assert s["qa_parity_diffs"] == {
            "qs_high": 0, "qs_low": 0, "sp_high": 0, "sp_low": 0
        }
        assert s["fallback_diffs"] == {
            "qs_high": 0, "qs_low": 0, "sp_high": 0, "sp_low": 0
        }

        # The three Tanzania questions of GH #2301
        flags = s["flags"]
        assert flags["qs_high"]["total"] == 17
        assert flags["qs_high"]["by_wave"] == {
            "2008-09": 1, "2010-11": 1, "2012-13": 6, "2019-20": 1, "2020-21": 8
        }
        assert flags["qs_low"]["total"] == 1
        assert flags["qs_low"]["by_wave"] == {"2010-11": 1}
        assert flags["sp_high"]["total"] == 3
        assert flags["sp_high"]["by_wave"] == {"2010-11": 3}
        assert flags["sp_low"]["total"] == 35
        assert flags["sp_low"]["by_wave"] == {
            "2008-09": 3, "2010-11": 5, "2012-13": 6,
            "2014-15": 2, "2019-20": 4, "2020-21": 15,
        }

        # Cross-column overlaps: disjoint in same tail, heavy inverse-tail overlap
        ov = s["overlaps"]
        assert ov["qs_high_and_sp_high"] == 0
        assert ov["qs_high_and_sp_low"] == 13
        assert ov["qs_low_and_sp_high"] == 1
        assert ov["qs_low_and_sp_low"] == 0
        assert ov["qs_any_and_sp_any"] == 14

        if _fit_screens_site_q():
            return  # what follows describes a fit without that screen

        # Every flagged sale enters the fit
        assert {k: flags[k]["in_fit"] for k in ("qs_high", "qs_low", "sp_high", "sp_low")} == {
            "qs_high": 17, "qs_low": 1, "sp_high": 3, "sp_low": 35
        }
        assert ov["in_fit_qs_any_and_sp_any"] == 14
        assert s["observations_in_fit"] == 19403

        # Fit deltas across policies
        assert p["baseline"]["observations"] == 19403
        assert p["qs_high"]["observations"] == 19386
        assert p["qs_both"]["observations"] == 19385
        assert p["qs_sp_high"]["observations"] == 19383
        assert p["qs_sp_both"]["observations"] == 19361
        assert p["sp_both"]["observations"] == 19365

        assert p["qs_high"]["prices_changed"] == 10
        assert p["qs_both"]["prices_changed"] == 11
        assert p["qs_sp_high"]["prices_changed"] == 12
        assert p["qs_sp_both"]["prices_changed"] == 24
        assert p["qs_high"]["max_abs_log_price_shift"] > 4.7
        assert p["qs_sp_both"]["in_sample_rmse"] < p["qs_sp_high"]["in_sample_rmse"]
        assert p["qs_sp_high"]["in_sample_rmse"] < p["qs_both"]["in_sample_rmse"]
        assert p["qs_both"]["in_sample_rmse"] < p["qs_high"]["in_sample_rmse"]
        assert p["qs_high"]["in_sample_rmse"] < p["baseline"]["in_sample_rmse"]
        assert p["qs_sp_both"]["held_out_rmse_clean"] < p["qs_high"]["held_out_rmse_clean"]
        assert p["qs_high"]["held_out_rmse_clean"] < p["baseline"]["held_out_rmse_clean"]


@pytest.mark.requires_s3
# nightly: as TestGH2301HeldTanzaniaSiteQSales: held decision numbers of an audit module off the
# build path; the synthetic tier stays per pull request.
@pytest.mark.nightly
class TestGH2301HeldEHCVMSiteQSales:
    @pytest.mark.parametrize(
        "country,obs_base,qs_hi,qs_lo,sp_hi,sp_lo,ov_any,obs_all",
        [
            ("Benin", 9942, 5, 11, 17, 37, 14, 9886),
            ("CotedIvoire", 17824, 16, 3, 15, 55, 7, 17742),
            ("Togo", 12254, 5, 0, 3, 13, 1, 12234),
        ],
    )
    def test_ehcvm_sale_screen_counts_overlaps_and_fit_deltas(
        self,
        country: str,
        obs_base: int,
        qs_hi: int,
        qs_lo: int,
        sp_hi: int,
        sp_lo: int,
        ov_any: int,
        obs_all: int,
    ):
        res = audit.audit_country_sales(
            country,
            policies=("baseline", "qs_high", "qs_both", "qs_sp_high", "qs_sp_both"),
        )
        s = res["summary"]
        p = res["policies"]

        assert s["qa_parity_diffs"] == {
            "qs_high": 0, "qs_low": 0, "sp_high": 0, "sp_low": 0
        }
        assert s["fallback_diffs"] == {
            "qs_high": 0, "qs_low": 0, "sp_high": 0, "sp_low": 0
        }
        assert s["flags"]["qs_high"]["total"] == qs_hi
        assert s["flags"]["qs_low"]["total"] == qs_lo
        assert s["flags"]["sp_high"]["total"] == sp_hi
        assert s["flags"]["sp_low"]["total"] == sp_lo
        assert s["overlaps"]["qs_high_and_sp_high"] == 0
        assert s["overlaps"]["qs_low_and_sp_low"] == 0
        assert s["overlaps"]["qs_any_and_sp_any"] == ov_any

        if _fit_screens_site_q():
            return  # what follows describes a fit without that screen

        assert {k: s["flags"][k]["in_fit"] for k in ("qs_high", "qs_low", "sp_high", "sp_low")} == {
            "qs_high": qs_hi, "qs_low": qs_lo, "sp_high": sp_hi, "sp_low": sp_lo
        }
        assert s["observations_in_fit"] == obs_base
        assert p["baseline"]["observations"] == obs_base
        assert p["qs_sp_both"]["observations"] == obs_all
        # All three EHCVM countries have non-metric units whose price_equivalent shifts
        assert p["qs_sp_both"]["price_equivalents_changed"] > 0
        assert p["qs_sp_both"]["in_sample_rmse"] < p["baseline"]["in_sample_rmse"]
        assert p["qs_sp_both"]["held_out_rmse_clean"] < p["baseline"]["held_out_rmse_clean"]
