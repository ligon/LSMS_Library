"""GH #2634 & #2635: Malawi IHS5/IHPS 2019-20 community-price and food-unit review.

Two tiers:
1. Synthetic unit tests (no microdata):
   - #2634: apparent ``price == 1, qty >= 100`` field-swap candidates, extreme
     high-rate outliers, ordinary multi-unit kg quotes, missing/non-numeric
     basis quotes, and preservation of served ``Price`` / ``NumberOfUnits``
     through ``_price_block`` and ``assemble_community_prices``.
   - #2635: equal-numeric-amount ``Gram`` consumed vs ``Kg`` bought conflicts
     (both rate-corroborated and uncorroborated), symmetric ``Kg`` vs ``Gram``,
     legitimate ``quantity_consumed != quantity_purchased`` rows (e.g., 50 g
     consumed from 1 kg bought), agreeing rows, and preservation of submitted
     units and expenditure.
2. Held-data verification tests on Malawi 2019-20 (skipped if local source
   files are absent): aggregate counts, product/unit codes, medians, and rate
   distributions only — no household or EA identifiers are emitted.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.countries.Malawi._ import malawi as mwi
from lsms_library.countries.Malawi._ import malawi_ihs5_price_review as review
from lsms_library.paths import countries_root, data_root


def _has_malawi_2019_sources(*rels: str) -> bool:
    """Return True if the required Malawi 2019-20 DVC blobs exist in L1 cache.

    Checks the content-addressed L1 blob directly via each ``.dvc`` sidecar so
    environments without offline microdata skip immediately without touching S3.
    """
    data = countries_root() / "Malawi" / "2019-20" / "Data"
    l1 = data_root() / "dvc-cache"
    for rel in rels:
        dvc_file = data / f"{rel}.dvc"
        if not dvc_file.exists():
            return False
        meta = yaml.safe_load(dvc_file.read_text(encoding="utf-8"))
        md5 = (meta or {}).get("outs", [{}])[0].get("md5", "")
        if not md5 or not (l1 / md5[:2] / md5[2:]).exists():
            return False
    return True


# ---------------------------------------------------------------------------
# Part A — GH #2634 synthetic tests (Module CK community prices)
# ---------------------------------------------------------------------------

class TestGH2634CommunityPriceReviewSynthetic:
    def _synthetic_ck(self) -> pd.DataFrame:
        # 12 peer EAs for maize grain (code 1, median 250 MK/kg) and
        # 12 peer EAs for maize flour (code 2, median 500 MK/kg).
        rows = []
        for k in range(12):
            rows.append((f"cs-19-p{k}", 1, 1, 250.0, "1", 1))
            rows.append((f"cs-19-p{k}", 2, 1, 500.0, "1", 1))

        # Flagged #1: apparent field swap (price == 1, qty >= 100, rate <= 1%)
        rows.append(("cs-19-swap", 2, 1, 1.0, "400", 1))
        # Flagged #2: extreme high-rate outlier (ratio >= 100)
        rows.append(("cs-19-high", 1, 1, 13_150_150.0, "1", 1))

        # Unflagged controls that MUST retain their current meaning:
        # 1) Ordinary multi-unit kg quote (50 kg for 25,000 MK -> 500 MK/kg)
        rows.append(("cs-19-multi", 2, 1, 25_000.0, "50", 1))
        # 2) Ordinary multi-unit kg quote (5 kg for 1,250 MK -> 250 MK/kg)
        rows.append(("cs-19-multi5", 1, 1, 1_250.0, "5", 1))
        # 3) Missing-basis quote (blank ckc)
        rows.append(("cs-19-blank", 1, 1, 250.0, "", 1))
        # 4) Non-numeric free-text basis ('50g' or '##N/A##')
        rows.append(("cs-19-text", 2, 1, 500.0, "50g", 1))
        rows.append(("cs-19-na-txt", 2, 1, 500.0, "##N/A##", 1))
        # 5) Unavailable item (cka == 2)
        rows.append(("cs-19-unavail", 2, 2, 1.0, "400", 1))
        # 6) Non-kg unit (ckd == 18 gram)
        rows.append(("cs-19-gram", 2, 1, 1.0, "400", 18))
        # 7) Price == 1 with small quantity (< 100) — excluded from swap flag
        rows.append(("cs-19-smallqty", 2, 1, 1.0, "50", 1))

        return pd.DataFrame(rows, columns=["v", "com_ck00a", "cka", "ckb", "ckc", "ckd"])

    def test_flags_only_apparent_swap_and_extreme_outlier_without_mutating_inputs(self):
        raw = self._synthetic_ck()
        before = raw.copy(deep=True)

        out = review.flag_community_kg_quotes(raw)
        pd.testing.assert_frame_equal(raw, before)

        # Original price and ckc text are retained verbatim on every row.
        assert out["ckb"].equals(before["ckb"])
        assert out["ckc"].equals(before["ckc"])

        flagged = out.loc[out["needs_review"]]
        assert flagged["v"].tolist() == ["cs-19-swap", "cs-19-high"]
        assert flagged["review_flag"].tolist() == ["price_one_large_units", "extreme_high_rate"]
        assert flagged["ckb"].tolist() == [1.0, 13_150_150.0]
        assert flagged["ckc"].tolist() == ["400", "1"]
        assert flagged["swapped_rate_if_reversed"].iloc[0] == pytest.approx(400.0)
        assert pd.isna(flagged["swapped_rate_if_reversed"].iloc[1])

        # Ordinary multi-unit and missing-basis quotes are NEVER flagged and retain meaning.
        controls = out.set_index("v")
        for key in ("cs-19-multi", "cs-19-multi5"):
            assert bool(controls.loc[key, "eligible_kg"]) is True
            assert bool(controls.loc[key, "needs_review"]) is False
            assert pd.isna(controls.loc[key, "review_flag"])
        assert controls.loc["cs-19-multi", "number_of_units"] == 50.0
        assert controls.loc["cs-19-multi", "rate_per_kg"] == pytest.approx(500.0)

        for key in ("cs-19-blank", "cs-19-text", "cs-19-na-txt"):
            assert bool(controls.loc[key, "eligible_kg"]) is False
            assert pd.isna(controls.loc[key, "number_of_units"])
            assert bool(controls.loc[key, "needs_review"]) is False

        for key in ("cs-19-unavail", "cs-19-gram", "cs-19-smallqty"):
            assert bool(controls.loc[key, "needs_review"]) is False

    @pytest.mark.parametrize("peers", [9, 10])
    def test_requires_at_least_ten_other_areas(self, peers):
        base = [(f"cs-19-p{k}", 2, 1, 500.0, "1", 1) for k in range(peers)]
        for extra, expected_flag in [
            (("cs-19-swap", 2, 1, 1.0, "400", 1), "price_one_large_units"),
            (("cs-19-high", 2, 1, 500_000.0, "1", 1), "extreme_high_rate"),
        ]:
            raw = pd.DataFrame(
                [*base, extra],
                columns=["v", "com_ck00a", "cka", "ckb", "ckc", "ckd"],
            )
            out = review.flag_community_kg_quotes(raw)
            if peers < 10:
                assert not out["needs_review"].any()
            else:
                flagged = out.loc[out["needs_review"]]
                assert flagged["review_flag"].tolist() == [expected_flag]

    def test_empty_and_missing_column_guards(self):
        empty = pd.DataFrame(columns=["v", "com_ck00a", "cka", "ckb", "ckc", "ckd"])
        out = review.flag_community_kg_quotes(empty)
        assert out.empty and not out["needs_review"].any()
        with pytest.raises(ValueError, match="missing required columns"):
            review.flag_community_kg_quotes(pd.DataFrame({"v": ["cs-19-1"]}))

    def test_served_community_prices_pipeline_retains_original_price_and_units(self):
        """Verify _price_block + assemble_community_prices preserve original
        Price and NumberOfUnits for swaps, extreme quotes, multi-unit quotes,
        and missing-basis quotes (no silent field swap)."""
        raw = pd.DataFrame([
            ("101", 2, 1, 1.0, "400", 1),          # apparent swap — retained verbatim
            ("102", 1, 1, 13_150_150.0, "1", 1),   # extreme maize — retained verbatim
            ("103", 2, 1, 25_000.0, "50", 1),      # ordinary multi-unit — retained
            ("104", 2, 1, 500.0, "", 1),           # missing basis — NA NumberOfUnits
            ("105", 2, 1, 500.0, "50g", 1),        # free-text basis — NA NumberOfUnits
        ], columns=["ea_id", "com_ck00a", "cka", "ckb", "ckc", "ckd"])
        blk = mwi._price_block(
            raw, ea_col="ea_id", item_col="com_ck00a", price_col="ckb",
            nunits_col="ckc", unit_col="ckd", avail_col="cka",
            t="2019-20", v_prefix="cs-19-",
        )
        served = mwi.assemble_community_prices("2019-20", [blk]).reset_index().set_index("v")
        assert served.loc["cs-19-101", "Price"] == 1.0
        assert served.loc["cs-19-101", "NumberOfUnits"] == 400.0
        assert served.loc["cs-19-102", "Price"] == 13_150_150.0
        assert served.loc["cs-19-102", "NumberOfUnits"] == 1.0
        assert served.loc["cs-19-103", "Price"] == 25_000.0
        assert served.loc["cs-19-103", "NumberOfUnits"] == 50.0
        assert served.loc["cs-19-104", "Price"] == 500.0
        assert pd.isna(served.loc["cs-19-104", "NumberOfUnits"])
        assert served.loc["cs-19-105", "Price"] == 500.0
        assert pd.isna(served.loc["cs-19-105", "NumberOfUnits"])
        assert served["Derivation"].isna().all()


# ---------------------------------------------------------------------------
# Part B — GH #2635 synthetic tests (Module G1 food unit conflicts)
# ---------------------------------------------------------------------------

class TestGH2635FoodUnitConflictSynthetic:
    def _synthetic_g1(self) -> pd.DataFrame:
        # 12 agreeing Tea (901) lines at 4,000 MWK/kg (50 g for 200 MK).
        rows = [(f"ref-{k}", 901, 50.0, 18, 50.0, 18, 200.0) for k in range(12)]
        # Clear #2635 conflict: equal numeric amount 25, Gram consumed vs Kg bought, 100 MK -> 4 MK/kg (<1% of 4000)
        rows.append(("conflict-clear", 901, 25.0, 18, 25.0, 1, 100.0))
        # Reverse conflict: equal numeric amount 1, Kg consumed vs Gram bought, 4000 MK -> 4,000,000 MK/kg (>100x)
        rows.append(("conflict-reverse", 901, 1.0, 1, 1.0, 18, 4000.0))
        # Equal-amount mismatch where bought Kg price is normal (e.g. consumed unit was the typo):
        # 1 g consumed vs 1 kg bought for 4,000 MK -> rate 4,000 MK/kg (ratio 1.0, uncorroborated!)
        rows.append(("mismatch-normal-rate", 901, 1.0, 18, 1.0, 1, 4000.0))
        # Legitimate difference #1: bought 1 kg bag (4,000 MK) and consumed 50 g in 7 days!
        rows.append(("legit-50g-from-1kg", 901, 50.0, 18, 1.0, 1, 4000.0))
        # Legitimate difference #2: consistent unit conversion (250 g consumed, 0.25 kg bought, 1,000 MK)
        rows.append(("legit-converted", 901, 250.0, 18, 0.25, 1, 1000.0))
        # Legitimate difference #3: consumed 2 kg, bought 1 kg (rest from own-production/gift)
        rows.append(("legit-partial-purchase", 901, 2.0, 1, 1.0, 1, 4000.0))
        # Zero payment — not a priced purchase
        rows.append(("zero-exp", 901, 25.0, 18, 25.0, 1, 0.0))

        return pd.DataFrame(
            rows,
            columns=["tag", "hh_g02", "hh_g03a", "hh_g03b_label", "hh_g04a", "hh_g04b_label", "hh_g05"],
        )

    def test_flags_clear_conflict_and_preserves_legitimate_differences(self):
        raw = self._synthetic_g1()
        before = raw.copy(deep=True)

        out = review.flag_food_unit_conflicts(raw)
        pd.testing.assert_frame_equal(raw, before)

        # Submitted quantities, units, and payment are preserved verbatim.
        for col in ("hh_g03a", "hh_g03b_label", "hh_g04a", "hh_g04b_label", "hh_g05"):
            assert out[col].equals(before[col])

        by_tag = out.set_index("tag")

        # 1) Clear Gram-consumed / Kg-bought conflict
        c = by_tag.loc["conflict-clear"]
        assert bool(c["unit_conflict"]) is True
        assert bool(c["purchase_rate_conflict"]) is True
        assert c["unit_conflict_flag"] == "gram_consumed_kg_bought_low_rate"
        assert c["item_ref_median"] == pytest.approx(4000.0)
        assert c["item_ref_count"] == 12
        assert c["purchase_rate"] == pytest.approx(4.0)
        assert c["rate_ratio"] == pytest.approx(0.001)
        assert c["alt_rate_if_consumed_unit"] == pytest.approx(4000.0)
        assert c["alt_ratio_if_consumed_unit"] == pytest.approx(1.0)

        # 2) Reverse Kg-consumed / Gram-bought conflict
        r = by_tag.loc["conflict-reverse"]
        assert bool(r["unit_conflict"]) is True
        assert bool(r["purchase_rate_conflict"]) is True
        assert r["unit_conflict_flag"] == "kg_consumed_gram_bought_high_rate"
        assert r["rate_ratio"] == pytest.approx(1000.0)

        # 3) Equal-amount mismatch with normal purchase rate: flagged as
        # uncorroborated unit mismatch (NOT a purchase-rate conflict).
        u = by_tag.loc["mismatch-normal-rate"]
        assert bool(u["unit_conflict"]) is True
        assert bool(u["purchase_rate_conflict"]) is False
        assert u["unit_conflict_flag"] == "equal_amount_unit_mismatch_uncorroborated"
        assert u["rate_ratio"] == pytest.approx(1.0)

        # 4) Legitimate unequal-amount differences and zero payment are NEVER flagged.
        for tag in ("legit-50g-from-1kg", "legit-converted", "legit-partial-purchase", "zero-exp"):
            row = by_tag.loc[tag]
            assert bool(row["examined"]) is False
            assert bool(row["unit_conflict"]) is False
            assert bool(row["purchase_rate_conflict"]) is False
            assert pd.isna(row["unit_conflict_flag"])

        # 5) Agreeing reference lines are examined but unflagged.
        assert by_tag.loc["ref-0", "examined"]
        assert not by_tag.loc["ref-0", "unit_conflict"]
        assert pd.isna(by_tag.loc["ref-0", "unit_conflict_flag"])

    def test_supports_volume_pair_litre_vs_millilitre(self):
        rows = [(f"ref-{k}", 907, 1.0, 15, 1.0, 15, 800.0) for k in range(10)]
        rows.append(("ml-l-low", 907, 330.0, 19, 330.0, 15, 250.0))
        rows.append(("l-ml-high", 907, 1.0, 15, 1.0, 19, 800.0))
        rows.append(("ml-l-normal", 907, 1.0, 19, 1.0, 15, 800.0))
        rows.append(("legit-diff", 907, 250.0, 19, 0.25, 15, 200.0))
        raw = pd.DataFrame(
            rows,
            columns=["tag", "hh_g02", "hh_g03a", "hh_g03b_label", "hh_g04a", "hh_g04b_label", "hh_g05"],
        )
        out = review.flag_food_unit_conflicts(raw, kg_code=15, gram_code=19).set_index("tag")
        assert out.loc["ml-l-low", "unit_conflict_flag"] == "small_consumed_large_bought_low_rate"
        assert out.loc["l-ml-high", "unit_conflict_flag"] == "large_consumed_small_bought_high_rate"
        assert out.loc["ml-l-normal", "unit_conflict_flag"] == "equal_amount_unit_mismatch_uncorroborated"
        assert pd.isna(out.loc["legit-diff", "unit_conflict_flag"])

    def test_empty_and_missing_column_guards(self):
        empty = pd.DataFrame(
            columns=["hh_g02", "hh_g03a", "hh_g03b_label", "hh_g04a", "hh_g04b_label", "hh_g05"]
        )
        out = review.flag_food_unit_conflicts(empty)
        assert out.empty and not out["unit_conflict"].any()
        with pytest.raises(ValueError, match="missing required columns"):
            review.flag_food_unit_conflicts(pd.DataFrame({"hh_g02": [901]}))


# ---------------------------------------------------------------------------
# Held-data verification on Malawi 2019-20 (aggregate counts only, no IDs)
# ---------------------------------------------------------------------------

class TestGH2634HeldMalawi2019CommunityPrices:
    def test_exact_counts_and_served_preservation(self):
        if not _has_malawi_2019_sources("Cross_Sectional/com_ck.dta", "Panel/com_ck_19.dta"):
            pytest.skip("Malawi 2019-20 Module CK source files not available locally")

        flagged = review.review_community_prices_2019(flagged_only=True)
        summary = flagged.attrs["summary"]

        # Exact #2634 denominator and flag counts
        assert summary["eligible_kg"] == 4100
        assert summary["price_one_large_units"] == 4
        assert summary["extreme_high_rate"] == 1
        assert summary["flagged_total"] == 5
        assert len(flagged) == 5

        # Ordinary multi-unit and missing-basis readings remain unflagged
        assert summary["multi_unit_kg_unflagged"] == 1040
        assert summary["missing_basis_priced_unflagged"] > 0

        # Four apparent swap candidates: codes 2 (400, 750), 18 (280), 43 (5000)
        swaps = flagged.loc[flagged["review_flag"].eq("price_one_large_units")]
        pairs = sorted(zip(swaps["com_ck00a"].astype(int), swaps["number_of_units"].astype(int)))
        assert pairs == [(2, 400), (2, 750), (18, 280), (43, 5000)]
        assert swaps["price"].eq(1.0).all()
        assert swaps["ratio"].le(0.01).all()

        # Check peer medians and 3-of-4 within factor of 2 if reversed
        peer_meds = dict(zip(swaps["com_ck00a"].astype(int), swaps["peer_median"].astype(float)))
        assert peer_meds[2] == pytest.approx(500.0)
        assert peer_meds[18] == pytest.approx(300.0)
        assert peer_meds[43] == pytest.approx(1700.0)
        within_2x = (swaps["swapped_rate_if_reversed"] / swaps["peer_median"]).between(0.5, 2.0)
        assert int(within_2x.sum()) == 3

        # Separate extreme maize grain quote (code 1): 13,150,150 for 1 kg vs 250 across 342 peers
        high = flagged.loc[flagged["review_flag"].eq("extreme_high_rate")]
        assert len(high) == 1
        assert int(high["com_ck00a"].iloc[0]) == 1
        assert float(high["price"].iloc[0]) == pytest.approx(13_150_150.0)
        assert float(high["number_of_units"].iloc[0]) == pytest.approx(1.0)
        assert float(high["peer_median"].iloc[0]) == pytest.approx(250.0)
        assert int(high["peer_count"].iloc[0]) == 342
        assert float(high["ratio"].iloc[0]) > 50_000.0

        # Original served Price and NumberOfUnits are preserved intact
        assert flagged["Price"].astype(float).equals(flagged["price"].astype(float))
        assert flagged["NumberOfUnits"].astype(float).equals(flagged["number_of_units"].astype(float))


class TestGH2635HeldMalawi2019FoodUnitConflicts:
    def test_exact_gram_kg_counts_and_reference_medians(self):
        if not _has_malawi_2019_sources("Cross_Sectional/HH_MOD_G1.dta", "Panel/hh_mod_g1_19.dta"):
            pytest.skip("Malawi 2019-20 Module G1 source files not available locally")

        flagged = review.review_food_unit_conflicts_2019(flagged_only=True)
        summary = flagged.attrs["summary"]

        # Exact #2635 counts by half
        xs = summary["by_half"]["cross_section"]
        pn = summary["by_half"]["panel"]
        assert xs["examined"] == 22_878
        assert xs["small_consumed_large_bought"] == 5
        assert xs["large_consumed_small_bought"] == 0
        assert pn["examined"] == 7_970
        assert pn["small_consumed_large_bought"] == 3
        assert pn["large_consumed_small_bought"] == 0
        assert len(flagged) == 8

        # 7 tea (901), 1 coffee (902), all rate-corroborated < 1% of item reference
        assert flagged["hh_g02"].astype(int).value_counts().to_dict() == {901: 7, 902: 1}
        assert flagged["unit_conflict_flag"].eq("gram_consumed_kg_bought_low_rate").all()
        assert flagged["rate_ratio"].lt(0.01).all()

        # Tea reference: 4,000 MWK/kg on 2,364 agreeing lines
        tea = flagged.loc[flagged["hh_g02"].eq(901)]
        assert tea["item_ref_median"].iloc[0] == pytest.approx(4000.0)
        assert int(tea["item_ref_count"].iloc[0]) == 2364

        # Using grams for purchase puts 5 of 8 within a factor of two of item reference
        within_2x = flagged["alt_ratio_if_consumed_unit"].between(0.5, 2.0)
        assert int(within_2x.sum()) == 5

        # No other source (own-production or gifts) recorded on any of the 8 lines
        assert pd.to_numeric(flagged["hh_g06a"], errors="coerce").fillna(0).eq(0).all()
        assert pd.to_numeric(flagged["hh_g07a"], errors="coerce").fillna(0).eq(0).all()

    def test_litre_millilitre_sibling_pair_shows_bidirectional_and_uncorroborated_cases(self):
        if not _has_malawi_2019_sources("Cross_Sectional/HH_MOD_G1.dta", "Panel/hh_mod_g1_19.dta"):
            pytest.skip("Malawi 2019-20 Module G1 source files not available locally")

        flagged = review.review_food_unit_conflicts_2019(kg_code=15, gram_code=19, flagged_only=True)
        summary = flagged.attrs["summary"]
        assert summary["total_examined"] == 13_286
        assert summary["total_unit_conflicts"] == 24
        # Empirically confirms #2635's lesson: equal numeric amounts alone cannot
        # establish which unit field is wrong (7 of 24 are uncorroborated,
        # including 4 mL-consumed/L-bought rows with normal per-litre prices).
        counts = flagged["unit_conflict_flag"].value_counts().to_dict()
        assert counts["small_consumed_large_bought_low_rate"] == 10
        assert counts["large_consumed_small_bought_high_rate"] == 7
        assert counts["equal_amount_unit_mismatch_uncorroborated"] == 7
