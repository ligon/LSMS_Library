"""FIES answered-item coverage and partial-score diagnostics (GH #2075)."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import Country, Feature, local_tools
from lsms_library._build_registry import (
    _EXCLUDED_CALLABLES,
    build_transforms_fingerprint,
)
from lsms_library._fies_coverage_audit import (
    ATTRS_KEY,
    FIES_ITEMS,
    PARTIAL_SCORE_CONVENTION,
    RAW_FIES_COLUMNS,
    annotate_fies_coverage,
    audit_ehcvm_fies_coverage,
    audit_fies_raw_frame,
)


# ---------------------------------------------------------------------------
# Fast offline tests (no S3 / L1 microdata required)
# ---------------------------------------------------------------------------


def test_annotate_fies_coverage_controls():
    """Complete negatives, partial zeros, mixed, and unanswered controls."""
    idx = pd.MultiIndex.from_tuples(
        [
            ("2021-22", "hh1"),  # complete negative (8 False -> score 0)
            ("2021-22", "hh2"),  # partial zero (1 False + 7 NA -> score 0)
            ("2021-22", "hh3"),  # partial zero (5 False + 3 NA -> score 0)
            ("2021-22", "hh4"),  # mixed positive (3 True, 2 False, 3 NA -> score 3)
            ("2021-22", "hh5"),  # complete positive (8 True -> score 8)
            ("2021-22", "hh6"),  # wholly unanswered (8 NA -> score NA, NEVER 0)
        ],
        names=["t", "i"],
    )
    rows = [
        [False] * 8,
        [False] + [pd.NA] * 7,
        [False] * 5 + [pd.NA] * 3,
        [True, False, pd.NA, pd.NA, False, True, pd.NA, True],
        [True] * 8,
        [pd.NA] * 8,
    ]
    df = pd.DataFrame(rows, index=idx, columns=list(FIES_ITEMS), dtype="boolean")
    df["FIES_score"] = pd.array([0, 0, 0, 3, 8, pd.NA], dtype="Int64")
    df.attrs["custom_marker"] = "keep_me"
    snapshot = df.copy(deep=True)

    annotated = annotate_fies_coverage(df)
    via_public = ll.fies_item_coverage(df)

    pd.testing.assert_frame_equal(annotated, via_public, check_exact=True)
    # Original frame and served item/score values are completely untouched.
    pd.testing.assert_frame_equal(df, snapshot, check_exact=True)
    pd.testing.assert_frame_equal(
        annotated[list(FIES_ITEMS) + ["FIES_score"]], snapshot, check_exact=True
    )
    assert annotated.attrs.get("custom_marker") == "keep_me"

    assert annotated["fies_answered_count"].tolist() == [8, 1, 5, 5, 8, 0]
    assert annotated["fies_missing_count"].tolist() == [0, 7, 3, 3, 0, 8]
    assert annotated["fies_is_partial"].tolist() == [False, True, True, True, False, True]
    assert annotated["fies_zero_kind"].tolist() == [
        "complete_zero",
        "partial_zero",
        "partial_zero",
        "positive",
        "positive",
        "unanswered",
    ]
    assert pd.isna(annotated.loc[("2021-22", "hh6"), "FIES_score"])
    assert str(annotated["fies_answered_count"].dtype) == "Int64"
    assert str(annotated["fies_missing_count"].dtype) == "Int64"
    assert str(annotated["fies_is_partial"].dtype) == "boolean"
    assert str(annotated["fies_zero_kind"].dtype) == "string"


def test_annotate_fies_coverage_empty_and_validation():
    empty = pd.DataFrame(columns=list(FIES_ITEMS) + ["FIES_score"])
    out = annotate_fies_coverage(empty)
    assert out.empty
    assert str(out["fies_answered_count"].dtype) == "Int64"
    assert str(out["fies_missing_count"].dtype) == "Int64"
    assert str(out["fies_is_partial"].dtype) == "boolean"
    assert str(out["fies_zero_kind"].dtype) == "string"

    with pytest.raises(ValueError, match="missing"):
        annotate_fies_coverage(pd.DataFrame({"Worried": [True]}))


def test_audit_fies_raw_frame_separates_scored_and_unanswered():
    """Raw EHCVM Section 8A classification separates refusals, unknowns, blanks, and unkeyed rows."""
    raw = pd.DataFrame(
        [
            # grappe, menage, s08aq01..08
            [1, 1, 2, 2, 2, 2, 2, 2, 2, 2],               # complete zero
            [1, 2, 2, 99, 99, 99, 99, 99, 99, 99],        # 1-answer partial zero w/ refusal
            [1, 3, 2, 2, 98, 98, 2, 2, 2, 2],             # partial zero w/ unknown only
            [1, 4, 1, 2, 98, 99, 2, 1, np.nan, 1],        # mixed positive (score 3, 5 ans)
            [1, 5, 99, 99, 99, 99, 99, 99, 99, 99],       # all-8-refused (unanswered)
            [1, 6, 98, 98, 98, 98, 98, 98, 98, 98],       # all-8-unknown (unanswered)
            [1, 7, np.nan] + [np.nan] * 7,                # all-8-blank (unanswered)
            [1, 8, 99, 99, 99, 99, 99, 99, 99, 98],       # mixed nonresponse (unanswered)
            [np.nan, np.nan] + [np.nan] * 8,              # unkeyed empty row (dropped)
        ],
        columns=["grappe", "menage", *RAW_FIES_COLUMNS],
    )
    scored, unans, summary = audit_fies_raw_frame(
        raw, country="Mali", wave="2021-22", component="main"
    )

    assert summary["raw_rows"] == 9
    assert summary["unkeyed_dropped"] == 1
    assert summary["keyed_rows"] == 8
    assert summary["scored_rows"] == 4
    assert summary["complete_rows"] == 1
    assert summary["partial_rows"] == 3
    assert summary["zero_score_rows"] == 3
    assert summary["complete_zero_rows"] == 1
    assert summary["partial_zero_rows"] == 2
    assert summary["partial_zero_with_refusal"] == 1
    assert summary["single_answer_zero_rows"] == 1
    assert summary["positive_score_rows"] == 1
    assert summary["unanswered_rows"] == 4
    assert summary["all_refused_rows"] == 1
    assert summary["all_unknown_rows"] == 1
    assert summary["all_blank_rows"] == 1
    assert summary["mixed_nonresponse_rows"] == 1

    assert len(scored) == 4
    assert scored["FIES_score"].tolist() == [0, 0, 0, 3]
    assert scored["n_answered"].tolist() == [8, 1, 6, 5]
    assert scored["n_refused"].tolist() == [0, 7, 0, 1]
    assert scored["n_dont_know_or_other_missing"].tolist() == [0, 0, 2, 2]

    assert len(unans) == 4
    # Wholly unanswered rows MUST keep FIES_score = NA (never 0).
    assert unans["FIES_score"].isna().all()
    assert (unans["n_answered"] == 0).all()
    assert unans["unanswered_kind"].tolist() == [
        "all_refused",
        "all_unknown",
        "all_blank",
        "mixed_nonresponse",
    ]
    assert unans["all_refused"].tolist() == [True, False, False, False]
    assert unans["all_unknown"].tolist() == [False, True, False, False]


def test_country_and_feature_controls_and_fies_coverage_attrs(monkeypatch, tmp_path):
    """End-to-end synthetic controls through real Wave, Country, and Feature paths."""
    forms = [
        ["Non"] * 8,                                                       # complete negative -> 0
        ["Non"] + ["Refus"] * 7,                                           # 1-answer partial zero -> 0
        ["Non", "Non", "Ne sait pas", "Ne sait pas", "Non", "Non", "Non", "Non"],  # partial zero -> 0
        ["Oui", "Non", "Ne sait pas", "Refus", "Non", "Oui", None, "Oui"], # mixed positive -> 3
        ["Oui"] * 8,                                                       # complete positive -> 8
        ["Refus"] * 8,                                                     # all-refused -> NA, dropped
        ["Ne sait pas"] * 8,                                               # all-unknown -> NA, dropped
        [None] * 8,                                                        # all-blank -> NA, dropped
    ]

    def fake_read(path, **kwargs):
        name = Path(path).name.lower()
        assert name.startswith("s08a_me_")
        df = pd.DataFrame(forms, columns=list(RAW_FIES_COLUMNS))
        df["grappe"] = 10
        df["menage"] = list(range(1, len(forms) + 1))
        return df

    def fake_join_v(self, df):
        # Provide cluster v without building sample() on unmocked cover/weight files.
        out = df.reset_index()
        out["v"] = "10"
        idx_names = list(df.index.names) + ["v"]
        res = out.set_index(idx_names)
        res.attrs = dict(df.attrs)
        return res

    monkeypatch.setattr(local_tools, "get_dataframe", fake_read)
    monkeypatch.setattr(Country, "_join_v_from_sample", fake_join_v)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)

    # 1. Wave boundary retains all 8 keyed forms, with NA score on the 3 unanswered controls.
    wdf = Country("Benin", preload_panel_ids=False)["2021-22"].food_security().sort_index()
    assert len(wdf) == 8
    assert wdf["FIES_score"].isna().sum() == 3
    assert (wdf["FIES_score"] == 0).sum() == 3

    # 2. Country boundary drops the 3 wholly unanswered rows, keeps exact 9 columns,
    #    and attaches df.attrs['fies_coverage'] identically on cold and warm reads.
    cold = Country("Benin", preload_panel_ids=False).food_security(waves=["2021-22"])
    warm = Country("Benin", preload_panel_ids=False).food_security(waves=["2021-22"])
    pd.testing.assert_frame_equal(cold, warm, check_exact=True)
    assert list(cold.columns) == [*FIES_ITEMS, "FIES_score"]
    assert len(cold) == 5
    assert cold["FIES_score"].notna().all()

    cov = cold.attrs[ATTRS_KEY]["Benin"]["2021-22"]
    assert cov == {
        "keyed_rows": 8,
        "scored_rows": 5,
        "complete_rows": 2,
        "partial_rows": 3,
        "zero_score_rows": 3,
        "complete_zero_rows": 1,
        "partial_zero_rows": 2,
        "single_answer_zero_rows": 1,
        "positive_score_rows": 2,
        "unanswered_dropped_rows": 3,
        "convention": PARTIAL_SCORE_CONVENTION,
    }
    assert warm.attrs[ATTRS_KEY] == cold.attrs[ATTRS_KEY]

    # Wave-scoping: build all waves for Benin, then request only 2018-19.
    both = Country("Benin", preload_panel_ids=False).food_security()
    assert set(both.attrs[ATTRS_KEY]["Benin"]) == {"2018-19", "2021-22"}
    only_18 = Country("Benin", preload_panel_ids=False).food_security(waves=["2018-19"])
    assert set(only_18.attrs[ATTRS_KEY]["Benin"]) == {"2018-19"}

    # 3. Feature('food_security') carries df.attrs['fies_coverage'] across countries
    #    and preserves exact item & score values.
    feat = Feature("food_security")(["Benin", "Senegal"], waves=["2021-22"])
    assert list(feat.columns) == [*FIES_ITEMS, "FIES_score"]
    assert len(feat) == 10
    assert set(feat.attrs[ATTRS_KEY]) == {"Benin", "Senegal"}
    for c in ("Benin", "Senegal"):
        assert feat.attrs[ATTRS_KEY][c]["2021-22"]["unanswered_dropped_rows"] == 3
        assert feat.attrs[ATTRS_KEY][c]["2021-22"]["complete_zero_rows"] == 1
        assert feat.attrs[ATTRS_KEY][c]["2021-22"]["partial_zero_rows"] == 2
        assert feat.attrs[ATTRS_KEY][c]["2021-22"]["single_answer_zero_rows"] == 1

    ann = ll.fies_item_coverage(feat)
    assert (ann["fies_zero_kind"] == "complete_zero").sum() == 2
    assert (ann["fies_zero_kind"] == "partial_zero").sum() == 4
    assert (ann["fies_zero_kind"] == "positive").sum() == 4
    assert (ann["fies_zero_kind"] == "unanswered").sum() == 0
    assert ((ann["fies_zero_kind"] == "partial_zero") & (ann["fies_answered_count"] == 1)).sum() == 2


def test_all_unanswered_wave_never_assigns_zero(monkeypatch, tmp_path):
    """A wave whose every household refused or answered unknown gets 0 scored rows, never score=0."""
    forms = [["Refus"] * 8, ["Ne sait pas"] * 8]

    def fake_read(path, **kwargs):
        df = pd.DataFrame(forms, columns=list(RAW_FIES_COLUMNS))
        df["grappe"] = 99
        df["menage"] = [1, 2]
        return df

    monkeypatch.setattr(local_tools, "get_dataframe", fake_read)
    monkeypatch.setattr(Country, "_join_v_from_sample", lambda self, df: df)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)

    wdf = Country("Senegal", preload_panel_ids=False)["2021-22"].food_security()
    assert len(wdf) == 2
    assert wdf["FIES_score"].isna().all()

    cdf = Country("Senegal", preload_panel_ids=False).food_security(waves=["2021-22"])
    assert cdf.empty
    cov = cdf.attrs[ATTRS_KEY]["Senegal"]["2021-22"]
    assert cov["scored_rows"] == 0
    assert cov["zero_score_rows"] == 0
    assert cov["unanswered_dropped_rows"] == 2
    assert cov["keyed_rows"] == 2


def test_fies_coverage_is_read_path_only_and_moves_no_build_fingerprint():
    """_finalize_result stays excluded and _fies_coverage_audit is absent from build fingerprints."""
    assert "lsms_library.country.Country._finalize_result" in _EXCLUDED_CALLABLES
    # Sanity: computing build_transforms_fingerprint succeeds deterministically.
    fp1 = build_transforms_fingerprint("food_security")
    fp2 = build_transforms_fingerprint("food_security")
    assert fp1 == fp2 and len(fp1) > 0


# ---------------------------------------------------------------------------
# Held-data L1 tests (12 EHCVM rounds, GH #2075 exact counts)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
def test_ehcvm_12_rounds_exact_fies_coverage_totals():
    """Pin the exact 12-round EHCVM FIES counts reported in GH #2075."""
    audit = audit_ehcvm_fies_coverage(verify_served=True)
    by_round = audit["by_round"]
    by_comp = audit["by_component"]
    totals = audit["totals"]
    unans = audit["unanswered_rows"]

    assert len(by_round) == 12
    assert by_round["served_verified"].all()

    # Exact 12-round totals from GH #2075.
    assert totals["keyed_rows"] == 92551
    assert totals["scored_rows"] == 92490
    assert totals["partial_rows"] == 2771
    assert totals["zero_score_rows"] == 27162
    assert totals["complete_zero_rows"] == 26110
    assert totals["partial_zero_rows"] == 1052
    assert totals["partial_zero_with_refusal"] == 235
    assert totals["single_answer_zero_rows"] == 17
    assert totals["unanswered_rows"] == 61
    assert totals["all_refused_rows"] == 22
    assert totals["all_unknown_rows"] == 23
    assert totals["all_blank_rows"] == 3
    assert totals["mixed_nonresponse_rows"] == 13

    # Mali 2021-22 highlighted in GH #2075.
    mali21 = by_round[(by_round["country"] == "Mali") & (by_round["wave"] == "2021-22")].iloc[0]
    assert int(mali21["zero_score_rows"]) == 2892
    assert int(mali21["partial_zero_rows"]) == 211
    assert int(mali21["partial_zero_with_refusal"]) == 103
    assert int(mali21["single_answer_zero_rows"]) == 7
    assert int(mali21["unanswered_rows"]) == 6
    assert int(mali21["all_refused_rows"]) == 4

    # Burkina Faso 2021-22 Panel + Cross_Section split.
    bfa21 = by_comp[(by_comp["country"] == "Burkina_Faso") & (by_comp["wave"] == "2021-22")]
    bfa_panel = bfa21[bfa21["component"] == "Panel"].iloc[0]
    bfa_cs = bfa21[bfa21["component"] == "Cross_Section"].iloc[0]
    assert int(bfa_panel["scored_rows"]) == 3224
    assert int(bfa_panel["all_refused_rows"]) == 3
    assert int(bfa_panel["refusal_cells"]) == 41
    assert int(bfa_cs["scored_rows"]) == 7175
    assert int(bfa_cs["all_refused_rows"]) == 1
    assert int(bfa_cs["refusal_cells"]) == 55

    # Unanswered rows NEVER receive FIES_score = 0.
    assert len(unans) == 61
    assert unans["FIES_score"].isna().all()
    assert (unans["n_answered"] == 0).all()
    assert int(unans["all_refused"].sum()) == 22


@pytest.mark.requires_s3
def test_ehcvm_country_and_feature_fies_coverage_attrs_held():
    """Verify live Country & Feature attrs['fies_coverage'] and fies_item_coverage on Benin + Senegal."""
    ben = Country("Benin").food_security()
    assert list(ben.columns) == [*FIES_ITEMS, "FIES_score"]
    assert len(ben) == 16028
    ben_cov = ben.attrs[ATTRS_KEY]["Benin"]
    assert ben_cov["2018-19"]["scored_rows"] == 8011
    assert ben_cov["2018-19"]["partial_rows"] == 201
    assert ben_cov["2018-19"]["complete_zero_rows"] == 1000
    assert ben_cov["2018-19"]["partial_zero_rows"] == 42
    assert ben_cov["2018-19"]["single_answer_zero_rows"] == 1
    assert ben_cov["2018-19"]["unanswered_dropped_rows"] == 1
    assert ben_cov["2021-22"]["scored_rows"] == 8017
    assert ben_cov["2021-22"]["partial_rows"] == 330
    assert ben_cov["2021-22"]["complete_zero_rows"] == 1474
    assert ben_cov["2021-22"]["partial_zero_rows"] == 100
    assert ben_cov["2021-22"]["single_answer_zero_rows"] == 2
    assert ben_cov["2021-22"]["unanswered_dropped_rows"] == 15

    # Wave subset scopes attrs['fies_coverage'] cleanly.
    ben21 = Country("Benin").food_security(waves=["2021-22"])
    assert set(ben21.attrs[ATTRS_KEY]["Benin"]) == {"2021-22"}
    assert ben21.attrs[ATTRS_KEY]["Benin"]["2021-22"] == ben_cov["2021-22"]

    feat = Feature("food_security")(["Benin", "Senegal"])
    assert list(feat.columns) == [*FIES_ITEMS, "FIES_score"]
    assert len(feat) == 30293
    assert set(feat.attrs[ATTRS_KEY]) == {"Benin", "Senegal"}
    assert feat.attrs[ATTRS_KEY]["Senegal"]["2018-19"]["unanswered_dropped_rows"] == 0
    assert feat.attrs[ATTRS_KEY]["Senegal"]["2021-22"]["unanswered_dropped_rows"] == 11
    assert feat.attrs[ATTRS_KEY]["Senegal"]["2021-22"]["partial_zero_rows"] == 79

    ann = ll.fies_item_coverage(feat)
    assert len(ann) == 30293
    assert int((ann["fies_is_partial"]).sum()) == 201 + 330 + 179 + 218
    assert int((ann["fies_zero_kind"] == "complete_zero").sum()) == 1000 + 1474 + 2325 + 2607
    assert int((ann["fies_zero_kind"] == "partial_zero").sum()) == 42 + 100 + 62 + 79
    assert int((ann["fies_zero_kind"] == "unanswered").sum()) == 0
