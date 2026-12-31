"""GH #787 Remaining Item 3: Guatemala and Serbia numeric-target prose & contracts.

Verifies:
1. Stale pre-refusal prose claims in Guatemala/_/categorical_mapping.org
   (FCT code) and Serbia/_/categorical_mapping.org (proizvod) are replaced
   with accurate descriptions of Country._relabel_j's LabelUnavailableError
   refusal on numeric columns and direct df_from_orgfile readers.
2. Parsed harmonize_food and harmonize_education Org tables remain intact
   under both to_numeric=True and to_numeric=False.
3. Offline synthetic frames (non-numeric 'syn_hh_*' / 'syn_ea_*' IDs) and
   held-data Guatemala (2000) / Serbia (2007) frames enforce numeric-target
   refusal (LabelUnavailableError), Guatemala's ambiguous '2000' refusal
   (LabelAmbiguousError), Serbia's 1:1 'Serbian Label' relabelling, and
   Feature Contract B degradation.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.country import LabelAmbiguousError, LabelPassThroughWarning
from lsms_library.errors import LabelUnavailableError
from lsms_library.local_tools import all_dfs_from_orgfile, df_from_orgfile
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Offline tests: prose accuracy, Org table structure, synthetic _relabel_j
# ---------------------------------------------------------------------------


def test_guatemala_categorical_mapping_prose_accurate():
    org = countries_root() / "Guatemala" / "_" / "categorical_mapping.org"
    text = org.read_text(encoding="utf-8")

    # Stale pre-refusal claim removed
    assert "=labels='FCT code'= is the spelling that" not in text

    # Accurate post-refusal documentation present
    assert "LabelUnavailableError" in text
    assert "df_from_orgfile('./categorical_mapping.org'" in text
    assert "_/fct.py" in text
    assert "Country('Guatemala').categorical_mapping['harmonize_food']['FCT code']" in text


def test_serbia_categorical_mapping_prose_accurate():
    org = countries_root() / "Serbia" / "_" / "categorical_mapping.org"
    text = org.read_text(encoding="utf-8")

    # Stale pre-refusal claim removed
    assert "so a =labels='proizvod'= request returns =101=" not in text

    # Accurate post-refusal documentation present
    assert "LabelUnavailableError" in text
    assert "labels='Serbian Label'" in text
    assert "df_from_orgfile(..., to_numeric=False)" in text
    assert "Country('Serbia').categorical_mapping['harmonize_food']['proizvod']" in text


def test_guatemala_and_serbia_org_tables_schema_and_dtypes():
    gt_org = countries_root() / "Guatemala" / "_" / "categorical_mapping.org"
    rs_org = countries_root() / "Serbia" / "_" / "categorical_mapping.org"

    # Guatemala tables
    gt_all_num = all_dfs_from_orgfile(str(gt_org), to_numeric=True, encoding="utf-8")
    gt_all_str = all_dfs_from_orgfile(str(gt_org), to_numeric=False, encoding="utf-8")
    assert set(gt_all_num) == {"harmonize_education", "harmonize_food"}
    assert set(gt_all_str) == {"harmonize_education", "harmonize_food"}

    gt_hf_num = df_from_orgfile(str(gt_org), name="harmonize_food", to_numeric=True, encoding="utf-8")
    gt_hf_str = df_from_orgfile(str(gt_org), name="harmonize_food", to_numeric=False, encoding="utf-8")
    pd.testing.assert_frame_equal(gt_all_num["harmonize_food"], gt_hf_num, check_exact=True)
    pd.testing.assert_frame_equal(gt_all_str["harmonize_food"], gt_hf_str, check_exact=True)
    assert gt_hf_num.shape == (99, 3)
    assert list(gt_hf_num.columns) == ["Preferred Label", "2000", "FCT code"]
    assert pd.api.types.is_numeric_dtype(gt_hf_num["FCT code"])
    assert not pd.api.types.is_numeric_dtype(gt_hf_num["2000"])
    assert gt_hf_num["Preferred Label"].nunique() == 96
    gt_dups = set(
        gt_hf_num.loc[gt_hf_num.duplicated(subset=["Preferred Label"], keep=False), "Preferred Label"]
    )
    assert gt_dups == {"Bananas", "Beef", "Pork"}
    assert gt_all_num["harmonize_education"].shape == (9, 2)

    gt_cm_hf = ll.Country("Guatemala").categorical_mapping["harmonize_food"]
    pd.testing.assert_frame_equal(gt_cm_hf, gt_hf_num, check_exact=True)

    # Serbia tables
    rs_all_num = all_dfs_from_orgfile(str(rs_org), to_numeric=True, encoding="utf-8")
    rs_all_str = all_dfs_from_orgfile(str(rs_org), to_numeric=False, encoding="utf-8")
    assert set(rs_all_num) == {"harmonize_education", "harmonize_food"}
    assert set(rs_all_str) == {"harmonize_education", "harmonize_food"}

    rs_hf_num = df_from_orgfile(str(rs_org), name="harmonize_food", to_numeric=True, encoding="utf-8")
    rs_hf_str = df_from_orgfile(str(rs_org), name="harmonize_food", to_numeric=False, encoding="utf-8")
    pd.testing.assert_frame_equal(rs_all_num["harmonize_food"], rs_hf_num, check_exact=True)
    pd.testing.assert_frame_equal(rs_all_str["harmonize_food"], rs_hf_str, check_exact=True)
    assert rs_hf_num.shape == (100, 4)
    assert list(rs_hf_num.columns) == ["Preferred Label", "proizvod", "Serbian Label", "FCT ID"]
    assert pd.api.types.is_integer_dtype(rs_hf_num["proizvod"])
    assert pd.api.types.is_numeric_dtype(rs_hf_num["FCT ID"])
    assert rs_hf_num["FCT ID"].isna().all()
    assert not pd.api.types.is_numeric_dtype(rs_hf_num["Serbian Label"])
    assert rs_hf_num["Preferred Label"].nunique() == 100
    assert rs_hf_num["Serbian Label"].nunique() == 100
    # Zero-padded codes preserved when wave script reads with to_numeric=False
    proizvod_str = rs_hf_str["proizvod"].str.strip()
    assert proizvod_str.iloc[0] == "0101"
    assert (proizvod_str.str.len() == 4).all()
    # Serbia education table keeps zero-padded codes via leading Unknown row
    rs_he_num = rs_all_num["harmonize_education"]
    assert rs_he_num.shape == (13, 2)
    assert "00" in set(rs_he_num["Original Label"])

    rs_cm_hf = ll.Country("Serbia").categorical_mapping["harmonize_food"]
    pd.testing.assert_frame_equal(rs_cm_hf, rs_hf_num, check_exact=True)


def _synthetic_food_frame(wave: str, items: list[str]) -> pd.DataFrame:
    """Build an offline food frame with clearly synthetic non-numeric IDs."""
    tuples = [
        (wave, f"syn_ea_{idx:02d}", f"syn_hh_{idx:02d}", item)
        for idx, item in enumerate(items, start=1)
    ]
    idx = pd.MultiIndex.from_tuples(tuples, names=["t", "v", "i", "j"])
    return pd.DataFrame({"Expenditure": [10.0 * (k + 1) for k in range(len(items))]}, index=idx)


def test_synthetic_guatemala_numeric_refusal_and_2000_ambiguity():
    gt = ll.Country("Guatemala")
    syn_unambig = _synthetic_food_frame("2000", ["Avocado", "Rice"])
    syn_ambig = _synthetic_food_frame("2000", ["Avocado", "Beef", "Pork", "Bananas"])

    for reagg in (False, True):
        with pytest.raises(LabelUnavailableError) as exc_info:
            gt._relabel_j(syn_unambig, "FCT code", reaggregate=reagg)
        assert isinstance(exc_info.value, KeyError)
        assert "NUMERIC" in str(exc_info.value)
        assert "FCT code" in str(exc_info.value)

    # Unambiguous subset resolves cleanly under '2000'
    with warnings.catch_warnings():
        warnings.simplefilter("error", LabelPassThroughWarning)
        rel = gt._relabel_j(syn_unambig, "2000", reaggregate=False)
    assert list(rel.index.get_level_values("j")) == ["aguacate", "arroz"]
    assert "labels_unmatched" not in rel.attrs

    # Multi-target Preferred Labels are refused unconditionally
    with pytest.raises(LabelAmbiguousError) as amb_info:
        gt._relabel_j(syn_ambig, "2000", reaggregate=False)
    rep = amb_info.value.report
    assert rep["n_ambiguous"] == 3
    assert set(rep["ambiguous"]) == {"Bananas", "Beef", "Pork"}


def test_synthetic_serbia_numeric_refusal_and_serbian_label():
    rs = ll.Country("Serbia")
    syn = _synthetic_food_frame("2007", ["White Bread", "Beef", "Milk"])

    for target in ("proizvod", "FCT ID"):
        for reagg in (False, True):
            with pytest.raises(LabelUnavailableError) as exc_info:
                rs._relabel_j(syn, target, reaggregate=reagg)
            assert isinstance(exc_info.value, KeyError)
            assert "NUMERIC" in str(exc_info.value)
            assert target in str(exc_info.value)

    with warnings.catch_warnings():
        warnings.simplefilter("error", LabelPassThroughWarning)
        rel_full = rs._relabel_j(syn, "Serbian Label", reaggregate=False)
        rel_bare = rs._relabel_j(syn, "Serbian", reaggregate=False)
    pd.testing.assert_frame_equal(rel_full, rel_bare, check_exact=True)
    assert list(rel_full.index.get_level_values("j")) == ["Beli hleb", "Goveđe meso", "Mleko"]
    assert "labels_unmatched" not in rel_full.attrs


# ---------------------------------------------------------------------------
# Held-data tests (@pytest.mark.requires_s3): module-scoped single-load fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def guatemala_country():
    return ll.Country("Guatemala")


@pytest.fixture(scope="module")
def serbia_country():
    return ll.Country("Serbia")


@pytest.fixture(scope="module")
def guatemala_frames(guatemala_country):
    return {
        "food_acquired": guatemala_country.food_acquired(),
        "food_expenditures": guatemala_country.food_expenditures(),
        "individual_education": guatemala_country.individual_education(),
    }


@pytest.fixture(scope="module")
def serbia_frames(serbia_country):
    return {
        "food_acquired": serbia_country.food_acquired(),
        "food_expenditures": serbia_country.food_expenditures(),
        "individual_education": serbia_country.individual_education(),
    }


@pytest.mark.requires_s3
def test_held_data_default_preferred_frames_sane(guatemala_frames, serbia_frames):
    gt_fa = guatemala_frames["food_acquired"]
    gt_fe = guatemala_frames["food_expenditures"]
    gt_ie = guatemala_frames["individual_education"]

    assert len(gt_fa) > 0
    assert len(gt_fe) > 0
    assert len(gt_ie) > 0
    assert gt_fa.index.get_level_values("j").nunique() == 96
    assert gt_fe.index.get_level_values("j").nunique() == 96
    assert gt_fe["Expenditure"].sum() > 0
    assert "Educational Attainment" in gt_ie.columns
    assert gt_ie["Educational Attainment"].notna().any()

    rs_fa = serbia_frames["food_acquired"]
    rs_fe = serbia_frames["food_expenditures"]
    rs_ie = serbia_frames["individual_education"]

    assert len(rs_fa) > 0
    assert len(rs_fe) > 0
    assert len(rs_ie) > 0
    assert rs_fa.index.get_level_values("j").nunique() == 100
    assert rs_fe.index.get_level_values("j").nunique() == 100
    assert rs_fe["Expenditure"].sum() > 0
    assert "Educational Attainment" in rs_ie.columns
    assert rs_ie["Educational Attainment"].notna().any()


@pytest.mark.requires_s3
def test_held_data_guatemala_labels_contract(guatemala_country, guatemala_frames):
    gt_fa = guatemala_frames["food_acquired"]
    gt_fe = guatemala_frames["food_expenditures"]

    # Numeric target 'FCT code' refused on loaded frames and end-to-end accessors
    with pytest.raises(LabelUnavailableError, match="NUMERIC"):
        guatemala_country._relabel_j(gt_fa, "FCT code", reaggregate=False)
    with pytest.raises(LabelUnavailableError, match="NUMERIC"):
        guatemala_country.food_acquired(labels="FCT code")
    with pytest.raises(LabelUnavailableError, match="NUMERIC"):
        guatemala_country.food_expenditures(labels="FCT code")

    # String target '2000' refused unconditionally due to 3 ambiguous Preferred Labels
    with pytest.raises(LabelAmbiguousError) as fa_err:
        guatemala_country._relabel_j(gt_fa, "2000", reaggregate=False)
    assert fa_err.value.report["n_ambiguous"] == 3
    assert set(fa_err.value.report["ambiguous"]) == {"Bananas", "Beef", "Pork"}

    with pytest.raises(LabelAmbiguousError) as fe_err:
        guatemala_country.food_expenditures(labels="2000")
    assert fe_err.value.report["n_ambiguous"] == 3
    assert set(fe_err.value.report["ambiguous"]) == {"Bananas", "Beef", "Pork"}
    assert fe_err.value.report["n_values"] == gt_fe.index.get_level_values("j").nunique()


@pytest.mark.requires_s3
def test_held_data_serbia_labels_contract(serbia_country, serbia_frames):
    rs_fa = serbia_frames["food_acquired"]
    rs_fe = serbia_frames["food_expenditures"]

    # Numeric targets 'proizvod' (int64) and 'FCT ID' (float64 blank scaffold) refused
    for target in ("proizvod", "FCT ID"):
        with pytest.raises(LabelUnavailableError, match="NUMERIC"):
            serbia_country._relabel_j(rs_fa, target, reaggregate=False)
        with pytest.raises(LabelUnavailableError, match="NUMERIC"):
            serbia_country.food_acquired(labels=target)
        with pytest.raises(LabelUnavailableError, match="NUMERIC"):
            serbia_country.food_expenditures(labels=target)

    # String target 'Serbian Label' (and bare 'Serbian') succeeds cleanly 1:1
    with warnings.catch_warnings():
        warnings.simplefilter("error", LabelPassThroughWarning)
        fa_sr = serbia_country.food_acquired(labels="Serbian Label")
        fa_sr_bare = serbia_country.food_acquired(labels="Serbian")
        fe_sr = serbia_country.food_expenditures(labels="Serbian Label")

    pd.testing.assert_frame_equal(fa_sr, fa_sr_bare, check_exact=True)
    assert len(fa_sr) == len(rs_fa)
    assert len(fe_sr) == len(rs_fe)
    assert fa_sr.index.get_level_values("j").nunique() == 100
    assert fe_sr.index.get_level_values("j").nunique() == 100
    assert "Goveđe meso" in set(fa_sr.index.get_level_values("j"))
    assert "labels_unmatched" not in fa_sr.attrs
    assert "labels_unmatched" not in fe_sr.attrs
    assert fe_sr["Expenditure"].sum() == pytest.approx(rs_fe["Expenditure"].sum())


@pytest.mark.requires_s3
def test_held_data_feature_contract_b_degradation(serbia_frames):
    rs_fe = serbia_frames["food_expenditures"]

    for target in ("FCT code", "proizvod", "FCT ID"):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out = ll.Feature("food_expenditures")(["Guatemala", "Serbia"], labels=target)
        assert len(out) == 0
        assert out.attrs.get("labels_unavailable") == ["Guatemala", "Serbia"]
        contract_b_warns = [
            w for w in caught
            if issubclass(w.category, UserWarning) and "unavailable" in str(w.message)
        ]
        assert len(contract_b_warns) == 1

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out_sr = ll.Feature("food_expenditures")(["Guatemala", "Serbia"], labels="Serbian Label")
    assert sorted(out_sr.index.get_level_values("country").unique()) == ["Serbia"]
    assert out_sr.attrs.get("labels_unavailable") == ["Guatemala"]
    assert out_sr.index.get_level_values("j").nunique() == 100
    assert out_sr["Expenditure"].sum() == pytest.approx(rs_fe["Expenditure"].sum())
    contract_b_warns = [
        w for w in caught
        if issubclass(w.category, UserWarning) and "unavailable" in str(w.message)
    ]
    assert len(contract_b_warns) == 1
