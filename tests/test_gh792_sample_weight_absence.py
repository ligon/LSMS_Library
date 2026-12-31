"""Regression tests for GH #792: GhanaSPS (2013-14, 2017-18) and Tajikistan (1999)
sample weight absence recorded in sampling metadata and absent-column declarations.

Unweighted waves must keep ``weight`` as NA and must never be filled with
synthetic unit weights (1.0).
"""
from __future__ import annotations

import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import absent_columns as A
from lsms_library import country as C
from lsms_library import sampling as S
from lsms_library.paths import countries_root, data_root


# ---------------------------------------------------------------------------
# Source-free metadata, schema & hash-invariance tests
# ---------------------------------------------------------------------------

def test_ghanasps_sampling_records_document_weight_absence():
    """GhanaSPS/_/sampling.yml validates cleanly and records weight availability."""
    S.sampling_records.cache_clear()
    recs = S.sampling_records("GhanaSPS")
    assert set(recs) == {"2009-10", "2013-14", "2017-18"}

    for wave, expected_holds in (
        ("2009-10", "geographic-proxy"),
        ("2013-14", "absent"),
        ("2017-18", "geographic-proxy"),
    ):
        rec = recs[wave]
        assert rec.strata_holds == expected_holds
        assert rec.design_tag is None and not rec.documented
        assert rec.get("panel") is None
        assert rec.served_strata["source_type"] == "derived-from-data"

    note_09 = recs["2009-10"].served_strata["note"]
    assert "hhweight3" in note_09 and "5,009" in note_09 and "2009-10" in note_09

    note_13 = recs["2013-14"].served_strata["note"]
    assert "4,774" in note_13
    assert "01a_consent.dta" in note_13
    assert "key_hhinfo_panel.xlsx" in note_13
    assert "89" in note_13
    assert "1.0" in note_13

    note_17 = recs["2017-18"].served_strata["note"]
    assert "5,669" in note_17
    assert "00_hh_info.dta" in note_17
    assert "100" in note_17
    assert "1.0" in note_17


def test_tajikistan_sampling_and_absent_columns_schema():
    """Tajikistan/_/absent_columns.yml and sampling.yml validate cleanly."""
    A._load_records.cache_clear()
    S.sampling_records.cache_clear()

    tjk = ll.Country("Tajikistan", preload_panel_ids=False)
    scheme_path = Path(countries_root()) / "Tajikistan" / "_" / "data_scheme.yml"
    scheme = yaml.safe_load(scheme_path.read_text(encoding="utf-8"))["Data Scheme"]
    required = C._required_scheme_columns(scheme["sample"])
    assert "weight" in required and "strata" in required
    assert "panel_weight" not in required  # declared optional: true

    listed = A.absent_columns("Tajikistan", "sample")
    assert set(listed) == {"1999"}
    assert set(listed["1999"]) == {"weight", "strata"}
    A.check_against_scheme(
        listed,
        country="Tajikistan",
        table="sample",
        waves=tjk.waves,
        required=required,
    )
    # Site B stays active: no status/evidence suppression on Tajikistan sample.
    assert A.site_b_absent_columns("Tajikistan", "sample") == {}

    reason = listed["1999"]["weight"]
    assert "SHLDDTA.DTA" in reason
    assert "125" in reason
    assert "16" in reason
    assert "1.0" in reason

    recs = S.sampling_records("Tajikistan")
    assert set(recs) == {"1999", "2003", "2007", "2009"}
    rec_99 = recs["1999"]
    assert rec_99.strata_holds == "absent"
    assert rec_99.design_tag is None and not rec_99.documented
    note_99 = rec_99.served_strata["note"]
    assert "SHLDDTA.DTA" in note_99
    assert "125" in note_99
    assert "16" in note_99
    assert "1.0" in note_99


def test_tajikistan_config_comments_and_yaml_structure():
    """Tajikistan data_scheme.yml and 1999 data_info.yml document 1999 weight absence."""
    root = Path(countries_root()) / "Tajikistan"
    scheme_text = (root / "_" / "data_scheme.yml").read_text(encoding="utf-8")
    info_text = (root / "1999" / "_" / "data_info.yml").read_text(encoding="utf-8")

    assert "1999" in scheme_text and "SHLDDTA.DTA" in scheme_text and "1.0" in scheme_text
    assert "SHLDDTA.DTA" in info_text and "125" in info_text and "1.0" in info_text

    scheme = yaml.safe_load(scheme_text)["Data Scheme"]["sample"]
    assert scheme["weight"] == "float"
    assert scheme["panel_weight"] == {"type": "float", "optional": True}

    info = yaml.safe_load(info_text)["sample"]
    assert set(info["myvars"]) == {"v", "Rural"}
    assert "weight" not in info["myvars"]


def test_metadata_files_move_zero_cache_hashes_and_refuse_optional_column(
    tmp_path, monkeypatch
):
    """sampling.yml and absent_columns.yml move 0 cache hashes; optional columns are refused."""
    conf = tmp_path / "countries"
    data = tmp_path / "data"
    own = conf / "Tajikistan"
    (own / "_").mkdir(parents=True)
    (own / "_" / "data_scheme.yml").write_text(
        "Country: Tajikistan\n"
        "Waves: ['1999', '2003']\n"
        "Data Scheme:\n"
        "  sample:\n"
        "    index: (i, t)\n"
        "    v: str\n"
        "    weight: float\n"
        "    panel_weight:\n"
        "      type: float\n"
        "      optional: true\n"
        "    strata: str\n"
        "    Rural: str\n",
        encoding="utf-8",
    )
    for w in ("1999", "2003"):
        (own / w / "_").mkdir(parents=True)
        (own / w / "Data").mkdir(parents=True)
        (own / w / "Data" / "s.csv").write_text(
            "hh,ea,wgt,st,rur\n"
            "syn_hh_01,syn_ea_01,1.5,syn_st_01,Rural\n"
            "syn_hh_02,syn_ea_02,0.5,syn_st_02,Urban\n",
            encoding="utf-8",
        )
        extra = "" if w == "1999" else "    weight: wgt\n    strata: st\n"
        (own / w / "_" / "data_info.yml").write_text(
            f"Wave: '{w}'\n"
            "sample:\n"
            "  file: s.csv\n"
            "  idxvars:\n"
            "    i: hh\n"
            "  myvars:\n"
            "    v: ea\n"
            "    Rural: rur\n"
            + extra,
            encoding="utf-8",
        )

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(conf))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")
    countries_root.cache_clear()
    data_root.cache_clear()
    A._load_records.cache_clear()
    S.sampling_records.cache_clear()

    try:
        c = ll.Country("Tajikistan", preload_panel_ids=False)
        before_table = c._table_cache_hash("sample", c.waves)
        before_waves = {w: c[w]._input_hash("sample") for w in c.waves}

        (own / "_" / "sampling.yml").write_text(
            "Sampling:\n"
            "  '1999':\n"
            "    served_strata:\n"
            "      holds: absent\n"
            "      source_type: derived-from-data\n"
            "      confidence: high\n"
            "      locator: '1999/_/data_info.yml'\n"
            "      note: 'Synthetic test note: weight absent, never 1.0.'\n",
            encoding="utf-8",
        )
        (own / "_" / "absent_columns.yml").write_text(
            "absent_columns:\n"
            "  - table: sample\n"
            "    waves: ['1999']\n"
            "    columns: [weight, strata]\n"
            "    reason: Synthetic test declaration.\n",
            encoding="utf-8",
        )

        assert c._table_cache_hash("sample", c.waves) == before_table
        assert {w: c[w]._input_hash("sample") for w in c.waves} == before_waves

        # Listing optional panel_weight must be refused by check_against_scheme.
        (own / "_" / "absent_columns.yml").write_text(
            "absent_columns:\n"
            "  - table: sample\n"
            "    waves: ['1999']\n"
            "    columns: [weight, panel_weight, strata]\n"
            "    reason: Invalid optional column test.\n",
            encoding="utf-8",
        )
        A._load_records.cache_clear()
        with pytest.raises(A.AbsentColumnConfigError, match="panel_weight"):
            A.check_against_scheme(
                A.absent_columns("Tajikistan", "sample"),
                country="Tajikistan",
                table="sample",
                waves=c.waves,
                required=["v", "weight", "strata", "Rural"],
            )
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
        A._load_records.cache_clear()
        S.sampling_records.cache_clear()


def test_build_transforms_closure_parts_and_metadata_exclusion():
    """_BUILD_TRANSFORMS closures stay non-empty and exclude sampling/absent_columns."""
    all_parts: list[str] = []
    for _name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0
        all_parts.extend(parts)
    leaked = [
        p.split("=")[0]
        for p in all_parts
        if "lsms_library.sampling" in p or "lsms_library.absent_columns" in p
    ]
    assert not leaked, f"read-path metadata modules leaked into build transforms: {leaked}"


# ---------------------------------------------------------------------------
# Held-data tests (module-scoped fixtures load each frame ONCE)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def ghanasps_sample() -> pd.DataFrame:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("GhanaSPS").sample()


@pytest.fixture(scope="module")
def tajikistan_sample() -> pd.DataFrame:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Tajikistan").sample()


@pytest.fixture(scope="module")
def feature_sample_both() -> pd.DataFrame:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Feature("sample")(["GhanaSPS", "Tajikistan"])


@pytest.mark.requires_s3
def test_ghanasps_sample_weight_absence(ghanasps_sample: pd.DataFrame):
    """GhanaSPS serves positive weights in 2009-10 and all-NA in 2013-14 and 2017-18."""
    df = ghanasps_sample
    assert len(df) == 5009 + 4774 + 5669

    w09 = df.xs("2009-10", level="t")
    assert len(w09) == 5009
    assert w09["v"].nunique(dropna=True) == 334
    assert w09["weight"].notna().all() and (w09["weight"] > 0).all()
    assert w09["panel_weight"].equals(w09["weight"])
    assert w09["strata"].notna().all()
    assert w09["Rural"].notna().all()

    w13 = df.xs("2013-14", level="t")
    assert len(w13) == 4774
    assert w13["v"].nunique(dropna=True) == 334
    assert w13["weight"].isna().all()
    assert w13["panel_weight"].isna().all()
    assert w13["strata"].isna().all()
    assert w13["Rural"].isna().all()

    w17 = df.xs("2017-18", level="t")
    assert len(w17) == 5669
    assert w17["v"].nunique(dropna=True) == 334
    assert w17["weight"].isna().all()
    assert w17["panel_weight"].isna().all()
    assert w17["strata"].notna().all()
    assert w17["Rural"].isna().all()

    assert df.attrs[S.ATTRS_RESOLUTION_KEY] == {"GhanaSPS": "exact"}
    attached = df.attrs[S.ATTRS_KEY]["GhanaSPS"]
    assert set(attached) == {"2009-10", "2013-14", "2017-18"}
    assert "1.0" in attached["2013-14"].served_strata["note"]
    assert "1.0" in attached["2017-18"].served_strata["note"]


@pytest.mark.requires_s3
def test_tajikistan_sample_weight_absence(tajikistan_sample: pd.DataFrame):
    """Tajikistan serves all-NA weight in 1999 and positive weights in 2003, 2007, 2009."""
    df = tajikistan_sample
    assert len(df) == 2000 + 4160 + 4860 + 1503

    w99 = df.xs("1999", level="t")
    assert len(w99) == 2000
    assert w99["v"].nunique(dropna=True) == 125
    assert w99["weight"].isna().all()
    assert w99["strata"].isna().all()
    assert w99["Rural"].notna().all()

    for wave, n_rows, n_psu, has_strata in (
        ("2003", 4160, 208, False),
        ("2007", 4860, 270, True),
        ("2009", 1503, 167, True),
    ):
        sub = df.xs(wave, level="t")
        assert len(sub) == n_rows
        assert sub["v"].nunique(dropna=True) == n_psu
        assert sub["weight"].notna().all() and (sub["weight"] > 0).all()
        if has_strata:
            assert sub["strata"].notna().all()
        else:
            assert sub["strata"].isna().all()

    assert df.attrs[S.ATTRS_RESOLUTION_KEY] == {"Tajikistan": "exact"}
    attached = df.attrs[S.ATTRS_KEY]["Tajikistan"]
    assert set(attached) == {"1999", "2003", "2007", "2009"}
    assert "SHLDDTA.DTA" in attached["1999"].served_strata["note"]

    # Single-wave 1999 read serves typed empty weight/strata without arrival warning.
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        only_99 = ll.Country("Tajikistan").sample(waves=["1999"])
    arrived = [w for w in seen if issubclass(w.category, A.AbsentColumnArrivedWarning)]
    assert not arrived
    assert len(only_99) == 2000
    assert only_99["weight"].isna().all()
    assert only_99["strata"].isna().all()
    assert set(only_99.attrs[S.ATTRS_KEY]["Tajikistan"]) == {"1999"}


@pytest.mark.requires_s3
def test_feature_sample_preserves_sampling_attrs_and_na_weights(
    feature_sample_both: pd.DataFrame,
):
    """Feature('sample')(['GhanaSPS', 'Tajikistan']) preserves NA weights and attrs."""
    feat = feature_sample_both
    assert len(feat) == (5009 + 4774 + 5669) + (2000 + 4160 + 4860 + 1503)

    for country, wave in (
        ("GhanaSPS", "2013-14"),
        ("GhanaSPS", "2017-18"),
        ("Tajikistan", "1999"),
    ):
        sub = feat.xs((country, wave), level=("country", "t"))
        assert sub["weight"].isna().all(), (country, wave)

    for country, wave in (
        ("GhanaSPS", "2009-10"),
        ("Tajikistan", "2003"),
        ("Tajikistan", "2007"),
        ("Tajikistan", "2009"),
    ):
        sub = feat.xs((country, wave), level=("country", "t"))
        assert sub["weight"].notna().all() and (sub["weight"] > 0).all(), (country, wave)

    assert feat.attrs[S.ATTRS_RESOLUTION_KEY] == {
        "GhanaSPS": "exact",
        "Tajikistan": "exact",
    }
    assert set(feat.attrs[S.ATTRS_KEY]["GhanaSPS"]) == {"2009-10", "2013-14", "2017-18"}
    assert set(feat.attrs[S.ATTRS_KEY]["Tajikistan"]) == {"1999", "2003", "2007", "2009"}
