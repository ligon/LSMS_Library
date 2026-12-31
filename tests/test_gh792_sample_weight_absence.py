"""Regression tests for GH #792: GhanaSPS (2013-14, 2017-18) and Tajikistan (1999)
sample weight absence recorded in sampling metadata and absent-column declarations.

Unweighted waves must keep ``weight`` as NA and must never be filled with
synthetic unit weights (1.0).
"""
from __future__ import annotations

import warnings
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import absent_columns as A
from lsms_library import country as C
from lsms_library import null_read_audit as N
from lsms_library import sampling as S
from lsms_library.local_tools import read_parquet_cache_waves
from lsms_library.paths import countries_root, data_root
from tests._held_checks import private_held_check
from tests.released_data import names_no_household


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
    assert "baseline" in note_09 and "panel_weight" in note_09
    assert "ppweight3" in note_09 and "per-person" in note_09

    root = countries_root() / "GhanaSPS"
    baseline = yaml.safe_load((root / "2009-10/_/data_info.yml").read_text(encoding="utf-8"))["sample"]
    assert baseline["myvars"]["weight"] == baseline["myvars"]["panel_weight"] == "hhweight3"


@pytest.mark.parametrize(
    "wave,rows,source,count",
    [
        ("2013-14", "4,774", "01a_consent.dta", 89),
        ("2017-18", "5,669", "00_hh_info.dta", 100),
    ],
)
def test_ghana_followup_inventory_scope(wave, rows, source, count):
    """The historical inventory and the report about publication are distinct."""
    path = countries_root() / "GhanaSPS" / wave / "_/data_info.yml"
    sample = yaml.safe_load(path.read_text(encoding="utf-8"))["sample"]
    assert Path(sample["file"]).name == source
    assert {"weight", "panel_weight"}.isdisjoint(sample["myvars"])
    note = S.sampling_records("GhanaSPS")[wave].served_strata["note"]
    assert rows in note and source in note
    assert f"2026-08-19 inventory of {count} Stata files then held" in note
    assert "identified no sampling or panel weight" in note
    assert "#140 separately reported no published sampling weight" in note
    assert "remain NA" in note and "1.0" in note
    if wave == "2013-14":
        assert "key_hhinfo_panel.xlsx" in note and "wave 2 blank" in note
    else:
        assert "key_hhinfo_panel.xlsx" not in note
        assert "ten additions from Harvard Dataverse v1.2" in note
        assert "outside that inventory" in note and "SOURCE.org" in note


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
    assert "16 Stata files" in reason and "stratum" in reason

    recs = S.sampling_records("Tajikistan")
    assert set(recs) == {"1999", "2003", "2007", "2009"}
    rec_99 = recs["1999"]
    assert rec_99.strata_holds == "absent"
    assert rec_99.design_tag is None and not rec_99.documented
    note_99 = rec_99.served_strata["note"]
    assert "16 Stata files" in rec_99.served_strata["locator"]
    assert "oversample membership remains unverified" in note_99.lower()
    for text in (reason, note_99):
        assert "SHLDDTA.DTA" in text and "125 pop_pt PSUs" in text
        assert "Basic Information Document" in text and "catalog 279" in text
        assert "no weighting variables" in text
        assert "remain NA" in text and "1.0" in text


def test_tajikistan_config_comments_and_yaml_structure():
    """Tajikistan data_scheme.yml and 1999 data_info.yml document 1999 weight absence."""
    root = Path(countries_root()) / "Tajikistan"
    scheme_text = (root / "_" / "data_scheme.yml").read_text(encoding="utf-8")
    info_text = (root / "1999" / "_" / "data_info.yml").read_text(encoding="utf-8")

    assert "1999" in scheme_text and "SHLDDTA.DTA" in scheme_text and "1.0" in scheme_text
    assert "SHLDDTA.DTA" in info_text and "125" in info_text and "1.0" in info_text
    block = info_text.split("sample:", 1)[1].split("file:", 1)[0]
    comment = " ".join(block.replace("#", "").split())
    assert "oversample membership remains unverified" in comment.lower()

    scheme = yaml.safe_load(scheme_text)["Data Scheme"]["sample"]
    assert scheme["weight"] == "float"
    assert scheme["panel_weight"] == {"type": "float", "optional": True}

    info = yaml.safe_load(info_text)["sample"]
    assert Path(info["file"]).name == "SHLDDTA.DTA"
    assert info["idxvars"]["i"] == ["pop_pt", "hhid"]
    assert info["myvars"]["v"] == "pop_pt"
    assert set(info["myvars"]) == {"v", "Rural"}
    assert "weight" not in info["myvars"]

    for wave, filename, variable in (
        ("2003", "new_expend.dta", "wgt_nat"),
        ("2007", "weights.dta", "weight"),
        ("2009", "weights2009.dta", "Weight"),
    ):
        sample = yaml.safe_load((root / wave / "_/data_info.yml").read_text(encoding="utf-8"))["sample"]
        weights = sample["df_weights"]
        assert Path(weights["file"]).name == filename
        assert weights["myvars"]["weight"] == variable


@pytest.fixture
def synthetic_sample(tmp_path, monkeypatch):
    """Use the shipped sample schema with only two invented, private CSVs."""
    source = countries_root() / "Tajikistan/_"
    scheme = yaml.safe_load((source / "data_scheme.yml").read_text(encoding="utf-8"))["Data Scheme"]
    conf = tmp_path / "countries"
    own = conf / "Tajikistan"
    (own / "_").mkdir(parents=True)
    config = {
        "Country": "Tajikistan",
        "Waves": ["1999", "2007"],
        "Data Scheme": {"sample": scheme["sample"]},
    }
    (own / "_/data_scheme.yml").write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    for wave in config["Waves"]:
        (own / wave / "_").mkdir(parents=True)
        csv = tmp_path / f"{wave}.csv"
        variables = {"v": "ea", "Rural": "rur"}
        if wave == "1999":
            csv.write_text("hh,ea,rur\nalpha,lime,Urban\nbeta,plum,Rural\n", encoding="utf-8")
        else:
            csv.write_text("hh,ea,rur,wgt,st\nmu,lilac,Rural,2.0,green\nnu,pear,Urban,6.0,orange\n", encoding="utf-8")
            variables.update(weight="wgt", strata="st")
        sample = {"file": str(csv), "idxvars": {"i": "hh"}, "myvars": variables}
        (own / wave / "_/data_info.yml").write_text(
            yaml.safe_dump({"Wave": wave, "sample": sample}, sort_keys=False), encoding="utf-8"
        )

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(conf))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data"))
    countries_root.cache_clear()
    data_root.cache_clear()
    A._load_records.cache_clear()
    S.sampling_records.cache_clear()
    try:
        country = ll.Country("Tajikistan", preload_panel_ids=False)
        assert country.file_path.resolve() == own.resolve()
        assert data_root().resolve() == (tmp_path / "data").resolve()
        yield country, source
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
        A._load_records.cache_clear()
        S.sampling_records.cache_clear()


def test_metadata_files_move_zero_cache_hashes_and_refuse_optional_column(synthetic_sample):
    """Neither metadata file changes a key. Optional columns cannot be listed."""
    c, source = synthetic_sample
    config = c.file_path / "_"
    before_table = c._table_cache_hash("sample", c.waves)
    before_waves = {w: c[w]._input_hash("sample") for w in c.waves}
    assert before_table and all(before_waves.values())
    for name in ("sampling.yml", "absent_columns.yml"):
        (config / name).write_bytes((source / name).read_bytes())
    assert c._table_cache_hash("sample", c.waves) == before_table
    assert {w: c[w]._input_hash("sample") for w in c.waves} == before_waves

    path = config / "absent_columns.yml"
    invalid = yaml.safe_load(path.read_text(encoding="utf-8"))
    invalid["absent_columns"][0]["columns"].append("panel_weight")
    path.write_text(yaml.safe_dump(invalid), encoding="utf-8")
    A._load_records.cache_clear()
    with pytest.raises(A.AbsentColumnConfigError, match="panel_weight"):
        A.check_against_scheme(
            A.absent_columns("Tajikistan", "sample"),
            country="Tajikistan",
            table="sample",
            waves=c.waves,
            required=C._required_scheme_columns(c.resources["Data Scheme"]["sample"]),
        )


def test_1999_typed_absence_before_and_after_pooling(synthetic_sample, monkeypatch):
    """Exercise Site B on a cold subset, the wider table and a cached subset."""
    c, source = synthetic_sample
    listing = source / "absent_columns.yml"
    (c.file_path / "_" / listing.name).write_bytes(listing.read_bytes())
    # Exercise the local YAML fallback without opening a DVC repository.
    repo = Mock(side_effect=FileNotFoundError("synthetic tree"))
    monkeypatch.setattr(C, "Repo", repo)
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    cache = data_root() / "Tajikistan/var/sample.parquet"
    assert not cache.exists()

    def read(waves):
        monkeypatch.setattr(N, "_NULL_READ_LEDGER", {})
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter("always")
            frame = c.sample(waves=waves)
        assert not any(issubclass(w.category, A.AbsentColumnArrivedWarning) for w in seen)
        assert sum(issubclass(w.category, N.NullReadWarning) for w in seen) == 2
        reports = N.null_read_reports("Tajikistan", "sample")
        assert {r["column"] for r in reports} == {"weight", "strata"}
        scope = ("whole", None) if waves else ("waves", ["1999"])
        assert all((r["scope"], r["waves"]) == scope for r in reports)
        assert list(zip(frame.columns, frame.dtypes.astype(str))) == [
            ("v", "string"), ("Rural", "string"), ("weight", "Float64"), ("strata", "string")
        ]
        early = frame.xs("1999", level="t")
        assert len(early) == 2
        assert early[["weight", "strata"]].isna().all().all()
        return frame

    cold = read(["1999"])
    assert read_parquet_cache_waves(cache) == ["1999"]
    pooled = read(None)
    assert read_parquet_cache_waves(cache) == ["1999", "2007"]
    later = pooled.xs("2007", level="t")
    assert sorted(later["weight"].tolist()) == [0.5, 1.5]
    assert later["strata"].notna().all()
    repo.reset_mock()
    warm = read(["1999"])
    repo.assert_not_called()
    assert cold.equals(warm)
    monkeypatch.setenv("LSMS_READ_STRICT", "1")
    with pytest.raises(N.NullReadError, match="Tajikistan/sample"):
        c.sample(waves=["1999"])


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
# Each read returns only public metadata or aggregate checks. Keep survey
# frames out of pytest arguments, rewritten assertions and captured streams.
# ---------------------------------------------------------------------------


def _ghana_checks():
    df = ll.Country("GhanaSPS").sample()
    w09, w13, w17 = (df.xs(t, level="t") for t in ("2009-10", "2013-14", "2017-18"))
    meta = df.attrs[S.ATTRS_KEY]["GhanaSPS"]
    return {
        "rows": (len(df), len(w09), len(w13), len(w17)),
        "clusters": tuple(w["v"].nunique(dropna=True) for w in (w09, w13, w17)),
        "positive_baseline": int(w09["weight"].gt(0).sum()),
        "baseline_panel_copy": w09["panel_weight"].equals(w09["weight"]),
        "baseline_complete": w09[["strata", "Rural"]].notna().all(axis=None),
        "later_missing": all(
            w[["weight", "panel_weight", "Rural"]].isna().all(axis=None)
            for w in (w13, w17)
        ),
        "strata": (w13["strata"].isna().all(), w17["strata"].notna().all()),
        "exact": df.attrs[S.ATTRS_RESOLUTION_KEY] == {"GhanaSPS": "exact"},
        "waves": set(meta) == {"2009-10", "2013-14", "2017-18"},
        "notes": all("1.0" in meta[t].served_strata["note"] for t in ("2013-14", "2017-18")),
    }


@pytest.mark.requires_s3
@private_held_check
@names_no_household
def test_ghanasps_sample_weight_absence(capfd):
    try:
        checks = _ghana_checks()
    finally:
        capfd.readouterr()
    assert checks == {
        "rows": (5009 + 4774 + 5669, 5009, 4774, 5669),
        "clusters": (334, 334, 334),
        "positive_baseline": 5009,
        "baseline_panel_copy": True,
        "baseline_complete": True,
        "later_missing": True,
        "strata": (True, True),
        "exact": True,
        "waves": True,
        "notes": True,
    }


def _tajikistan_checks():
    with warnings.catch_warnings():
        warnings.simplefilter("error", A.AbsentColumnArrivedWarning)
        df = ll.Country("Tajikistan").sample()
    w99 = df.xs("1999", level="t")
    meta = df.attrs[S.ATTRS_KEY]["Tajikistan"]
    later = {}
    for wave in ("2003", "2007", "2009"):
        w = df.xs(wave, level="t")
        later[wave] = (
            len(w), w["v"].nunique(dropna=True), int(w["weight"].gt(0).sum()),
            int(w["strata"].notna().sum()),
        )
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        one = ll.Country("Tajikistan").sample(waves=["1999"])
    return {
        "rows": len(df),
        "baseline": (len(w99), w99["v"].nunique(dropna=True)),
        "missing": w99[["weight", "strata"]].isna().all(axis=None),
        "rural": w99["Rural"].notna().all(),
        "later": later,
        "exact": df.attrs[S.ATTRS_RESOLUTION_KEY] == {"Tajikistan": "exact"},
        "waves": set(meta) == {"1999", "2003", "2007", "2009"},
        "source": "SHLDDTA.DTA" in meta["1999"].served_strata["note"],
        "arrival": any(issubclass(w.category, A.AbsentColumnArrivedWarning) for w in seen),
        "null_read": any(issubclass(w.category, N.NullReadWarning) for w in seen),
        "single": (len(one), str(one["weight"].dtype), str(one["strata"].dtype)),
        "single_missing": one[["weight", "strata"]].isna().all(axis=None),
        "single_wave": set(one.attrs[S.ATTRS_KEY]["Tajikistan"]) == {"1999"},
    }


@pytest.mark.requires_s3
@private_held_check
@names_no_household
def test_tajikistan_sample_weight_absence(capfd):
    try:
        checks = _tajikistan_checks()
    finally:
        capfd.readouterr()
    assert checks == {
        "rows": 2000 + 4160 + 4860 + 1503,
        "baseline": (2000, 125),
        "missing": True,
        "rural": True,
        # Rows, clusters, strictly positive weights and nonmissing strata.
        "later": {
            "2003": (4160, 208, 4160, 0),
            "2007": (4860, 270, 4860, 4860),
            "2009": (1503, 167, 1503, 1503),
        },
        "exact": True,
        "waves": True,
        "source": True,
        "arrival": False,
        "null_read": True,
        "single": (2000, "Float64", "string"),
        "single_missing": True,
        "single_wave": True,
    }


def _feature_checks():
    df = ll.Feature("sample")(["GhanaSPS", "Tajikistan"])
    expected = {
        "GhanaSPS": {"2009-10", "2013-14", "2017-18"},
        "Tajikistan": {"1999", "2003", "2007", "2009"},
    }
    missing = {("GhanaSPS", "2013-14"), ("GhanaSPS", "2017-18"), ("Tajikistan", "1999")}
    checks = {}
    for country, waves in expected.items():
        for wave in sorted(waves):
            key = (country, wave)
            weights = df.xs(key, level=("country", "t"))["weight"]
            checks[key] = (weights.isna().all() if key in missing
                           else int(weights.gt(0).sum()) == len(weights))
    return (
        len(df), checks,
        df.attrs[S.ATTRS_RESOLUTION_KEY] == {"GhanaSPS": "exact", "Tajikistan": "exact"},
        all(set(df.attrs[S.ATTRS_KEY][c]) == waves for c, waves in expected.items()),
    )


@pytest.mark.requires_s3
@private_held_check
@names_no_household
def test_feature_sample_preserves_sampling_attrs_and_na_weights(capfd):
    try:
        rows, checks, exact, waves = _feature_checks()
    finally:
        capfd.readouterr()
    assert rows == (5009 + 4774 + 5669) + (2000 + 4160 + 4860 + 1503)
    assert len(checks) == 7 and all(checks.values())
    assert exact and waves
