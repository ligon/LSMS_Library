"""Tests for GH #2160: pre-push missing-value code scan (Ruling 5 of #1983).

Covers:
- [9]+[789] detection (97, 98, 99, 998, 999, 9999, -99, decimals, float32 aliases);
- per-field min, max, sum, storage_width, candidate_mass_share ranking,
  top_mass_points, neighbor_counts, has_value_label, and existing config coverage;
- Tier-A proposed YAML schema validation vs Tier-B/C suspect separation and
  zero raw microdata row / household ID / label-text leakage;
- format coverage (.dta, .csv, .tsv, .xlsx, .dat+.dct) and graceful handling of
  unsupported or corrupt files;
- end-to-end mocked populate_and_push and add_wave execution proving the scan
  runs BEFORE push, writes under LSMS_DATA_DIR/missing_code_review/{country}/{wave}/,
  prints a concise summary, and leaves countries/{C}/_/ untouched;
- scripts/generate_missing_codes.py --scan-wave and --suspects CLI;
- zero build-fingerprint / cache-hash reach (AST/closure isolation).
"""
from __future__ import annotations

import inspect
import io
import json
from pathlib import Path
import zipfile

import numpy as np
import pandas as pd
import pyreadstat
import pytest
import yaml

from lsms_library import _acquisition_missing_scan as ams
from lsms_library import _build_registry as R
from lsms_library import data_access as da
from lsms_library import missing_codes as mc
from lsms_library import paths as ll_paths
from lsms_library import provenance as pv


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _write_synthetic_dta(path: Path) -> None:
    """Create a realistic Stata .dta with Tier-A labels, Tier-B/C suspects,
    a non-Tier-A labelled code, negative/decimal/float32 aliases, and IDs."""
    n = 25
    # Unique string and integer household IDs (privacy canary)
    hhid = [f"HH_SECRET_{i:04d}" for i in range(n)]
    hh_num = [100001 + i for i in range(n - 1)] + [9999]
    # Tier-A decode variable: all labels are nonresponse
    birth_yr = [1980 + (i % 10) for i in range(n - 3)] + [9999, 9999, 9998]
    # Tier-A keep variable: substantive + nonresponse labels
    yes_no = [1, 2] * 11 + [1, 98, 99]
    # Non-Tier-A labelled variable (substantive item 99 = "Gombo frais")
    item_code = [10] * 10 + [20] * 10 + [99] * 5
    # Unlabelled numeric with high-share isolated 9999 spike
    expend = [50.0] * 10 + [100.0] * 10 + [200.0] * 3 + [9999.0, 9999.0]
    # Unlabelled numeric with genuine round-number 10000 neighbors beside 9999
    income = [10000.0] * 10 + [9998.0] * 2 + [9999.0] + [10001.0] * 2 + [5000.0] * 10
    # Negative -99 + 97 + 98 + 998 + 999 in one column
    misc = [10.0] * 19 + [-99.0, 97.0, 98.0, 998.0, 999.0, 96.0]
    # Promoted float32 alias of 9999.9 in a double column (Mali #2020 pattern)
    promoted_f32 = [1.5] * 23 + [float(np.float32(9999.9)), 9999.9]

    df = pd.DataFrame({
        "hhid": hhid,
        "hh_num": pd.Series(hh_num, dtype="int64"),
        "birth_yr": pd.Series(birth_yr, dtype="int64"),
        "yes_no": pd.Series(yes_no, dtype="int64"),
        "item_code": pd.Series(item_code, dtype="int64"),
        "expend": pd.Series(expend, dtype="float64"),
        "income": pd.Series(income, dtype="float64"),
        "misc": pd.Series(misc, dtype="float64"),
        "promoted_f32": pd.Series(promoted_f32, dtype="float64"),
    })
    labels = {
        "birth_yr": {9999: "Ne sait pas"},
        "yes_no": {1: "Oui", 2: "Non", 98: "Refused", 99: "Missing"},
        "item_code": {10: "Riz", 20: "Mais", 99: "Gombo frais"},
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    pyreadstat.write_dta(df, str(path), variable_value_labels=labels)


def _write_float32_stata(path: Path) -> None:
    """Create a Stata file with a true single-precision float column holding
    99999999 (which rounds to 1e8 in float32)."""
    df = pd.DataFrame({
        "val_f32": pd.Series([10.0, 20.0, 30.0, np.float32(99999999.0)], dtype="float32"),
    })
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_stata(str(path), write_index=False, version=118)


def _write_synthetic_csv(path: Path) -> None:
    """Create a CSV with -99, 999, 9999 and negative cancellation in sum."""
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = [
        "hhid,qty,delta",
        "CSV_SECRET_1,10,100",
        "CSV_SECRET_2,10,-100",
        "CSV_SECRET_3,20,-99",
        "CSV_SECRET_4,999,50",
        "CSV_SECRET_5,9999,50",
    ]
    path.write_text("\n".join(rows) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# Unit tests: detection, field evidence, ranking, Tier-A separation, privacy
# ---------------------------------------------------------------------------

def test_dta_and_csv_detection_evidence_ranking_and_privacy(tmp_path, monkeypatch):
    countries_dir = tmp_path / "countries"
    data_dir = countries_dir / "Testland" / "2025-26" / "Data"
    dta_path = data_dir / "sect1.dta"
    f32_path = data_dir / "f32.dta"
    csv_path = data_dir / "prices.csv"
    pdf_path = data_dir / "questionnaire.pdf"
    bad_path = data_dir / "corrupt.dta"

    _write_synthetic_dta(dta_path)
    _write_float32_stata(f32_path)
    _write_synthetic_csv(csv_path)
    pdf_path.write_bytes(b"%PDF-1.4 fake")
    bad_path.write_bytes(b"not a valid stata file")

    # Pre-populate one curated Tier-B decision to verify already_covered
    cfg_dir = countries_dir / "Testland" / "_"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / mc.CURATED_FILE).write_text(
        yaml.safe_dump({
            "decisions": [{
                "file": "2025-26/Data/sect1.dta",
                "variable": "expend",
                "codes": [9999],
                "meaning": "missing",
                "tier": "B",
                "evidence": [{"kind": "field-maximum", "locator": "synthetic"}],
            }]
        }),
        encoding="utf-8",
    )

    out_dir = tmp_path / "review"
    res = ams.scan_and_write_review(
        "Testland",
        "2025-26",
        [dta_path, f32_path, csv_path, pdf_path, bad_path],
        countries_dir=countries_dir,
        out_dir=out_dir,
    )

    assert res.proposed_tier_a_path == out_dir / "proposed_tier_a.yml"
    assert res.suspect_candidates_path == out_dir / "suspect_candidates.yml"
    assert res.summary_path == out_dir / "summary.json"
    assert res.proposed_tier_a_path.is_file()
    assert res.suspect_candidates_path.is_file()
    assert res.summary_path.is_file()

    # 1. Tier-A proposed YAML conforms strictly to missing_codes.load_tier_a
    tier_a = mc.load_tier_a(res.proposed_tier_a_path)
    assert ("2025-26/Data/sect1.dta", "birth_yr") in tier_a
    assert tier_a[("2025-26/Data/sect1.dta", "birth_yr")].role == "decode"
    assert tier_a[("2025-26/Data/sect1.dta", "birth_yr")].codes == {9999: ("unknown",)}
    assert ("2025-26/Data/sect1.dta", "yes_no") in tier_a
    assert tier_a[("2025-26/Data/sect1.dta", "yes_no")].role == "keep"
    assert tier_a[("2025-26/Data/sect1.dta", "yes_no")].codes == {
        98: ("refusal",),
        99: ("missing",),
    }
    # Non-Tier-A labelled variable must NOT appear in Tier-A
    assert ("2025-26/Data/sect1.dta", "item_code") not in tier_a

    # 2. Suspect candidates: Tier-A codes excluded, unlabelled & non-Tier-A kept
    suspects_doc = yaml.safe_load(res.suspect_candidates_path.read_text(encoding="utf-8"))
    candidates = suspects_doc["candidates"]
    by_key = {(c["file"], c["variable"], c["token"]): c for c in candidates}

    # Tier-A codes are NOT duplicated in suspects
    assert ("2025-26/Data/sect1.dta", "birth_yr", "9999") not in by_key
    assert ("2025-26/Data/sect1.dta", "yes_no", "98") not in by_key
    assert ("2025-26/Data/sect1.dta", "yes_no", "99") not in by_key
    # Unlabelled 9998 on birth_yr IS caught as a suspect
    assert ("2025-26/Data/sect1.dta", "birth_yr", "9998") in by_key

    # [9]+[789] & negative detection in misc; non-matching 96 is NOT flagged
    for tok in ("-99", "97", "98", "998", "999"):
        assert ("2025-26/Data/sect1.dta", "misc", tok) in by_key
    assert not any(c["variable"] == "misc" and c["code"] == 96 for c in candidates)

    # Non-Tier-A labelled item_code=99 carries has_value_label=True
    ic = by_key[("2025-26/Data/sect1.dta", "item_code", "99")]
    assert ic["has_value_label"] is True
    assert ic["count"] == 5

    # Per-field stats & isolated spike vs round-number neighbors
    exp = by_key[("2025-26/Data/sect1.dta", "expend", "9999")]
    assert exp["count"] == 2
    assert exp["n_nonnull"] == 25
    assert exp["field_min"] == 50.0
    assert exp["field_max"] == 9999.0
    expected_sum = 10 * 50.0 + 10 * 100.0 + 3 * 200.0 + 2 * 9999.0
    assert exp["field_sum"] == pytest.approx(expected_sum)
    assert exp["candidate_mass_share"] == pytest.approx((2 * 9999.0) / expected_sum, rel=1e-5)
    assert exp["already_covered"] == "tier_b"
    assert exp["has_value_label"] is False
    assert exp["storage_width"].startswith("double")
    assert exp["neighbor_counts"][9998] == 0
    assert exp["neighbor_counts"][10000] == 0
    assert exp["top_mass_points"][0]["value"] == 50
    assert exp["top_mass_points"][0]["count"] == 10

    # Round-number neighborhood on income makes 10000 + 9998 visible beside 9999
    inc = by_key[("2025-26/Data/sect1.dta", "income", "9999")]
    assert inc["neighbor_counts"][10000] == 10
    assert inc["neighbor_counts"][9998] == 2
    assert inc["already_covered"] is None

    # Float32 precision aliases: promoted decimal in float64 AND native float32 1e8
    f32_prom = by_key[("2025-26/Data/sect1.dta", "promoted_f32", "float32:9999.9")]
    assert f32_prom["is_float32_alias"] is True
    assert f32_prom["count"] == 1
    assert ("2025-26/Data/sect1.dta", "promoted_f32", "9999.9") in by_key

    f32_hits = [c for c in candidates if c["file"] == "2025-26/Data/f32.dta"]
    assert len(f32_hits) == 1
    assert f32_hits[0]["is_float32_alias"] is True
    assert f32_hits[0]["round_number_alias"] == 100_000_000
    assert f32_hits[0]["storage_type"] == "float"

    # CSV detection & abs-mass share under sign cancellation (delta sums to 1, abs_sum = 399)
    delta_neg = by_key[("2025-26/Data/prices.csv", "delta", "-99")]
    assert delta_neg["field_sum"] == pytest.approx(1.0)
    assert delta_neg["field_abs_sum"] == pytest.approx(399.0)
    assert delta_neg["candidate_mass_share"] == pytest.approx(99.0 / 399.0, rel=1e-5)
    assert delta_neg["storage_width"] == "int64 (csv)"

    # Ranking is strictly non-increasing by candidate_mass_share
    shares = [c["candidate_mass_share"] for c in candidates]
    assert shares == sorted(shares, reverse=True)

    # 3. Summary counts skipped & unreadable cleanly
    summary = json.loads(res.summary_path.read_text(encoding="utf-8"))
    assert summary["files_total"] == 5
    assert summary["files_scanned"] == 3
    assert summary["files_skipped"] == 1
    assert summary["files_unreadable"] == 1
    assert summary["skipped_files"] == [
        {"file": "2025-26/Data/questionnaire.pdf", "reason": "unsupported_format"}
    ]
    assert summary["unreadable_files"][0]["file"] == "2025-26/Data/corrupt.dta"
    assert summary["tier_a"]["variables"] == 2
    assert summary["tier_a"]["decode_variables"] == 1
    assert summary["tier_a"]["keep_variables"] == 1
    assert summary["tier_a"]["cells"] == 4  # birth_yr: 2x9999; yes_no: 1x98 + 1x99

    # 4. Privacy: zero household IDs, zero raw label text across all artifacts
    all_text = "\n".join(
        p.read_text(encoding="utf-8")
        for p in (res.proposed_tier_a_path, res.suspect_candidates_path, res.summary_path)
    )
    assert "HH_SECRET_" not in all_text
    assert "CSV_SECRET_" not in all_text
    assert "Gombo frais" not in all_text
    assert "Ne sait pas" not in all_text
    # Unique integer ID column (25 unique values, max_count=1) suppresses top_mass_points
    hh_cand = by_key[("2025-26/Data/sect1.dta", "hh_num", "9999")]
    assert hh_cand["top_mass_points"] == []
    assert "100001" not in all_text

    # 5. Determinism: second write is byte-for-byte identical
    before = {
        name: (out_dir / name).read_text(encoding="utf-8")
        for name in ("proposed_tier_a.yml", "suspect_candidates.yml", "summary.json")
    }
    ams.scan_and_write_review(
        "Testland",
        "2025-26",
        [bad_path, csv_path, f32_path, dta_path, pdf_path],  # reversed order
        countries_dir=countries_dir,
        out_dir=out_dir,
    )
    after = {
        name: (out_dir / name).read_text(encoding="utf-8")
        for name in ("proposed_tier_a.yml", "suspect_candidates.yml", "summary.json")
    }
    assert after == before


def test_excel_tsv_and_dat_dct_formats(tmp_path):
    countries_dir = tmp_path / "countries"
    data_dir = countries_dir / "Testland" / "2025-26" / "Data"
    data_dir.mkdir(parents=True)

    # TSV
    tsv = data_dir / "tabfile.tsv"
    tsv.write_text("x\ty\n1\t999\n2\t10\n", encoding="utf-8")

    # XLSX
    xlsx = data_dir / "book.xlsx"
    pd.DataFrame({"amount": [10, 20, 9999]}).to_excel(xlsx, index=False)

    # Fixed-width DAT + DCT (LSMS ASCII dictionary grammar)
    dct = data_dir / "fixed.dct"
    dct.write_text(
        "variables\n"
        "  1 3 r id\n"
        "  4 5 r val\n"
        "endvars\n",
        encoding="utf-8",
    )
    dat = data_dir / "fixed.dat"
    dat.write_text("  1   10\n  2 9999\n", encoding="utf-8")

    # Orphan DAT without DCT -> skipped cleanly
    orphan = data_dir / "orphan.dat"
    orphan.write_text("1 2 3\n", encoding="utf-8")

    # SPSS .sav with Tier-A label and unlabelled 999 suspect
    sav = data_dir / "survey.sav"
    pyreadstat.write_sav(
        pd.DataFrame({"resp": [10.0, 20.0, 99.0, 999.0]}),
        str(sav),
        variable_value_labels={"resp": {99: "Missing"}},
    )

    res = ams.scan_files(
        "Testland",
        "2025-26",
        [tsv, xlsx, dat, dct, orphan, sav],
        countries_dir=countries_dir,
    )
    found = {(c["file"], c["variable"], c["code"]) for c in res.suspects}
    assert ("2025-26/Data/tabfile.tsv", "y", 999) in found
    assert ("2025-26/Data/book.xlsx", "amount", 9999) in found
    assert ("2025-26/Data/fixed.dat", "val", 9999) in found
    assert ("2025-26/Data/survey.sav", "resp", 999) in found
    # Tier-A 99 in .sav goes to Tier-A entries, not suspects
    assert ("2025-26/Data/survey.sav", "resp", 99) not in found
    assert any(
        e.file == "2025-26/Data/survey.sav" and e.variable == "resp" and e.role == "decode"
        for e in res.tier_a_entries
    )

    skipped = {s["file"]: s["reason"] for s in res.summary["skipped_files"]}
    assert skipped["2025-26/Data/fixed.dct"] == "dictionary"
    assert skipped["2025-26/Data/orphan.dat"] == "no_dictionary"


def test_refuses_writing_review_inside_countries_root(tmp_path):
    countries_dir = tmp_path / "countries"
    data_dir = countries_dir / "Testland" / "2025-26" / "Data"
    csv_path = data_dir / "a.csv"
    _write_synthetic_csv(csv_path)
    res = ams.scan_files("Testland", "2025-26", [csv_path], countries_dir=countries_dir)
    with pytest.raises(ValueError, match="countries_root"):
        ams.write_review_artifacts(
            res,
            out_dir=countries_dir / "Testland" / "_",
            countries_dir=countries_dir,
        )


# ---------------------------------------------------------------------------
# End-to-end mocked populate_and_push and add_wave pre-push hook tests
# ---------------------------------------------------------------------------

def _make_mock_zip_bytes(tmp_path: Path, *, include_corrupt: bool = False) -> bytes:
    stage = tmp_path / "_zip_stage"
    _write_synthetic_dta(stage / "sect1.dta")
    _write_synthetic_csv(stage / "prices.csv")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.write(stage / "sect1.dta", arcname="TST_2025_v01_M/sect1.dta")
        zf.write(stage / "prices.csv", arcname="TST_2025_v01_M/prices.csv")
        if include_corrupt:
            zf.writestr("TST_2025_v01_M/broken.dta", b"not-a-stata-file")
    return buf.getvalue()


@pytest.fixture()
def mocked_acquisition(tmp_path, monkeypatch):
    import urllib.request

    countries = tmp_path / "countries"
    (countries / "Testland" / "_").mkdir(parents=True)
    data_dir = tmp_path / "data_root"
    data_dir.mkdir()

    monkeypatch.setenv("LSMS_DATA_DIR", str(data_dir))
    ll_paths.data_root.cache_clear()
    monkeypatch.setattr(da, "_COUNTRIES_DIR", countries)
    monkeypatch.setattr(da, "fetch_documentation", lambda *a, **k: None)
    monkeypatch.setattr(da, "permissions", lambda path=None: {"wb_api": "read"})
    monkeypatch.setattr(da.config, "microdata_api_key", lambda: "test-key")
    monkeypatch.setattr(da, "_get_catalog_idno", lambda url: "TST_2025_LSMS_v01_M")
    monkeypatch.setattr(
        da, "_find_stata_zip_url", lambda base, idno, key: ("https://x/z.zip", "z.zip")
    )
    monkeypatch.setattr(
        da,
        "_wb_catalog_search",
        lambda code, collection=None: [{
            "id": "99999",
            "idno": "TST_2025_LSMS_v01_M",
            "doi": "https://doi.org/10.48529/test-2160",
            "title": "Testland Survey 2025",
            "year_start": 2025,
            "year_end": 2026,
            "repository": "lsms",
            "url": "https://microdata.worldbank.org/index.php/catalog/99999",
        }],
    )
    monkeypatch.setitem(
        da._COUNTRY_CATALOG,
        "Testland",
        da.CountryCatalog("TST"),
    )

    state: dict = {
        "zip_bytes": _make_mock_zip_bytes(tmp_path, include_corrupt=True),
        "events": [],
        "artifacts_present_at_push": False,
        "last_review_dir_at_push": None,
    }

    def fake_urlopen(req, timeout=None):
        return io.BytesIO(state["zip_bytes"])

    def fake_push(rel_paths, remote=None, dvc_add=True):
        # Derive country/wave(/subdir) from pushed paths and verify artifacts
        # ALREADY exist BEFORE push runs.
        first = Path(rel_paths[0]).parts
        country_name, wave_name = first[0], first[1]
        review_dir = data_dir / "missing_code_review" / country_name / wave_name
        if not review_dir.exists() or not (review_dir / "summary.json").is_file():
            # Check subdir review path (e.g. Data/Panel/...)
            if len(first) >= 4 and first[2] == "Data":
                sub_dir = review_dir / first[3]
                if sub_dir.exists():
                    review_dir = sub_dir
        state["last_review_dir_at_push"] = review_dir
        state["artifacts_present_at_push"] = all(
            (review_dir / name).is_file()
            for name in ("proposed_tier_a.yml", "suspect_candidates.yml", "summary.json")
        )
        state["events"].append(("push", [str(p) for p in rel_paths]))
        return [countries / Path(p) for p in rel_paths]

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(da, "push_to_cache_batch", fake_push)

    yield countries, data_dir, state
    ll_paths.data_root.cache_clear()


def test_populate_and_push_scans_before_push_and_leaves_config_untouched(
    mocked_acquisition, capsys
):
    countries, data_dir, state = mocked_acquisition
    # Write initial routing SOURCE.org so populate_and_push knows the catalog URL
    routing = pv.acquired_release(
        pv.read_provenance(countries, "Testland", "2025-26"),
        country="Testland",
        wave="2025-26",
        catalog_id="99999",
        idno=None,
        url="https://microdata.worldbank.org/index.php/catalog/99999",
        method="add-wave",
    )
    pv.write_provenance(countries, routing)

    pushed = da.populate_and_push("Testland", "2025-26")
    assert len(pushed) == 3
    # Pre-push ordering proof: review artifacts existed BEFORE push_to_cache_batch ran
    assert state["artifacts_present_at_push"] is True

    review_dir = data_dir / "missing_code_review" / "Testland" / "2025-26"
    assert (review_dir / "proposed_tier_a.yml").is_file()
    assert (review_dir / "suspect_candidates.yml").is_file()
    assert (review_dir / "summary.json").is_file()

    # Corrupt file recorded in summary.json without aborting push or provenance
    summary = json.loads((review_dir / "summary.json").read_text(encoding="utf-8"))
    assert summary["files_scanned"] == 2
    assert summary["files_unreadable"] == 1
    assert pv.read_provenance(countries, "Testland", "2025-26").idno == "TST_2025_LSMS_v01_M"

    # Printed human-readable summary names review_dir and counts
    out = capsys.readouterr().out
    assert "Missing-code pre-push scan" in out
    assert str(review_dir) in out
    assert "Tier-A:" in out
    assert "Tier-B/C suspects:" in out

    # Country config dir countries/Testland/_/ untouched (no auto-edited config)
    assert list((countries / "Testland" / "_").iterdir()) == []


def test_add_wave_scans_before_push_and_supports_push_false_and_subdir(
    mocked_acquisition, capsys
):
    countries, data_dir, state = mocked_acquisition

    # 1. add_wave with push=True
    result = da.add_wave(
        "Testland",
        "99999",
        wave="2025-26",
        confirm=False,
        push=True,
        verbose=False,
        documentation=False,
    )
    assert len(result) == 3
    assert state["artifacts_present_at_push"] is True

    review_dir = data_dir / "missing_code_review" / "Testland" / "2025-26"
    tier_a = mc.load_tier_a(review_dir / "proposed_tier_a.yml")
    assert any(var == "birth_yr" for _, var in tier_a)
    suspects = yaml.safe_load((review_dir / "suspect_candidates.yml").read_text(encoding="utf-8"))
    assert len(suspects["candidates"]) >= 1

    out = capsys.readouterr().out
    assert str(review_dir) in out
    assert list((countries / "Testland" / "_").iterdir()) == []

    # 2. add_wave with push=False on a new wave still scans and writes review
    res_nopush = da.add_wave(
        "Testland",
        "99999",
        wave="2026-27",
        confirm=False,
        push=False,
        verbose=False,
        documentation=False,
    )
    assert len(res_nopush) == 3
    review_nopush = data_dir / "missing_code_review" / "Testland" / "2026-27"
    assert (review_nopush / "summary.json").is_file()
    assert list((countries / "Testland" / "_").iterdir()) == []

    # 3. add_wave with subdir="Panel" confines review artifacts under .../Panel/
    state["artifacts_present_at_push"] = False
    res_sub = da.add_wave(
        "Testland",
        "99999",
        wave="2027-28",
        subdir="Panel",
        confirm=False,
        push=True,
        verbose=False,
        documentation=False,
    )
    assert len(res_sub) == 3
    assert state["artifacts_present_at_push"] is True
    review_sub = data_dir / "missing_code_review" / "Testland" / "2027-28" / "Panel"
    assert (review_sub / "proposed_tier_a.yml").is_file()
    assert (review_sub / "suspect_candidates.yml").is_file()
    assert (review_sub / "summary.json").is_file()
    sub_summary = json.loads((review_sub / "summary.json").read_text(encoding="utf-8"))
    assert sub_summary["subdir"] == "Panel"
    assert list((countries / "Testland" / "_").iterdir()) == []


def test_scan_hook_error_logs_warning_and_preserves_provenance(
    mocked_acquisition, monkeypatch, caplog
):
    """An unexpected scanner/write error must log a warning without aborting
    acquisition or corrupting SOURCE.org provenance."""
    countries, _data_dir, _state = mocked_acquisition
    monkeypatch.setattr(
        ams, "scan_and_write_review", lambda *a, **k: (_ for _ in ()).throw(OSError("disk full"))
    )
    with caplog.at_level("WARNING", logger="lsms_library.data_access"):
        res = da.add_wave(
            "Testland",
            "99999",
            wave="2025-26",
            confirm=False,
            push=True,
            verbose=False,
            documentation=False,
        )
    assert len(res) == 3
    assert "pre-push missing-code scan failed" in caplog.text
    assert pv.read_provenance(countries, "Testland", "2025-26").idno == "TST_2025_LSMS_v01_M"


# ---------------------------------------------------------------------------
# CLI test: scripts/generate_missing_codes.py --scan-wave & --suspects
# ---------------------------------------------------------------------------

def test_cli_scan_wave_and_suspects(tmp_path, monkeypatch, capsys):
    import importlib.util

    script_path = Path(__file__).resolve().parent.parent / "scripts" / "generate_missing_codes.py"
    spec = importlib.util.spec_from_file_location("generate_missing_codes_cli", script_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    countries = tmp_path / "countries"
    _write_synthetic_dta(countries / "Testland" / "2025-26" / "Data" / "sect1.dta")
    _write_synthetic_csv(countries / "Testland" / "2025-26" / "Data" / "prices.csv")

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(countries))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data_root"))
    ll_paths.countries_root.cache_clear()
    ll_paths.data_root.cache_clear()

    try:
        out_dir = tmp_path / "cli_out"
        mod.main(["--scan-wave", "Testland/2025-26", "--out-dir", str(out_dir), "--no-fetch"])
        captured = capsys.readouterr()
        payload = json.loads(captured.out)
        assert "Testland/2025-26" in payload
        assert payload["Testland/2025-26"]["files_scanned"] == 2
        assert (out_dir / "proposed_tier_a.yml").is_file()
        assert (out_dir / "suspect_candidates.yml").is_file()
        assert (out_dir / "summary.json").is_file()
        assert "Missing-code pre-push scan" in captured.err

        # --suspects mode targeting the country
        out_dir2 = tmp_path / "cli_out_suspects"
        mod.main(["--suspects", "--countries", "Testland", "--out-dir", str(out_dir2), "--no-fetch"])
        captured2 = capsys.readouterr()
        payload2 = json.loads(captured2.out)
        assert payload2["Testland/2025-26"]["suspects"]["candidates"] >= 1
    finally:
        ll_paths.countries_root.cache_clear()
        ll_paths.data_root.cache_clear()


# ---------------------------------------------------------------------------
# Build-fingerprint / cache-hash isolation (ZERO hash movement proof)
# ---------------------------------------------------------------------------

def test_acquisition_scanner_is_outside_every_build_fingerprint(monkeypatch):
    """Neither _acquisition_missing_scan nor data_access may enter any
    @build_transform closure; simulated edits move 0 build fingerprints."""
    seen: set[str] = set()
    parts: list[str] = []
    for _qn, (fn, _tables) in sorted(R._BUILD_TRANSFORMS.items()):
        parts += R._closure_parts(fn, seen)
    leaked = sorted(
        q for q in seen
        if "_acquisition_missing_scan" in q or q.startswith("lsms_library.data_access.")
    )
    assert not leaked, f"acquisition scanner leaked into build closure: {leaked}"

    tables = sorted(
        {t for _q, (_f, ts) in R._BUILD_TRANSFORMS.items() for t in ts}
        | {"food_acquired", "household_roster", "shocks", "assets", "interview_date"}
    )
    before = {t: R.build_transforms_fingerprint(t) for t in [None] + tables}

    real_getsource = inspect.getsource
    targets = {
        inspect.unwrap(ams.scan_files),
        inspect.unwrap(da._run_acquisition_missing_code_scan),
    }
    try:
        with monkeypatch.context() as patch:
            patch.setattr(
                inspect,
                "getsource",
                lambda obj: (
                    real_getsource(obj) + "\n_gh2160_probe = 1\n"
                    if inspect.unwrap(obj) in targets
                    else real_getsource(obj)
                ),
            )
            R.clear_caches()
            after = {t: R.build_transforms_fingerprint(t) for t in [None] + tables}
            assert after == before
    finally:
        R.clear_caches()
