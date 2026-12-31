"""GH #1084: Non-ISA food recall questionnaire promotion (Cambodia & EthiopiaRHS)."""
from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library.paths import countries_root
from lsms_library.recall import recall_records, unavailable_reason

REPO = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# Source-free tests (packaged recall.yml, CSV promotion, guide counts, hashes)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("country,wave,basis,verbatim_needle,locator,n_items", [
    (
        "Cambodia",
        "2019-20",
        "questionnaire",
        "during the last 7days?",
        "cambodia_lsms_plus_questionnaire_english_public.pdf pp. 8–10, Section 05. B. Q1",
        64,
    ),
    (
        "EthiopiaRHS",
        "1989",
        "questionnaire",
        "during the last seven days :",
        "ERHS_hhquestionnaire_1989.pdf pp. 38–40",
        46,
    ),
    (
        "EthiopiaRHS",
        "1994a",
        "questionnaire",
        "IN THE LAST WEEK.",
        "ERHS_hhquestionnaire_1994a.pdf pp. 64, 66 (printed pp. 33, 35), Part III Section 6",
        65,
    ),
    (
        "EthiopiaRHS",
        "1994b",
        "variable-label",
        "Expenditure for food in the last week",
        "1994b/Data/food2.dta, variable label of q36_2c",
        81,
    ),
    (
        "EthiopiaRHS",
        "1995",
        "questionnaire",
        "We did like to ask you about all the food",
        "ERHS_hhquestionnaire_1995.pdf pp. 63, 65 (printed pp. 30, 31), Part III Section 6",
        77,
    ),
    (
        "EthiopiaRHS",
        "1997",
        "questionnaire",
        "IN THE LAST WEEK. In last week, did your household consume any of the following?",
        "ERHS_hhquestionnaire_1997.pdf pp. 81, 84 (printed pp. 32, 33), Part III Section 6",
        70,
    ),
])
def test_promoted_nonisa_recall_records(
    country, wave, basis, verbatim_needle, locator, n_items
):
    rec = recall_records(country)[wave]
    assert rec.basis == basis
    assert rec.ask_count_basis == "declared"
    assert rec.is_recorded and rec.is_strong
    assert rec.within_wave_variation is None
    assert (rec.recall_days, rec.n_asks, rec.total_exposure_days) == (7, 1, 7)
    assert (rec.exposure_days("Expenditure"), rec.exposure_days("Quantity")) == (7, 7)
    assert rec.n_items_delivered == n_items
    assert verbatim_needle in rec.recall_verbatim
    assert locator in rec.evidence
    assert unavailable_reason(rec) is None


def test_erhs_1989_and_1994b_limitations_are_explicit():
    r89 = recall_records("EthiopiaRHS")["1989"]
    assert "image-only scan, read visually" in r89.evidence
    assert "1989 Survey Instruments by Village.pdf pp. 1–6" in r89.evidence
    assert "1989/Data/food89.dta" in r89.evidence

    r94b = recall_records("EthiopiaRHS")["1994b"]
    assert r94b.basis == "variable-label"
    assert "Overview and Acknowledgements and Data Description.pdf p. 17" in r94b.evidence
    assert "not held locally" in r94b.evidence


@pytest.mark.parametrize("wave,n_items", [
    ("2009-10", 85),
    ("2013-14", 90),
    ("2017-18", 93),
])
def test_ghanasps_remains_not_recorded(wave, n_items):
    rec = recall_records("GhanaSPS")[wave]
    assert rec.basis == "not-recorded"
    assert rec.ask_count_basis == "unknown"
    assert not rec.is_recorded and not rec.is_strong
    assert (rec.recall_days, rec.n_asks, rec.total_exposure_days) == (None, None, None)
    assert rec.n_items_delivered == n_items
    assert unavailable_reason(rec) is not None


def test_promote_recall_records_check_exits_zero():
    script = REPO / "scripts" / "promote_recall_records.py"
    proc = subprocess.run(
        [sys.executable, str(script), "--check"],
        cwd=str(REPO),
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "no contradictions" in proc.stdout


def test_guide_and_docs_counts_match_live_inventory():
    org_path = REPO / ".coder" / "coverage" / "food_recall.org"
    org_text = " ".join(org_path.read_text(encoding="utf-8").split())
    df = ll.recall()
    counts = df["basis"].value_counts()
    recorded = ll.recall(recorded_only=True)
    assert f"*{counts['questionnaire']} of {len(recorded)}* stated windows" in org_text
    current = org_text.split("The current distribution is *", 1)[1].split("*", 1)[0]
    for basis, n in counts.items():
        assert f"{basis} {n}" in current

    docs_path = REPO / "docs" / "guide" / "recall.md"
    docs_text = docs_path.read_text(encoding="utf-8")
    convertible = sum(
        unavailable_reason(rec) is None
        for c in sorted(p.parent.parent.name for p in Path(countries_root()).glob("*/_/recall.yml"))
        for rec in recall_records(c).values()
    )
    assert f"**{convertible} of {len(df)}**" in docs_text


def test_recall_yml_excluded_from_country_and_wave_cache_hashes(tmp_path, monkeypatch):
    """Mutating _/recall.yml moves zero Country._table_cache_hash or Wave._input_hash values."""
    src_root = Path(countries_root())
    alt_root = tmp_path / "countries"
    for country in ("Cambodia", "EthiopiaRHS"):
        shutil.copytree(src_root / country, alt_root / country)

    before_country = {}
    before_wave = {}
    for country in ("Cambodia", "EthiopiaRHS"):
        c = ll.Country(country)
        for table in sorted(c.data_scheme):
            before_country[(country, table)] = c._table_cache_hash(table, c.waves)
            for wave in c.waves:
                before_wave[(country, wave, table)] = c[wave]._input_hash(table)

    # Rewrite recall.yml in the copied tree and re-hash under LSMS_COUNTRIES_ROOT.
    for country in ("Cambodia", "EthiopiaRHS"):
        yml = alt_root / country / "_" / "recall.yml"
        yml.write_text(
            yml.read_text(encoding="utf-8") + "\n# synthetic cache-hash invariance probe\n",
            encoding="utf-8",
        )

    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(alt_root))
    recall_records.cache_clear()
    try:
        for country in ("Cambodia", "EthiopiaRHS"):
            c = ll.Country(country)
            for table in sorted(c.data_scheme):
                assert c._table_cache_hash(table, c.waves) == before_country[(country, table)]
                for wave in c.waves:
                    assert c[wave]._input_hash(table) == before_wave[(country, wave, table)]
    finally:
        recall_records.cache_clear()


def test_build_transforms_closures_nonempty():
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name


# ---------------------------------------------------------------------------
# Held-data tests (module-scoped fixtures load each country ONCE)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def cambodia_frames():
    c = ll.Country("Cambodia")
    return {
        "country": c,
        "acquired": c.food_acquired(),
        "exp": c.food_expenditures(),
        "exp_day": c.food_expenditures(period="day"),
        "qty": c.food_quantities(units="units"),
        "qty_day": c.food_quantities(units="units", period="day"),
    }


@pytest.fixture(scope="module")
def erhs_frames():
    c = ll.Country("EthiopiaRHS")
    return {
        "country": c,
        "acquired": c.food_acquired(),
        "exp": c.food_expenditures(),
        "exp_day": c.food_expenditures(period="day"),
        "qty": c.food_quantities(units="units"),
        "qty_day": c.food_quantities(units="units", period="day"),
    }


@pytest.mark.requires_s3
def test_cambodia_delivered_recall_and_period_scaling(cambodia_frames):
    fa = cambodia_frames["acquired"]
    exp = cambodia_frames["exp"]
    exp_day = cambodia_frames["exp_day"]
    qty = cambodia_frames["qty"]
    qty_day = cambodia_frames["qty_day"]
    rec = recall_records("Cambodia")["2019-20"]

    assert fa.attrs["recall"]["Cambodia"]["2019-20"] == rec
    assert int(fa.index.get_level_values("j").nunique()) == rec.n_items_delivered == 64

    assert exp_day.index.equals(exp.index)
    np.testing.assert_allclose(
        exp_day["Expenditure"].to_numpy(dtype=float),
        exp["Expenditure"].to_numpy(dtype=float) / 7.0,
        rtol=1e-12,
        equal_nan=True,
    )
    meta_e = exp_day.attrs["period"]["Cambodia"]["waves"]["2019-20"]
    assert meta_e["exposure_days"] == 7.0
    assert meta_e["n_asks"] == 1
    assert meta_e["basis"] == "questionnaire"
    assert meta_e["factor"] == pytest.approx(1.0 / 7.0)
    assert exp_day.attrs["recall"]["Cambodia"]["2019-20"] == rec

    assert qty_day.index.equals(qty.index)
    np.testing.assert_allclose(
        qty_day["Quantity"].to_numpy(dtype=float),
        qty["Quantity"].to_numpy(dtype=float) / 7.0,
        rtol=1e-12,
        equal_nan=True,
    )
    meta_q = qty_day.attrs["period"]["Cambodia"]["waves"]["2019-20"]
    assert meta_q["exposure_days"] == 7.0
    assert meta_q["basis"] == "questionnaire"

    with pytest.raises(TypeError, match="not a flow"):
        cambodia_frames["country"].food_prices(period="day")


@pytest.mark.requires_s3
def test_ethiopiarhs_delivered_recall_and_period_scaling(erhs_frames):
    fa = erhs_frames["acquired"]
    exp = erhs_frames["exp"]
    exp_day = erhs_frames["exp_day"]
    qty = erhs_frames["qty"]
    qty_day = erhs_frames["qty_day"]
    recs = recall_records("EthiopiaRHS")
    expected_waves = {"1989", "1994a", "1994b", "1995", "1997"}

    assert set(fa.attrs["recall"]["EthiopiaRHS"]) == expected_waves
    assert fa.attrs["recall"]["EthiopiaRHS"] == recs

    by_wave = fa.reset_index().groupby("t")["j"].nunique().to_dict()
    for wave in expected_waves:
        assert int(by_wave[wave]) == recs[wave].n_items_delivered

    assert exp_day.index.equals(exp.index)
    np.testing.assert_allclose(
        exp_day["Expenditure"].to_numpy(dtype=float),
        exp["Expenditure"].to_numpy(dtype=float) / 7.0,
        rtol=1e-12,
        equal_nan=True,
    )
    waves_meta = exp_day.attrs["period"]["EthiopiaRHS"]["waves"]
    assert set(waves_meta) == expected_waves
    for wave in expected_waves:
        assert waves_meta[wave]["exposure_days"] == 7.0
        assert waves_meta[wave]["n_asks"] == 1
        assert waves_meta[wave]["factor"] == pytest.approx(1.0 / 7.0)
        assert waves_meta[wave]["basis"] == (
            "variable-label" if wave == "1994b" else "questionnaire"
        )

    assert qty_day.index.equals(qty.index)
    np.testing.assert_allclose(
        qty_day["Quantity"].to_numpy(dtype=float),
        qty["Quantity"].to_numpy(dtype=float) / 7.0,
        rtol=1e-12,
        equal_nan=True,
    )

    with pytest.raises(TypeError, match="not a flow"):
        erhs_frames["country"].food_prices(period="day")
