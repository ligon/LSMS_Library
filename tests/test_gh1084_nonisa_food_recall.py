"""GH #1084: Non-ISA food recall questionnaire promotion (Cambodia & EthiopiaRHS)."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library.paths import countries_root
from lsms_library.recall import recall_records, unavailable_reason
from tests._held_checks import private_held_check
from tests.released_data import names_no_household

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
    assert "Only one village instrument (likely Debre Berhan)" in r89.evidence
    assert "1989 Survey Instruments by Village.pdf pp. 1–6" in r89.evidence
    assert "1989/Data/food89.dta" in r89.evidence

    r94b = recall_records("EthiopiaRHS")["1994b"]
    assert r94b.basis == "variable-label"
    assert "Overview and Acknowledgements and Data Description.pdf p. 17" in r94b.evidence
    assert "all food consumption in the last week" in r94b.evidence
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
    docs_text = " ".join(docs_path.read_text(encoding="utf-8").split())
    convertible = {
        (rec.country, rec.wave)
        for path in countries_root().glob("*/_/recall.yml")
        for rec in recall_records(path.parent.parent.name).values()
        if unavailable_reason(rec) is None
    }
    with_items = set(df.index[df["n_items_delivered"].notna()])
    assert f"**{len(convertible)} of {len(df)}** food records" in docs_text
    assert f"**{counts['questionnaire']} of {len(recorded)}** stated windows" in docs_text
    assert (
        f"Of the {len(with_items)} records with item counts, "
        f"{len(with_items & convertible)} also support conversion" in docs_text
    )


def test_recall_yml_excluded_from_country_and_wave_cache_hashes(tmp_path, monkeypatch):
    """Both keys ignore recall metadata and track the wave's data_info.yml."""
    root = tmp_path / "countries"
    country_dir = root / "Fakeland"
    wave_dir = country_dir / "first"
    (country_dir / "_").mkdir(parents=True)
    (wave_dir / "_").mkdir(parents=True)
    (country_dir / "_" / "data_scheme.yml").write_text(
        "Waves: [first]\nData Scheme:\n  food_acquired: {}\n", encoding="utf-8"
    )
    info = wave_dir / "_" / "data_info.yml"
    mapping = "food_acquired:\n  myvars: {Quantity: amount}\n"
    info.write_text(mapping, encoding="utf-8")
    recall = country_dir / "_" / "recall.yml"
    record = (
        "Recall:\n  first:\n    basis: config-comment\n    ask_count_basis: declared\n"
        "    recall_days: 7\n    n_asks: 1\n    evidence: {}\n"
    )
    recall.write_text(record.format("original"), encoding="utf-8")

    def build_keys():
        country = ll.Country("Fakeland", preload_panel_ids=False)
        wave = country["first"]
        assert country.file_path.resolve() == country_dir.resolve()
        assert wave.file_path.resolve() == wave_dir.resolve()
        country_key = country._table_cache_hash("food_acquired", country.waves)
        wave_key = wave._input_hash("food_acquired")
        assert country_key is not None and wave_key is not None
        return country_key, wave_key

    try:
        with monkeypatch.context() as patch:
            patch.setenv("LSMS_COUNTRIES_ROOT", str(root))
            countries_root.cache_clear()
            recall_records.cache_clear()
            assert recall_records("Fakeland")["first"].evidence == "original"
            country_key, wave_key = build_keys()

            recall.write_text(record.format("revised"), encoding="utf-8")
            recall_records.cache_clear()
            assert recall_records("Fakeland")["first"].evidence == "revised"
            assert build_keys() == (country_key, wave_key)

            # A comment changes the hashed bytes without changing the mapping.
            info.write_text(mapping + "# positive control\n", encoding="utf-8")
            new_country_key, new_wave_key = build_keys()
            assert new_country_key != country_key
            assert new_wave_key != wave_key
    finally:
        countries_root.cache_clear()
        recall_records.cache_clear()


def test_build_transforms_closures_nonempty():
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name


# ---------------------------------------------------------------------------
# Keep readers below the public test entry point. The released_data
# guard replaces unexpected errors from helpers with their type and line.
# ---------------------------------------------------------------------------


def _held_frames(country):
    c = ll.Country(country)
    frames = {
        "country": c,
        "acquired": c.food_acquired(),
        "exp": c.food_expenditures(),
        "exp_day": c.food_expenditures(period="day"),
        "qty": c.food_quantities(units="units"),
        "qty_day": c.food_quantities(units="units", period="day"),
    }
    expected = set(recall_records(country))
    for key in ("acquired", "exp", "qty"):
        # An attr can describe a wave that contributed no actual rows.
        assert set(frames[key].index.get_level_values("t")) == expected
    return frames


def _check_daily_conversion(daily, original, column):
    same_index = daily.index.equals(original.index)
    assert same_index
    actual = daily[column].to_numpy(dtype=float)
    expected = original[column].to_numpy(dtype=float) / 7.0
    match = actual.shape == expected.shape and np.allclose(
        actual, expected, rtol=1e-12, atol=0., equal_nan=True
    )
    assert match


@pytest.mark.requires_s3
@private_held_check
@names_no_household
def test_cambodia_delivered_recall_and_period_scaling(capfd):
    try:
        _check_cambodia()
    finally:
        capfd.readouterr()


def _check_cambodia():
    cambodia_frames = _held_frames("Cambodia")
    fa = cambodia_frames["acquired"]
    exp = cambodia_frames["exp"]
    exp_day = cambodia_frames["exp_day"]
    qty = cambodia_frames["qty"]
    qty_day = cambodia_frames["qty_day"]
    rec = recall_records("Cambodia")["2019-20"]

    assert fa.attrs["recall"]["Cambodia"]["2019-20"] == rec
    assert int(fa.index.get_level_values("j").nunique()) == rec.n_items_delivered == 64

    _check_daily_conversion(exp_day, exp, "Expenditure")
    meta_e = exp_day.attrs["period"]["Cambodia"]["waves"]["2019-20"]
    assert meta_e["exposure_days"] == 7.0
    assert meta_e["n_asks"] == 1
    assert meta_e["basis"] == "questionnaire"
    assert meta_e["factor"] == pytest.approx(1.0 / 7.0)
    assert exp_day.attrs["recall"]["Cambodia"]["2019-20"] == rec

    _check_daily_conversion(qty_day, qty, "Quantity")
    meta_q = qty_day.attrs["period"]["Cambodia"]["waves"]["2019-20"]
    assert meta_q["exposure_days"] == 7.0
    assert meta_q["basis"] == "questionnaire"

    with pytest.raises(TypeError, match="not a flow"):
        cambodia_frames["country"].food_prices(period="day")


@pytest.mark.requires_s3
@private_held_check
@names_no_household
def test_ethiopiarhs_delivered_recall_and_period_scaling(capfd):
    try:
        _check_erhs()
    finally:
        capfd.readouterr()


def _check_erhs():
    erhs_frames = _held_frames("EthiopiaRHS")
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

    _check_daily_conversion(exp_day, exp, "Expenditure")
    waves_meta = exp_day.attrs["period"]["EthiopiaRHS"]["waves"]
    assert set(waves_meta) == expected_waves
    for wave in expected_waves:
        assert waves_meta[wave]["exposure_days"] == 7.0
        assert waves_meta[wave]["n_asks"] == 1
        assert waves_meta[wave]["factor"] == pytest.approx(1.0 / 7.0)
        assert waves_meta[wave]["basis"] == (
            "variable-label" if wave == "1994b" else "questionnaire"
        )

    _check_daily_conversion(qty_day, qty, "Quantity")

    with pytest.raises(TypeError, match="not a flow"):
        erhs_frames["country"].food_prices(period="day")
