"""NHFS severe-impact reports and the two independent forest questions."""

from pathlib import Path

import pandas as pd

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.paths import countries_root

WAVE = "2018-19"
ACCESS = "ForestAccessHindered"
RECOVERY = "ForestProductsForRecovery"
PRODUCTS = [f"ForestProduct{k}" for k in range(3)]


def test_liberia_section_17_sources():
    country = ll.Country("Liberia")
    block = country[WAVE].resources["shocks"]
    assert block["idxvars"] == {"i": "hhid", "Shock": "shock_name"}
    scheme = country.resources["Data Scheme"]["shocks"]
    for name, question in [(ACCESS, "S17_3"), (RECOVERY, "S17_4")]:
        assert block["myvars"][name] == question
        assert scheme[name] == "str"


def test_liberia_reports_survive_without_products(monkeypatch, tmp_path):
    # Repeated households and events, distinct cross-sectional strings, an
    # unanswered screen, and a negative screen with contradictory follow-ups.
    filler = "no other product"
    raw = pd.DataFrame([
        ("01", "A", "yes", "no", None, None, None, None),
        ("01", "B", "yes", None, "no", None, None, None),
        ("1", "A", "yes", "no", "yes", None, None, None),
        ("1", "B", "yes", "yes", "no", "first", filler, "third"),
        ("2.0", "A", "yes", None, None, None, "second", None),
        ("2.0", "B", "yes", "no", "no", filler, None, None),
        ("3", "A", "no", "yes", "yes", "first", None, None),
        ("3", "B", None, None, "yes", None, "second", None),
        ("4", ".", None, None, None, None, None, None),
    ], columns=["hhid", "shock_name", "S17_1", "S17_3", "S17_4",
                "S17_5_A", "S17_5_B", "S17_5_C"])
    for column in raw.columns[2:]:
        raw[column] = pd.Categorical(raw[column])

    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.delenv("LSMS_BUILD_BACKEND", raising=False)
    source = countries_root() / "Liberia" / WAVE / "Data/Household/sect17_public.dta"
    reads = []

    def reader(path, **options):
        assert Path(path).resolve() == source.resolve()
        assert options.get("convert_categoricals", True)
        reads.append(path)
        return raw.copy()

    monkeypatch.setattr(local_tools, "get_dataframe", reader)
    country = ll.Country("Liberia")
    cold = country.shocks()
    warm = ll.Country("Liberia").shocks(waves=[WAVE])
    pd.testing.assert_frame_equal(cold, warm, check_exact=True)
    wave = country[WAVE].shocks()
    stacked = ll.Feature("shocks")(["Liberia"])
    assert stacked.index.names == ["country", "t", "i", "Shock"]
    assert len(stacked) == len(cold) == len(wave) == 6
    assert len(reads) == 1

    expected = pd.DataFrame([
        ("01", "A", "no", None, None, None, None),
        ("01", "B", None, "no", None, None, None),
        ("1", "A", "no", "yes", None, None, None),
        ("1", "B", "yes", "no", "first", None, "third"),
        ("2", "A", None, None, None, "second", None),
        ("2", "B", "no", "no", None, None, None),
    ], columns=["i", "Shock", ACCESS, RECOVERY, *PRODUCTS]).set_index(["i", "Shock"])
    expected = pd.concat({WAVE: expected}, names=["t"]).astype("string")
    for result in (wave, cold, stacked.xs("Liberia", level="country")):
        assert result.index.is_unique
        assert set(result.columns) == set(expected.columns)
        ordered = result.reorder_levels(expected.index.names).sort_index()
        pd.testing.assert_frame_equal(ordered[expected.columns].astype("string"), expected,
                                      check_index_type=False, check_exact=True)
