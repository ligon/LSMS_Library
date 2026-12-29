"""GH #1119. Only Section 9 Q43–44 has no crop. All of Part D has no plot."""

import importlib
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


@pytest.fixture(params=["1987-88", "1988-89"])
def inputs(request, monkeypatch):
    wave = request.param
    folder = countries_root() / "GhanaLSS" / wave / "_"
    mapping = importlib.import_module(f"lsms_library.countries.GhanaLSS.{wave}._.mapping")
    monkeypatch.chdir(folder)
    monkeypatch.setitem(sys.modules, "mapping", mapping)
    monkeypatch.setattr(sys, "path", sys.path.copy())  # scripts append to it

    # Even a reported token spelled like the old marker must survive.
    blocks = {
        "Y09D1A.DAT": dict(SEEDCR=[1, 1, None, 8123, "Farm-level"], SEEDAMT=[2, 3, 99, 0, 4]),
        "Y09D1B.DAT": dict(FERTCR=[1, 1], FERTQNT=[2, 0.5], FERTQNTU=[2, 2], FERTAMT=[7, 8]),
        "Y09D1C.DAT": dict(MANUCR=[2], MANUQNT=[3], MANUQNTU=[1], MANUAMT=[0]),
        "Y09D2A.DAT": dict(INSCCR=[3, 3], INSCQNT=[1, 2], INSCQNTU=[1, 2], INSCAMT=[6, 7]),
        "Y09D2B.DAT": dict(TRANCR=[1], TRANAMT=[8]),
        "Y09D2C.DAT": dict(CONTCR=[2], CONTAMT=[9]),
        "Y09D3A.DAT": dict(STORCR=[3], STORAMT=[10]),
        "Y09D3B.DAT": {f"CRLABOT{k}": [k + 0.25, 0, None, -1] for k in range(1, 7)},
    }

    def read(path):
        data = pd.DataFrame(blocks.pop(Path(path).name))
        data["HID"] = "synthetic"
        if Path(path).name == "Y09D3B.DAT":
            data.loc[1:, "HID"] = "excluded"
        return data

    written = {}
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, path: written.update({path: df}))
    runpy.run_path(str(folder / "plot_inputs.py"))
    assert not blocks
    assert list(written) == ["plot_inputs.parquet"]
    return wave, written["plot_inputs.parquet"]


def test_only_household_expenses_have_the_structural_crop_marker(inputs):
    wave, data = inputs
    assert data.index.names == ["t", "i", "plot_id", "input", "j"]
    assert data.index.is_unique and data.index.is_monotonic_increasing
    assert list(data.columns) == ["Quantity", "u", "Cost"]
    assert set(data.index.get_level_values("t")) == {wave}
    assert set(data.index.get_level_values("i")) == {"synthetic"}
    assert set(data.index.get_level_values("plot_id")) == {"Farm-level"}
    assert len(data) == 15
    expenses = data.xs("(not crop-specific)", level="j")
    assert expenses["Cost"].droplevel(["t", "i", "plot_id"]).to_dict() == {
        "Animal rental": 1.25,
        "Equipment rental": 2.25,
        "Maintenance and repair": 3.25,
        "Irrigation": 4.25,
        "Fuel and electricity": 5.25,
        "Other production expense": 6.25,
    }
    assert expenses[["Quantity", "u"]].isna().all(axis=None)


def test_crop_blocks_keep_labels_skips_zero_costs_and_duplicate_reduction(inputs):
    _, data = inputs
    crops = data.drop("(not crop-specific)", level="j").droplevel(["t", "i", "plot_id"])
    assert crops["Cost"].to_dict() == {
        ("Seed", "Cocoa"): 5,
        ("Seed", "8123"): 0,
        ("Seed", "Farm-level"): 4,
        ("Fertilizer", "Cocoa"): 15,
        ("Manure", "Coffee"): 0,
        ("Pesticide or Herbicide", "Rubber"): 13,
        ("Transport", "Cocoa"): 8,
        ("Containers", "Coffee"): 9,
        ("Storage", "Rubber"): 10,
    }
    # Same-unit quantities add. A mixed-unit duplicate keeps only its cost.
    assert crops["Quantity"].dropna().to_dict() == {
        ("Fertilizer", "Cocoa"): 2.5, ("Manure", "Coffee"): 3,
    }
    assert crops["u"].dropna().to_dict() == {
        ("Fertilizer", "Cocoa"): "Kilogram", ("Manure", "Coffee"): "Pounds",
    }
