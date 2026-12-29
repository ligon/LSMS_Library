"""Verify retirement of Nigeria/_/aggregate_items.json in favor of
Nigeria/_/categorical_mapping.org (harmonize_food) (GH #787)."""
from __future__ import annotations

import runpy
from pathlib import Path

import pandas as pd

from lsms_library.paths import countries_root, data_root


def test_nigeria_aggregate_items_json_is_retired_and_unreferenced():
    ng_dir = countries_root() / "Nigeria" / "_"
    assert not (ng_dir / "aggregate_items.json").exists()

    for fn in ("food_quantities.py", "unitvalues.py", "demands.org"):
        text = (ng_dir / fn).read_text(encoding="utf-8")
        assert "aggregate_items.json" not in text
        assert "categorical_mapping.org" in text
        assert "harmonize_food" in text


def test_repointed_nigeria_legacy_scripts_use_harmonize_food_aggregate_labels(
    tmp_path, monkeypatch
):
    ng_dir = countries_root() / "Nigeria" / "_"

    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "data"))
    data_root.cache_clear()
    try:
        sample_wide = pd.DataFrame(
            {
                "Goat": [7.0],
                "Mutton": [8.0],
                "Bottled water": [1.0],
                "Sachet water": [2.0],
                "Rice--local": [2.0],
                "Rice--imported": [3.0],
                "Unground Ogbono": [1.5],
                "Ground Ogbono": [0.5],
                "Maize (shelled, on the cob)": [4.0],
                "Maize (unshelled, on the cob)": [6.0],
            },
            index=pd.Index(["hh1"], name="j"),
        )
        for w in ("2010-11", "2012-13", "2015-16", "2018-19"):
            wdir = tmp_path / "data" / "Nigeria" / w / "_"
            wdir.mkdir(parents=True, exist_ok=True)
            sample_wide.to_parquet(wdir / "food_quantities.parquet")
            if w != "2018-19":
                sample_wide.to_parquet(wdir / "unitvalues.parquet")

        monkeypatch.chdir(ng_dir)
        runpy.run_path(str(ng_dir / "food_quantities.py"), run_name="__main__")
        runpy.run_path(str(ng_dir / "unitvalues.py"), run_name="__main__")
    finally:
        data_root.cache_clear()

    fq = pd.read_parquet(tmp_path / "data" / "Nigeria" / "var" / "food_quantities.parquet")
    uv = pd.read_parquet(tmp_path / "data" / "Nigeria" / "var" / "unitvalues.parquet")

    for out in (fq, uv):
        assert "Ogbono" not in out.columns
        assert list(out["Unground Ogbono"]) == [1.5] * len(out)
        assert list(out["Ground Ogbono"]) == [0.5] * len(out)
        assert not {"Rice", "Maize", "Goat", "Mutton", "Bottled water", "Sachet water"} & set(out)
        assert list(out["Rice--local"]) == [2.0] * len(out)
        assert list(out["Rice--imported"]) == [3.0] * len(out)
        assert list(out["Maize (shelled, on the cob)"]) == [4.0] * len(out)
        assert list(out["Maize (unshelled, on the cob)"]) == [6.0] * len(out)
        assert list(out["Goat & mutton meat"]) == [15.0] * len(out)
        assert list(out["Water"]) == [3.0] * len(out)
