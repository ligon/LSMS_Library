"""GH #2070. Follow synthetic GLSS7 farm sizes through the actual YAML and APIs."""
import warnings
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools, missing_codes, quantity_audit
from lsms_library.country import GrainCollapseWarning, SampleUnavailableWarning
from lsms_library.paths import data_root
from lsms_library.transformations import farm_size, nb_plots


COUNTRY = "GhanaLSS"
WAVE = "2016-17"
ACRE_HA = 0.404694


def test_the_earlier_area_decision_is_file_specific():
    sizes = pd.DataFrame({"s8bq4a": [99, 999, 9999, 10000]})
    old, _, _ = missing_codes.decode(sizes, COUNTRY, "1998-99/Data/SEC8B.DTA")
    assert old["s8bq4a"].isna().tolist() == [False, True, False, False]
    current, _, _ = missing_codes.decode(sizes, COUNTRY, f"{WAVE}/Data/g7sec8b.dta")
    pd.testing.assert_frame_equal(current, sizes)


@pytest.fixture
def farms(tmp_path, monkeypatch):
    """Supply Stata files at the transport boundary. Exercise the real cover join."""
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path / "cache"))
    assert data_root() == tmp_path / "cache"
    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    monkeypatch.setattr(quantity_audit, "_QUANTITY_LEDGER", {})
    # The cover join normally asks for all waves. Only GLSS7 is simulated.
    monkeypatch.setattr(ll.Country, "waves", property(lambda self: [WAVE]))

    def synthetic(path):
        name = Path(path).name
        assert name in ("g7sec0.dta", "g7sec8b.dta")
        return tmp_path / name

    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", synthetic)
    monkeypatch.setattr(local_tools, "_dvc_cache_path", synthetic)
    monkeypatch.setattr(
        local_tools, "_try_get_data_file", lambda path: pytest.fail("unexpected fallback")
    )

    # Artificial unit codes, resolved only through this fixture's Stata labels.
    # Reuse a farm number across households, mix units within one household,
    # and include repeated nines in a key and in a separate monetary field.
    a, b = "11/01", "22/01"
    plots = [
        (a, 1, 9999, 41, 0),
        (a, 2, 3, 42, 999999),
        (a, 9999, 99, 41, 0),
        (b, 1, 999, 41, 9999999),
        (b, 2, 1001, 41, 0),
        (b, 3, 9999, 43, 0),
        (b, 4, 0, 41, 0),
        ("23/01", 1, None, 41, 0),
    ]
    # Enough reference farms to put the positive 90th percentile at ten acres.
    plots += [(f"{k}/01", 1, 10, 41, 0) for k in range(30, 80)]
    raw = pd.DataFrame(plots, columns=["hid", "s8bq3", "s8bq4a", "s8bq4b", "s8bq7"])
    raw["s8bq8"] = 1
    raw.to_stata(tmp_path / "g7sec8b.dta", write_index=False, version=117,
                 value_labels={"s8bq4b": {41: "Acres", 42: "Hectare", 43: "Other"},
                               "s8bq8": {1: "Bought"}})
    cover = pd.DataFrame({"clust": [11, 22, 23, *range(30, 80)], "nh": 1, "WTA_S": 1.,
                          "region": "Test", "urbrur": "Rural"})
    cover.to_stata(tmp_path / "g7sec0.dta", write_index=False, version=117)
    return raw


def test_glss7_warns_without_changing_farm_sizes_or_keys(farms):
    c = ll.Country(COUNTRY)
    expected = farms.rename(columns={"hid": "i", "s8bq3": "plot_id"})
    expected["plot_id"] = expected["plot_id"].astype(str)
    expected["AreaUnit"] = expected["s8bq4b"].map({41: "Acres", 42: "Hectare", 43: "Other"})
    expected["Area"] = expected["s8bq4a"] * expected["s8bq4b"].map({41: ACRE_HA, 42: 1.})
    expected["Tenure"] = "owned"
    columns = ["Area", "AreaUnit", "Tenure"]
    expected = expected.set_index(["i", "plot_id"])[columns].sort_index()

    for path, read in (
        ("wave", c[WAVE].plot_features),
        ("country", lambda: c.plot_features(waves=[WAVE])),
        ("feature", lambda: ll.Feature("plot_features")([COUNTRY], waves=[WAVE])),
    ):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = read()
        area_warnings = [w for w in caught if w.category is quantity_audit.QuantityImplausibleWarning]
        assert len(area_warnings) == (0 if path == "wave" else 1)
        assert not any(w.category in (GrainCollapseWarning, SampleUnavailableWarning) for w in caught)
        assert result.index.is_unique and set(result.columns) == set(columns)
        flat = result.reset_index()
        assert flat["t"].eq(WAVE).all()
        if path != "wave":
            assert flat["v"].eq(flat["i"].str.split("/").str[0]).all()
        if path == "feature":
            assert flat["country"].eq(COUNTRY).all()
            assert flat["season"].eq("unknown_season").all()
            assert flat["currency"].eq("GHS").all()
        actual = flat.set_index(["i", "plot_id"])[columns].sort_index()
        assert actual.index.is_unique
        # Country uses nullable Float64, Wave uses float64.
        pd.testing.assert_frame_equal(actual.astype({"Area": float}), expected,
                                      check_dtype=False, check_index_type=False, check_exact=True)

        # The ratio screen leaves both the flagged and unflagged values in place.
        report, = quantity_audit.audit_quantities(
            result, "Area", country=COUNTRY, table="plot_features", tails=("high", "low")
        )
        assert report["direction"] == "high"
        assert report["n_implausible"] == 2
        assert [r["ratio"] for r in report["offenders"]] == pytest.approx([999.9, 100.1])
        flagged = [(r["i"], r["plot"]) for r in report["offenders"]]
        assert flagged == [("11/01", "1"), ("22/01", "2")]
        filed = quantity_audit.quantity_reports(COUNTRY, "plot_features")
        if path == "wave":
            assert not filed
        else:
            assert len(filed) == 1
            assert [(r["i"], r["plot"]) for r in filed[0]["offenders"]] == flagged

        # Hectares are already converted. A farm without a usable area
        # still counts, even if its household has no positive area at all.
        sizes = farm_size(result).reset_index().set_index("i")["Farm_size"]
        counts = nb_plots(result).reset_index().set_index("i")["Nb_plots"]
        assert sizes.to_dict() == pytest.approx(
            expected.loc[expected.Area > 0].groupby("i").Area.sum().to_dict()
        )
        assert counts.to_dict() == expected.groupby("i").size().to_dict()
