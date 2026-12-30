"""Village and district quotes are separate (#2633, #2649, #2657)."""

import runpy
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.countries.Tanzania._ import tanzania
from lsms_library.diagnostics import suspect_community_prices
from lsms_library.paths import countries_root


WAVE = "2020-21"
Y5 = countries_root() / "Tanzania" / WAVE
VILLAGE = ["interview__key", "item_id", "cm_f061", "cm_f062", "cm_f063"]
DISTRICT = ["cm_f064", "cm_f065", "cm_f066"]


def test_village_driver_divides_once_even_when_the_district_differs(monkeypatch):
    # Invented forms. The same bill can buy different amounts, or the
    # same amount can cost different sums. Each place has its own unit.
    raw = pd.DataFrame([
        ("rice", 2, 1, 2.5, 4200, 2, 500, 840),
        ("salt", 43, 2, 250, 3000, 2, 250, 300),
        ("tea", 44, 2, 400, 320, 2, 40, 320),
        ("beef", 35, 1, 1, 830, 1, 1, 8300),
        ("small", 20, 1, 1750, 1, 1, 1, 1750),
        ("bulk", 20, 1, 120, 210000, 1, 1, 1750),
        ("both", 21, 1, 2, 3600, 2, 200, 360),
        ("both", 22, 1, 3, 7200, 1, 3, 7200),
        ("oil", 42, 3, 2, 5400, 1, 1, 2700),
        ("milk", 40, 4, 500, 900, 3, 1, 1800),
        ("eggs", 37, 5, 6, 1500, 5, 12, 3000),
        ("no-basis", 2, 1, 0, 500, 1, 1, 500),
        ("no-bill", 2, 1, 2, 0, 1, 1, 500),
        ("no-unit", 2, None, 2, 500, 1, 1, 500),
    ], columns=VILLAGE + DISTRICT)
    before = raw.copy()
    writes = []

    def read(name, *, convert_categoricals):
        assert Path(name) == Path("../Data/cm_sec_f_id.dta")
        if convert_categoricals:
            return raw.assign(item_id="item " + raw.item_id.astype(str))
        return raw

    def capture(frame, name):
        assert name == "community_prices.parquet"
        writes.append(frame)

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", capture)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setitem(sys.modules, "tanzania", tanzania)
    monkeypatch.chdir(Y5 / "_")
    runpy.run_path("community_prices.py")
    pd.testing.assert_frame_equal(raw, before)
    (wave,) = writes
    assert list(wave) == ["Price", "Description"]
    quotes = wave.reset_index()
    assert quotes.t.eq(WAVE).all() and quotes.v.eq(quotes.i).all()
    assert quotes.Description.eq("item " + quotes.variety).all()
    assert quotes.loc[quotes.v.eq("both"), "j"].eq("Pulses").all()
    actual = quotes.set_index(["v", "variety", "u"]).Price
    assert actual.index.is_unique
    assert actual.to_dict() == pytest.approx({
        ("rice", "2", "Kg"): 1680, ("salt", "43", "Gram"): 12,
        ("tea", "44", "Gram"): .8, ("beef", "35", "Kg"): 830,
        ("small", "20", "Kg"): 1 / 1750, ("bulk", "20", "Kg"): 1750,
        ("both", "21", "Kg"): 1800, ("both", "22", "Kg"): 2400,
        ("oil", "42", "Litre"): 2700, ("milk", "40", "Millilitre"): 1.8,
        ("eggs", "37", "Piece"): 250,
    })


def test_linked_screen_is_neither_a_swap_test_nor_a_district_test(monkeypatch):
    # Ten distinct other clusters. Even a very low sorghum quote with
    # sufficient peers lies outside the reviewed list of foods.
    rows = [(f"peer{k}", code, 1, 2, 3400, 1, 1, 1)
            for code in (2, 7) for k in range(10)]
    rows += [
        ("low", 2, 1, 1700, 1, 1, 1, 1700),
        ("outside", 7, 1, 1700, 1, 1, 1700),
        ("ten-up", 2, 2, 200, 3400, 2, 200, 340),
        ("ten-down", 2, 2, 500, 85, 2, 50, 85),
        ("bulk", 2, 1, 150, 255000, 1, 1, 1700),
        ("ordinary", 2, 2, 100, 170, 1, 2, 3400),
        ("high", 2, 2, 1, 340, 1, 1, 1700),
    ]
    raw = pd.DataFrame(rows, columns=VILLAGE + DISTRICT)
    walk = pd.DataFrame({"v": raw.interview__key.unique()})
    walk["cluster"] = "site-" + walk.v.replace({"high": "ordinary"})
    geo = pd.DataFrame({"v": walk.cluster.unique(), "Region": "R", "Rural": "Urban"})

    def read(path, *, columns, **kwargs):
        assert path == Y5 / "Data" / "cm_sec_f_id.dta"
        assert set(columns) == set(VILLAGE)
        return raw[columns]

    class Survey:
        def community_cluster_xwalk(self, *, waves):
            assert waves == [WAVE]
            return walk.assign(t=WAVE, match="cluster").set_index(["t", "v"])

        def cluster_features(self, *, waves):
            assert waves == [WAVE]
            return geo.assign(t=WAVE).set_index(["t", "v"])

    monkeypatch.setattr("lsms_library._community_prices.get_dataframe", read)
    monkeypatch.setattr(ll, "Country", lambda name: Survey())
    hits = suspect_community_prices("Tanzania", WAVE, screen="linked").set_index("v")
    assert set(hits.index) == {"low", "high", "ordinary"}
    assert hits.peer_count.eq(14).all() and hits.peer_median.eq(1700).all()
    assert hits.loc["low", "payment"] == 1
    assert hits.loc["low", "reported_amount"] == 1700
    assert hits.loc["low", "rate_per_kg"] == pytest.approx(1 / 1700)
    # Both contributors return. Assigning the cell's flag to both
    # individual quotes would implicate an ordinary gram quotation.
    pair = hits.loc[["high", "ordinary"]]
    assert pair.rate_per_kg.tolist() == pytest.approx([340000, 1700])
    assert pair.comparison_rate.eq(170850).all()
    assert pair.reason.eq("high_cell_rate").all()


def test_no_tanzania_source_screen_or_source_read(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("unsupported request read a source")

    monkeypatch.setattr("lsms_library._community_prices.get_dataframe", unexpected)
    with pytest.raises(ValueError, match="source screen covers Ethiopia"):
        suspect_community_prices("Tanzania", WAVE, screen="source")


@pytest.mark.requires_s3
def test_every_y5_quote_keeps_its_native_basis_in_country_and_feature():
    """Include ordinary lots, unit payments and differing district bases."""
    survey = ll.Country("Tanzania")
    sources = survey[WAVE].sources
    path = "Data/cm_sec_f_id.dta"
    checksum = sources.files().set_index("file").at[path, "checksum"]
    raw = sources.read(path, columns=VILLAGE + DISTRICT, checksum=checksum)
    units = {1: "Kg", 2: "Gram", 3: "Litre", 4: "Millilitre", 5: "Piece"}
    positive = raw.cm_f062.gt(0) & raw.cm_f063.gt(0)
    d = raw.loc[positive & raw.cm_f061.isin(units)]
    controls = (
        (positive & ~raw.cm_f061.isin(units)).sum(),
        (d.cm_f061.eq(1) & d.cm_f062.gt(1) & d.cm_f063.gt(1)).sum(),
        (d.cm_f061.eq(1) & d.cm_f062.ge(100) & d.cm_f063.eq(1)).sum(),
        (d.cm_f061.eq(2) & d.cm_f062.gt(1) & d.cm_f063.gt(1)).sum(),
        (d.cm_f061.eq(2) & d.cm_f064.eq(2) & d.cm_f066.gt(0)
         & d.cm_f062.eq(d.cm_f065) & d.cm_f063.ne(d.cm_f066)).sum(),
        (d.cm_f061.eq(2) & d.cm_f064.eq(2) & d.cm_f065.gt(0)
         & d.cm_f062.ne(d.cm_f065) & d.cm_f063.eq(d.cm_f066)).sum(),
    )
    assert min(controls) > 0
    key = ["t", "v", "variety", "u"]
    source = d.assign(t=WAVE, v=d.interview__key.astype("string").str.strip(),
                      variety=d.item_id.astype("Int64").astype("string"),
                      u=d.cm_f061.map(units)).set_index(key)
    country = survey.community_prices(waves=[WAVE])
    pooled = ll.Feature("community_prices")(["Tanzania"], waves=[WAVE])
    sizes = len(pooled), len(country), len(source)
    assert len(set(sizes)) == 1
    for level, expected in (("country", "Tanzania"), ("currency", "TZS"),
                            ("visit", 1), ("obs", 1)):
        values = pd.Series(pooled.index.get_level_values(level))
        mismatches = int(values.ne(expected).fillna(True).sum())
        assert mismatches == 0
    for frame in (country, pooled):
        served = frame.reset_index().set_index(key)
        counts = (int(served.index.duplicated().sum()), int(source.index.duplicated().sum()),
                  int((~source.index.isin(served.index)).sum()))
        assert counts == (0, 0, 0)
        rate = served.Price.reindex(source.index).to_numpy(dtype=float)
        expected = source.cm_f063.astype(float) / source.cm_f062.astype(float)
        differences = int((~np.isclose(rate, expected, rtol=1e-12, atol=0)).sum())
        assert differences == 0
