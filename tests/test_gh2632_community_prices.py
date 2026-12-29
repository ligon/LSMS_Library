"""Review raw quotes and linked food cells without changing the prices (#2632, #2652)."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.diagnostics import suspect_community_prices
from lsms_library.paths import countries_root


ETH = ["ea_id", "cs10bq00", "cs10bq02", "cs10bq03", "cs10bq04", "cs10bq05"]
CK = ["ea_id", "com_ck00a", "cka", "ckb", "ckc", "ckd"]
TZ = ["interview__key", "item_id", "cm_f061", "cm_f062", "cm_f063"]


def _sources(monkeypatch, country, wave, files):
    """Exercise the whole callable, including real local crosswalks, on invented rows."""
    def read(path, **kwargs):
        name = Path(path).relative_to(countries_root() / country / wave / "Data").as_posix()
        if kwargs.get("categories_only"):
            assert country == "Ethiopia" and name in files
            return {"cs10bq02": {7: "7. Chick pea", 8: "8. Chick Pea", 9: "9. Nonfood"}}
        assert kwargs["convert_categoricals"] is False and kwargs["missing_codes"] is False
        return files[name][kwargs["columns"]]

    monkeypatch.setattr("lsms_library._community_prices.get_dataframe", read)


def _geography(monkeypatch, country, wave, markets, walk=None):
    geo = pd.DataFrame({"t": wave, "v": markets, "Region": "West", "Rural": "Urban"})
    geo.loc[geo.v.eq("missing-rural"), "Rural"] = pd.NA
    geo.loc[geo.v.eq("missing-region"), "Region"] = pd.NA
    geo.loc[geo.v.eq("blank-region"), "Region"] = " "
    geo.loc[geo.v.eq("other-round"), "t"] = "other"

    class Survey:
        def __init__(self, name):
            assert name == country

        def cluster_features(self, *, waves):
            assert waves == [wave]
            return geo.set_index(["t", "v"])

        def community_cluster_xwalk(self, *, waves):
            assert country == "Tanzania" and waves == [wave]
            return walk.set_index(["t", "v"])

    monkeypatch.setattr(ll, "Country", Survey)


@pytest.mark.parametrize(("country", "wave", "screen"), [
    ("Ethiopia", "2018-19", "linked"), ("Ethiopia", "2015-16", "source"),
    ("Malawi", "2019-20", "source"), ("Tanzania", "2019-20", "linked"),
    ("Nigeria", "2023Q3", "linked"), ("Ethiopia", "2021-22", "other"),
])
def test_scope_checked_before_read(monkeypatch, country, wave, screen):
    monkeypatch.setattr("lsms_library._community_prices.get_dataframe",
                        lambda *a, **k: pytest.fail("unexpected read"))
    with pytest.raises(ValueError):
        suspect_community_prices(country, wave, screen=screen)


@pytest.mark.parametrize(("wave", "file"), [
    ("2018-19", "sect10b_com_w4.dta"), ("2021-22", "sect10b_com_w5.dta"),
])
def test_source_compares_raw_kg_readings_by_code(monkeypatch, wave, file):
    # A thousandfold discrepancy and a genuine large kg reading in the same EA.
    # Ten peers, half at 100 and half at 300. Repeating one market cannot
    # move the median. The second code has the same label but only nine peers.
    rows = [(f"peer{k}", 1, 7, 1, 1, 100 if k < 5 else 300) for k in range(10)]
    rows += [rows[0]] * 15 + [("peer0", 1, 7, 1, 1, 5000)]
    rows += [("test", 1, 7, 1, 1000, 200), ("test", 1, 7, 1, 100, 20000),
             ("test", 1, 7, 1, 100, 200), ("test", 1, 7, 1, 100, 201),
             ("test", 1, 7, 1, 99, 2), ("test", 1, 7, 1, 500, 1),
             ("blank", None, 7, 1, 1000, 200), ("no", 2, 7, 1, 1000, 200),
             ("gram", 1, 7, 2, 1000, 200), ("wrong-unit", 1, 7, 3, 1000, 200),
             (None, 1, 7, 1, 1000, 200), ("", 1, 7, 1, 1000, 200)]
    rows += [(f"peer{k}", 1, 8, 1, 1, 300) for k in range(9)] + [
        ("other", 1, 8, 1, 1000, 300), ("zero", 1, 8, 1, 0, 300),
        ("negative", 1, 8, 1, 1, -1), ("infinite", 1, 8, 1, np.inf, 300),
        ("bad", 1, 8, 1, 1, np.nan), ("no-item", 1, None, 1, 1, 1),
    ]
    rows += [(f"peer{k}", 1, 9, 1, 1, 20) for k in range(10)] + [("outside", 1, 9, 1, 1000, 20)]
    data = pd.DataFrame(rows, columns=ETH)
    before = data.copy(deep=True)
    _sources(monkeypatch, "Ethiopia", wave, {file: data})
    monkeypatch.setattr(ll, "Country", lambda *a: pytest.fail("no geography or food restriction"))
    out = suspect_community_prices("Ethiopia", wave, screen="source")
    assert out.item_code.tolist() == [7, 7, 9]
    assert out.j.tolist() == ["Chick Pea", "Chick Pea", "Nonfood"]
    assert out.peer_count.tolist() == [10, 10, 10]
    assert out.peer_median.tolist() == [200, 200, 20]
    assert out.ratio.tolist() == pytest.approx([.001, .01, .001])
    assert out.mass_kg.tolist() == out.reported_amount.tolist() == [1000, 100, 1000]
    assert out.payment.tolist() == [200, 200, 20]
    assert out.reason.eq("large_kg_low_rate").all()
    assert out.source_file.eq(file).all() and out.t.eq(wave).all()
    assert out.unit_code.eq(1).all() and out.u.eq("Kg").all()
    pd.testing.assert_frame_equal(data, before)


@pytest.mark.parametrize("peers", [9, 10])
def test_linked_requires_geography_and_ten_other_distinct_clusters(monkeypatch, peers):
    country, wave = "Ethiopia", "2021-22"
    markets = [f"peer{k}" for k in range(peers)]
    exclusions = ["missing-rural", "missing-region", "blank-region", "other-round", "absent"]
    rows = [(v, 1, 7, 1, .1, 10) for v in markets + exclusions]
    rows += [(markets[0], 1, 7, 2, 200, 20)] * 6
    rows += [("test", 1, 7, 2, 1, 10), ("ignored", 2, 7, 1, 1, 10)]
    rows += [(v, 1, 9, 1, 1, 10) for v in markets] + [("test", 1, 9, 2, 1, 20)]
    _sources(monkeypatch, country, wave, {"sect10b_com_w5.dta": pd.DataFrame(rows, columns=ETH)})
    _geography(monkeypatch, country, wave, markets + exclusions[:-1] + ["test", "ignored"])
    out = suspect_community_prices(country, wave, screen="linked")
    if peers == 9:
        assert out.empty and {"peer_count", "rate_per_kg", "reason"} <= set(out)
    else:
        assert out.cluster.tolist() == ["test"]
        assert out.mass_kg.item() == .001 and out.payment.item() == 10
        assert out.peer_count.item() == peers and out.peer_median.item() == 100
        assert out.rate_per_kg.item() == 10000 and out.ratio.item() == 100


def test_malawi_keeps_both_components_and_original_count_text(monkeypatch):
    country, wave = "Malawi", "2019-20"
    cross = [(n, 5, 1, 500, "5", 1) for n in range(5)]
    panel = [(n, 5, 1, 100, "1000", 18) for n in range(5)]
    cross += [(5, 5, 1, 100, " 001.00 ", 18), (6, 5, 2, 1, "1000", 1),
              (7, 5, 1, 100, "1 g", 18), (8, 5, 1, 100, None, 18),
              (9, 5, 1, 100, "1000", 2), (10, 5, None, 100, "1", 18)]
    panel += [(5, 5, 1, 100, "0100", 1)]
    files = {"Cross_Sectional/com_ck.dta": pd.DataFrame(cross, columns=CK),
             "Panel/com_ck_19.dta": pd.DataFrame(panel, columns=CK)}
    _sources(monkeypatch, country, wave, files)
    _geography(monkeypatch, country, wave, [prefix + str(n) for n in range(11)
                                          for prefix in ("cs-19-", "")])
    out = suspect_community_prices(country, wave, screen="linked")
    assert out.v.tolist() == out.cluster.tolist() == ["cs-19-5", "5"]
    assert out.source_file.tolist() == list(files)
    assert out.reported_amount.tolist() == [" 001.00 ", "0100"]
    assert out.u.tolist() == ["Gram", "Kilogramme"] and out.unit_code.tolist() == [18, 1]
    assert out.amount.tolist() == [1, 100] and out.mass_kg.tolist() == [.001, 100]
    assert out.reason.tolist() == ["high_cell_rate", "low_cell_rate"]
    assert out.peer_count.tolist() == [11, 11] and out.ratio.tolist() == [1000, .01]


def test_tanzania_uses_village_bill_and_unique_cluster_votes(monkeypatch):
    country, wave = "Tanzania", "2020-21"
    markets = [f"c{k}" for k in range(10)]
    rows = [(v, 2, 1, 2, 200) for v in markets] + [
        ("also", 2, 2, 1000, 100), ("hit", 2, 2, 5, 100),
        ("regional", 2, 1, 100, 1), ("missing", 2, 1, 100, 1),
        ("litre", 2, 3, 1, 100000), ("zero", 2, 1, 0, 100), ("none", 2, 1, 1, 0),
    ]
    data = pd.DataFrame(rows, columns=TZ).assign(cm_f064=1, cm_f065=1, cm_f066=5000)
    walk = pd.DataFrame({"t": wave, "v": data.interview__key, "match": "cluster",
                         "cluster": markets + ["c0", "target", "other", None, "a", "b", "d"]})
    walk.loc[walk.v.eq("regional"), "match"] = "region"
    _sources(monkeypatch, country, wave, {"cm_sec_f_id.dta": data})
    _geography(monkeypatch, country, wave, markets + ["target", "other", "a", "b", "d"], walk)
    out = suspect_community_prices(country, wave, screen="linked")
    assert out.v.tolist() == ["hit"] and out.cluster.item() == "target"
    assert out.j.item() == "Rice (husked)" and out.variety.item() == "2"
    assert out.payment.item() == 100 and out.reported_amount.item() == 5
    assert out.rate_per_kg.item() == 20000 and out.peer_median.item() == 100
    assert out.ratio.item() == 200 and out.peer_count.item() == 10


def test_varieties_vote_before_clusters_and_keep_every_contributor():
    from lsms_library._community_prices import _compare

    # Two readings of the first variety, one of the second. The cell's
    # rate is median(1, 19) = 10. Pooling all three would give 1.
    data = pd.DataFrame([(f"peer{k}", "a", 1000) for k in range(10)] +
                        [("test", "a", 1), ("test", "a", 1), ("test", "b", 19)],
                        columns=["cluster", "variety", "rate_per_kg"])
    frame = data.assign(t="current", country="Tanzania", j="Food")
    other = frame.assign(t="different", rate_per_kg=10)
    out = _compare(pd.concat([frame, other]), "linked")
    assert out.variety.tolist() == ["a", "a", "b"]
    assert out.comparison_rate.tolist() == [10, 10, 10]
    assert out.peer_count.eq(10).all() and out.ratio.eq(.01).all()


def test_source_failure_is_not_a_clean_screen(monkeypatch):
    def absent(*args, **kwargs):
        raise FileNotFoundError
    monkeypatch.setattr("lsms_library._community_prices.get_dataframe", absent)
    with pytest.raises(FileNotFoundError):
        suspect_community_prices("Ethiopia", "2018-19", screen="source")


# Check the published aggregate counts on an authorized installation. Compare
# keys and answers in memory. Only counts and booleans reach assertion output.
@pytest.mark.requires_s3
@pytest.mark.parametrize(("wave", "file", "n", "areas", "items", "in_band"), [
    ("2018-19", "sect10b_com_w4.dta", 438, 33, 36, 420),
    ("2021-22", "sect10b_com_w5.dta", 88, 16, 25, 79),
])
def test_section_10b_source_reconciliation(wave, file, n, areas, items, in_band):
    out = suspect_community_prices("Ethiopia", wave, screen="source")
    assert (len(out), out.v.nunique(), out.item_code.nunique()) == (n, areas, items)
    assert int((out.ratio * 1000).between(.5, 2).sum()) == in_band
    raw = local_tools.get_dataframe(countries_root() / "Ethiopia" / wave / "Data" / file,
                                     columns=ETH, convert_categoricals=False, missing_codes=False)
    source = raw.rename(columns={"ea_id": "v", "cs10bq02": "item_code", "cs10bq03": "unit_code"})
    key = ["v", "item_code", "unit_code"]
    source["v"] = source.v.astype("string").str.strip()
    matches = out.merge(source, on=key)
    counts = (int(out.duplicated(key).sum()), len(matches), int(matches.cs10bq00.eq(1).sum()),
              int(matches.amount.eq(matches.cs10bq04).sum()), int(matches.payment.eq(matches.cs10bq05).sum()))
    assert counts == (0, n, n, n, n)


@pytest.mark.requires_s3
@pytest.mark.parametrize(("country", "wave", "low", "high_grams", "in_band"), [
    ("Ethiopia", "2021-22", 65, 2, 1), ("Malawi", "2019-20", 9, 6, 5),
    ("Tanzania", "2020-21", 10, 8, 6),
])
def test_linked_cell_basis_agrees_with_served_prices(country, wave, low, high_grams, in_band):
    out = suspect_community_prices(country, wave, screen="linked")
    high = out.loc[out.ratio.ge(100) & out.u.eq("Gram")]
    assert int(out.ratio.le(.01).sum()) == low
    assert (len(high), int((high.ratio / 1000).between(.5, 2).sum())) == (high_grams, in_band)
    assert int(out.peer_count.lt(10).sum()) == 0
    assert int(out.duplicated(["t", "cluster", "j"]).sum()) == 0
    prices = ll.Country(country).community_prices(waves=[wave]).reset_index()
    # Check bills and amounts independently of the spelling or derivation
    # of served units. The source codes are the authority for this screen.
    prices = prices.loc[prices.u.isin(["Kg", "Kilogramme", "Gram"])]
    key = ["t", "v", "j"] + (["variety"] if country == "Tanzania" else [])
    merged = out.merge(prices, on=key)
    assert len(merged) == len(out)
    if country == "Tanzania":
        expected = merged.payment / merged.amount
    else:
        expected = merged.payment
        basis = merged.Quantity if country == "Ethiopia" else merged.NumberOfUnits
        assert int(merged.amount.ne(basis).sum()) == 0
    different = int((~np.isclose(merged.Price.astype(float), expected, rtol=1e-7, atol=1e-10)).sum())
    assert different == 0
