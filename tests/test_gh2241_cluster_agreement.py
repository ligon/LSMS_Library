"""GH #2241 (ruling 30, @ligon 2026-12-23): how far a cluster's households agree.

``cluster_features`` serves one household's coordinate pair per cluster, so the
served table cannot say whether the others agreed.  The helper counts them on
the household rows.  It is a separate function, not a column, it returns counts
and no coordinate, and nothing on the build path may reach it.
"""
from __future__ import annotations

import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as R
from lsms_library import cluster_agreement as CA
from lsms_library.cluster_agreement import cluster_coordinate_agreement, count_agreement
from lsms_library.paths import countries_root

# Invented positions, on no survey's map.
P, Q = (10.0, 20.0), (10.5, 20.0)
NONE = (np.nan, np.nan)


def _frame(rows, index=("t", "v", "i")):
    df = pd.DataFrame([(t, v, i, lat, lon, "North") for t, v, i, (lat, lon) in rows],
                      columns=["t", "v", "i", "Latitude", "Longitude", "Region"])
    return df.set_index(list(index)) if index else df


ROWS = [
    ("w", "agree", "a", P), ("w", "agree", "b", P),
    ("w", "disagree", "c", P), ("w", "disagree", "d", Q), ("w", "disagree", "e", P),
    ("w", "some", "f", P), ("w", "some", "g", NONE),
    ("w", "none", "h", NONE), ("w", "none", "j", NONE),
    # Half a pair is not a pair, and does not agree with the whole one.
    ("w", "half", "k", (10.0, np.nan)), ("w", "half", "l", P),
    # A pair differs if either number does.
    ("w", "longitude", "o", P), ("w", "longitude", "p", (10.0, 20.5)),
    # The same code in another round is another cluster-round.
    ("x", "agree", "a", Q),
    # Released numbers are compared as they are: this is a second pair.
    ("x", "near", "m", P), ("x", "near", "n", (10.0 + 1e-9, 20.0)),
]
EXPECTED = {
    ("w", "agree"): (2, 2, 1), ("w", "disagree"): (3, 3, 2), ("w", "some"): (2, 1, 1),
    ("w", "none"): (2, 0, 0), ("w", "half"): (2, 1, 1),
    ("w", "longitude"): (2, 2, 2),
    ("x", "agree"): (1, 1, 1), ("x", "near"): (2, 2, 2),
}


def _as_dict(out):
    return {k: tuple(int(x) for x in row) for k, row in zip(out.index, out.to_numpy())}


@pytest.mark.parametrize("index", [("t", "v", "i"), ("t", "i", "v"), ("t", "v"), None])
def test_the_counts(index):
    out = count_agreement(_frame(ROWS, index))
    assert _as_dict(out) == EXPECTED
    assert out.index.names == ["t", "v"] and out.index.is_unique


def test_only_counts_leave():
    out = count_agreement(_frame(ROWS))
    assert list(out.columns) == ["households", "households_with_pair", "distinct_pairs"]
    assert [d.kind for d in out.dtypes] == ["i", "i", "i"]
    assert set(out.attrs) == {"households_without_cluster"}


def test_the_input_is_not_changed_and_row_order_does_not_matter():
    df = _frame(ROWS)
    before = df.copy()
    out = count_agreement(df)
    pd.testing.assert_frame_equal(df, before)
    pd.testing.assert_frame_equal(count_agreement(df.iloc[::-1]), out)


def test_a_repeated_household_row_is_one_household():
    out = count_agreement(_frame([("w", "v", "a", P), ("w", "v", "a", P), ("w", "v", "b", P)]))
    assert _as_dict(out) == {("w", "v"): (2, 2, 1)}


def test_a_household_with_no_cluster_is_counted_aside():
    out = count_agreement(_frame([("w", "v", "a", P), ("w", pd.NA, "b", Q),
                                  ("w", None, "c", NONE)]))
    assert _as_dict(out) == {("w", "v"): (1, 1, 1)}
    assert out.attrs["households_without_cluster"] == {"w": 2}


@pytest.mark.parametrize("drop,index", [("i", ("t", "v")), ("Latitude", ("t", "v", "i")),
                                        ("Longitude", ("t", "v", "i"))])
def test_a_frame_without_households_or_coordinates_is_refused(drop, index):
    with pytest.raises(ValueError, match=drop):
        count_agreement(_frame(ROWS, index).drop(columns=drop))


class _Wave:
    def __init__(self, frame):
        self.frame = frame

    def grab_data(self, table):
        assert table == "cluster_features"
        assert self.frame is not REFUSED_FRAME, "a refused wave was read"
        return self.frame


class _Country:
    name = "Testland"

    def __init__(self, **frames):
        self.frames, self.waves = frames, list(frames)

    def __getitem__(self, w):
        return _Wave(self.frames[w])


REFUSED_FRAME = object()


@pytest.fixture
def declared(monkeypatch):
    monkeypatch.setitem(CA.COUNTABLE, "Testland", {"w": "checked", "x": "checked"})
    monkeypatch.setitem(CA.REFUSED, "Testland", {"y": "carried from w", "z": "carried from w"})


def test_waves_are_read_one_by_one_and_stacked(declared):
    parts = {t: _frame([r for r in ROWS if r[0] == t]) for t in ("w", "x")}
    assert _as_dict(cluster_coordinate_agreement(_Country(**parts))) == EXPECTED
    one = cluster_coordinate_agreement(_Country(**parts), waves=["x"])
    assert set(one.index.get_level_values("t")) == {"x"}
    pd.testing.assert_frame_equal(cluster_coordinate_agreement(_Country(**parts), "x"), one)
    pd.testing.assert_frame_equal(
        cluster_coordinate_agreement(_Country(**parts), ["x", "x"]), one)
    # A wave frame that names no round belongs to the wave asked for.
    bare = parts["w"].reset_index("t", drop=True)
    out = cluster_coordinate_agreement(_Country(w=bare))
    assert _as_dict(out) == {k: v for k, v in EXPECTED.items() if k[0] == "w"}


def test_the_public_result_reports_households_with_no_cluster(declared):
    out = cluster_coordinate_agreement(_Country(
        w=_frame([("w", "v", "a", P), ("w", None, "b", P)]),
        x=_frame([("x", "v", "a", P), ("x", None, "b", P), ("x", None, "c", P)])))
    assert out.attrs == {"households_without_cluster": {"w": 1, "x": 2}}


@pytest.mark.parametrize("asked", [None, ["y"], ["y", "w"]])
def test_a_refused_wave_is_named_with_its_reason_and_never_read(declared, asked):
    """The list is the country's, whichever waves were asked for."""
    c = _Country(w=_frame([r for r in ROWS if r[0] == "w"]),
                 x=_frame([r for r in ROWS if r[0] == "x"]),
                 y=REFUSED_FRAME, z=REFUSED_FRAME, new=REFUSED_FRAME)
    with pytest.raises(ValueError) as err:
        cluster_coordinate_agreement(c, asked)
    text = str(err.value)
    assert text.endswith("Waves of Testland that can be counted: w, x")
    if asked is None:
        assert "y, z: carried from w; new: its pairs have not been checked" in text
    else:
        assert "counted: y: carried from w. Waves" in text
    assert len(cluster_coordinate_agreement(c, waves=["w"])) == 6


def test_other_calls_that_cannot_be_answered(declared):
    c = _Country(w=_frame(ROWS, ("t", "v")).drop(columns="i"), x=pd.DataFrame())
    with pytest.raises(ValueError, match="no wave was asked for"):
        cluster_coordinate_agreement(c, waves=[])
    with pytest.raises(ValueError, match="has no wave"):
        cluster_coordinate_agreement(c, waves=["q"])
    # A declared wave whose rows have since lost what the count needs.
    with pytest.raises(ValueError, match="Testland w: .* have no i"):
        cluster_coordinate_agreement(c, waves=["w"])
    with pytest.raises(ValueError, match="Testland x: there are no cluster_features rows"):
        cluster_coordinate_agreement(c, waves=["x"])


def test_a_row_naming_no_household_is_refused():
    with pytest.raises(ValueError, match="1 of the cluster_features rows name no household"):
        count_agreement(_frame([("w", "v", "a", P), ("w", "v", None, Q)]))


def test_the_declared_waves():
    """A wave is added here only after its rows are checked against the raw files."""
    import lsms_library as ll
    waves = {c: list(ll.Country(c).waves) for c in {*CA.COUNTABLE, *CA.REFUSED}}
    assert {c: list(w) for c, w in CA.COUNTABLE.items()} == {
        "Ethiopia": waves["Ethiopia"], "Nigeria": waves["Nigeria"],
        "Malawi": ["2010-11"], "Niger": ["2021-22"]}
    for c, reasons in CA.REFUSED.items():
        named = set(reasons) - {CA._ALL}
        assert named <= set(waves[c]) and not named & set(CA.COUNTABLE.get(c, {})), c
        if CA._ALL not in reasons:
            assert named | set(CA.COUNTABLE.get(c, {})) == set(waves[c]), c


@pytest.mark.parametrize("country,wave,why,can", [
    ("Malawi", "2013-14", "blanked", "2010-11"),
    ("Malawi", "2016-17", "blanked", "2010-11"),
    ("Malawi", "2019-20", "blanked", "2010-11"),
    ("Burkina_Faso", "2018-19", "one point per cluster", "none"),
    ("Burkina_Faso", "2021-22", "carried from the 2018-19 wave", "none"),
    ("Niger", "2014-15", "no coordinates", "2021-22"),
    ("Uganda", "2013-14", "do not name the household", "none"),
])
def test_the_shipped_refusals(country, wave, why, can):
    with pytest.raises(ValueError) as err:
        cluster_coordinate_agreement(country, [wave])
    assert why in str(err.value)
    assert str(err.value).endswith(f"Waves of {country} that can be counted: {can}")


# ---------------------------------------------------------------------------
# No cache hash can move while nothing on the build path reaches the module
# ---------------------------------------------------------------------------

def test_no_build_path_reaches_the_module():
    seen, parts = set(), []
    for fn, _tables in R._BUILD_TRANSFORMS.values():
        parts += R._closure_parts(fn, seen)
    assert parts and not [p for p in parts if "cluster_agreement" in p]
    package = countries_root().parent
    users = [str(p.relative_to(package)) for p in package.rglob("*.py")
             if p != package / "cluster_agreement.py"
             and re.search(r"cluster_agreement|cluster_coordinate_agreement|count_agreement",
                           p.read_text(encoding="utf-8", errors="replace"))]
    assert users == []


# ---------------------------------------------------------------------------
# The real data, cache-gated
# ---------------------------------------------------------------------------

#: Per round: (clusters, clusters with >= 2 distinct pairs, clusters mixing a pair
#: with none, clusters with no pair).  A movement is a data change to explain.
#: Ethiopia: the served-path counts of CONTENTS.org (GH #837 recount).  Nigeria: the
#: W2-W5 counts of its CONTENTS.org; W4 planting is 50 with exact equality and 49
#: beyond a metre.
PINNED = {
    "Ethiopia": {
        "2011-12": (333, 0, 34, 0), "2013-14": (434, 38, 5, 0), "2015-16": (433, 72, 0, 1),
        "2018-19": (541, 0, 0, 19), "2021-22": (438, 73, 50, 3)},
    "Nigeria": {
        "2010Q3": (500, 0, 0, 0), "2011Q1": (500, 0, 0, 0),
        "2012Q3": (649, 5, 65, 2), "2013Q1": (662, 6, 39, 2),
        "2015Q3": (792, 24, 57, 8), "2016Q1": (823, 4, 0, 0),
        "2018Q3": (685, 50, 92, 14), "2019Q1": (706, 27, 0, 0),
        "2023Q3": (911, 34, 70, 25), "2024Q1": (900, 31, 0, 0)},
    "Malawi": {"2010-11": (768, 0, 0, 0)},
    "Niger": {"2021-22": (555, 0, 0, 0)},
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("country", sorted(PINNED))
def test_the_documented_counts(country):
    import lsms_library as ll
    c = ll.Country(country)
    out = cluster_coordinate_agreement(c, CA.COUNTABLE[country])
    got = {str(t): (len(g), int((g.distinct_pairs > 1).sum()),
                    int(((g.households_with_pair > 0)
                         & (g.households_with_pair < g.households)).sum()),
                    int((g.households_with_pair == 0).sum()))
           for t, g in out.groupby("t")}
    assert got == PINNED[country]
    # One row per served cluster, and a served pair exactly where a household has one.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served = c.cluster_features(waves=list(CA.COUNTABLE[country]))
    served = served.reset_index()
    key = pd.MultiIndex.from_arrays([served["t"].astype(str), served["v"].astype(str)])
    mine = out.copy()
    mine.index = pd.MultiIndex.from_arrays(
        [out.index.get_level_values(k).astype(str) for k in ("t", "v")])
    assert set(key) == set(mine.index) and key.is_unique
    has = served[["Latitude", "Longitude"]].notna().all(axis=1).to_numpy()
    assert (has == (mine["distinct_pairs"].reindex(key) > 0).to_numpy()).all()
