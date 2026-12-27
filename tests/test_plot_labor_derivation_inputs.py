"""``Country(C).derivation_inputs`` for the three ``::plot_labor::`` keys.

Review of PR 2200, F3 (2026-12-20): nothing called the entries' ``inputs``
through ``Country``, so four mutants survived -- Uganda's reader dropping the
2019-20 family rosters, ``Country.derivation_inputs`` no longer passing the
country (which breaks every call), and Tanzania's reader dropping the family
task gates or the 2020-21 wave.

Two tiers:

* data-free: ``Country(C).derivation_inputs(key)`` hands the country to the
  framework dispatcher, for every key and both countries;
* served (``requires_s3``): for every key and both countries, the inputs
  frame and the registered functions (``labor_days.gate_days``,
  ``member_day_sum``, ``derivation_keys``) reproduce the served
  ``PersonDays`` and ``Derivation`` of every keyed row, source by source.
  Tanzania's day cells are summed as ``<name>_clamped`` (blank below 0 or
  above 730), the columns its inputs add for that purpose (review F2); the
  as-read cells, under their own names, decide the gates.
"""
import re

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import labor_days as L
from lsms_library.derivations import union_keys

KEYS = (L.MEMBER_DAY_SUM, L.GATE_ZERO, L.GATE_OVERRULED)
requires_s3 = pytest.mark.requires_s3   # registered marker: -m "not requires_s3" deselects


# --- data-free --------------------------------------------------------------

@pytest.mark.parametrize("country", ["Tanzania", "Uganda"])
def test_country_derivation_inputs_hands_the_country_to_the_dispatcher(monkeypatch, country):
    seen = []
    frame = pd.DataFrame(
        {"x": [1.0]},
        index=pd.MultiIndex.from_tuples([("2020-21", "not-a-household", "1")],
                                        names=["t", "i", "plot_id"]))

    def reader(country, wave=None):
        seen.append((country, wave))
        return frame.copy()

    monkeypatch.setattr(L, "plot_labor_inputs", reader)
    model = ll.Country(country, preload_panel_ids=False)
    for key in KEYS:
        got = model.derivation_inputs(key)
        assert got["x"].tolist() == [1.0]
    assert seen == [(country, None)] * len(KEYS)


# --- served -----------------------------------------------------------------

def _served(country):
    df = ll.Country(country).plot_labor()
    if "v" in df.index.names:
        df = df.droplevel("v")
    # Served as (i, t, ...); the inputs are (t, i, ...).
    return df.reorder_levels(["t", "i"] + [n for n in df.index.names if n not in ("t", "i")])


def _inputs(country):
    """The inputs frame, called once per key: each call must work, and all
    three entries name the same reader, so the frames must be equal."""
    model = ll.Country(country)
    frames = [model.derivation_inputs(key) for key in KEYS]
    for other in frames[1:]:
        pd.testing.assert_frame_equal(other, frames[0])
    return frames[0]


def _keyed(served, key):
    d = served["Derivation"].astype("string")
    return served[d.str.split("+").apply(
        lambda ks: isinstance(ks, list) and key in ks).astype(bool)]


def _assert_reproduced(served, expected, key, levels, *, none_held=False):
    """Every served row carrying *key* has an expected row; values and keys
    equal.  With ``none_held`` the country holds no such row (Tanzania's
    ``gate-overruled``), and the inputs must not produce one either."""
    keyed = _keyed(served, key).reset_index().set_index(levels)
    if none_held:
        assert keyed.empty, f"{len(keyed)} served rows carry {key}; none is held"
        assert _keyed(expected, key).empty, f"the inputs produce a {key} row; none is held"
        return
    assert len(keyed), f"no served row carries {key}"
    missing = keyed.index.difference(expected.index)
    assert missing.empty, f"{len(missing)} {key} rows do not join the inputs, e.g. {list(missing[:3])}"
    exp = expected.loc[keyed.index]
    got_days = keyed["PersonDays"].astype(float).to_numpy()
    want_days = exp["PersonDays"].astype(float).to_numpy()
    bad = ~np.isclose(got_days, want_days, rtol=0, atol=1e-9, equal_nan=True)
    assert not bad.any(), (f"{int(bad.sum())} {key} rows differ, e.g. "
                           f"{list(zip(keyed.index[bad][:3], got_days[bad][:3], want_days[bad][:3]))}")
    got_keys = keyed["Derivation"].astype(object).to_numpy()
    want_keys = exp["Derivation"].astype(object).to_numpy()
    assert (got_keys == want_keys).all(), (
        f"{key}: keys differ on {int((got_keys != want_keys).sum())} rows")


# Tanzania ---------------------------------------------------------------------

TZ_HIRED = [f"ag3a_74_{task}{g}" for task in (1, 2, 3) for g in "abc"]
TZ_GATES = ["ag3a_72a", "ag3a_72e", "ag3a_72i"]
TZ_SLOT = re.compile(r"ag3a_72[cgk]_\d+")


@pytest.fixture(scope="module")
def tanzania():
    # Keep the exact PR 2200 checks on the original long-rains series.
    # test_tanzania_nps_labor checks every wave and both seasons.
    served, inputs = _served("Tanzania"), _inputs("Tanzania")
    frames = []
    for frame in (served, inputs):
        assert set(frame.index.get_level_values("t")) == {
            "2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"}
        assert set(frame.index.get_level_values("season")) == {"long rains", "short rains"}
        modern = frame.index.get_level_values("t").isin(["2019-20", "2020-21"])
        frames.append(frame[modern].xs("long rains", level="season"))
    return frames


def _tanzania_expected(inp):
    """Per (t, i, plot_id, source): the registered functions over the inputs,
    duplicate plot rows summed (``min_count=1``) with their keys' union, as
    the #905 reducer does."""
    slots = [c for c in inp.columns if TZ_SLOT.fullmatch(c)]
    flat = inp.reset_index()          # repeated plots: work on positions
    ids = flat[["t", "i", "plot_id"]]
    hire = pd.to_numeric(flat["ag3a_73"], errors="coerce")
    pieces = []
    hd, hgz, hov = L.gate_days(flat[[f"{c}_clamped" for c in TZ_HIRED]],
                               hire.eq(2).to_numpy(), raw=flat[TZ_HIRED])
    hired = ids.assign(source="hired", PersonDays=hd, Derivation=L.derivation_keys(
        hd.notna(), summed=True, gate_zero=hgz, overruled=hov))
    pieces.append(hired[hire.notna().to_numpy()])
    all_no = flat[TZ_GATES].apply(lambda s: pd.to_numeric(s, errors="coerce")).eq(2).all(axis=1)
    fd, fgz, fov = L.gate_days(flat[[f"{c}_clamped" for c in slots]], all_no.to_numpy(),
                               raw=flat[slots])
    family = ids.assign(source="family", PersonDays=fd, Derivation=L.derivation_keys(
        fd.notna(), summed=True, gate_zero=fgz, overruled=fov))
    pieces.append(family[fd.notna().to_numpy()])
    rows = pd.concat(pieces, ignore_index=True)
    grouped = rows.groupby(["t", "i", "plot_id", "source"])
    out = grouped["PersonDays"].sum(min_count=1).to_frame()
    out["Derivation"] = grouped["Derivation"].agg(
        lambda s: union_keys(list(s.dropna())) if s.notna().any() else pd.NA)
    return out


@requires_s3
def test_tanzania_inputs_carry_both_waves_the_gates_and_the_clamped_cells(tanzania):
    _, inp = tanzania
    assert sorted(inp.index.get_level_values("t").unique()) == ["2019-20", "2020-21"]
    slots = [c for c in inp.columns if TZ_SLOT.fullmatch(c)]
    assert len(slots) == 30
    for col in ["ag3a_73"] + TZ_GATES + TZ_HIRED + slots:
        assert col in inp.columns, col
    for col in TZ_HIRED + slots:
        assert f"{col}_clamped" in inp.columns, col


@requires_s3
@pytest.mark.parametrize("key", KEYS)
def test_tanzania_inputs_reproduce_every_keyed_row(tanzania, key):
    served, inp = tanzania
    expected = _tanzania_expected(inp)
    # These two long-rains series have no No beside a positive day count.
    _assert_reproduced(served, expected, key, ["t", "i", "plot_id", "source"],
                       none_held=key == "::plot_labor::gate-overruled")
    # And the other way: every row the inputs key is served with that key.
    want = _keyed(expected, key).index
    got = _keyed(served, key).reset_index().set_index(["t", "i", "plot_id", "source"]).index
    assert want.difference(got).empty, f"{len(want.difference(got))} {key} rows not served"


@requires_s3
def test_tanzania_clamp_is_what_separates_the_cells_from_the_sum(tanzania):
    """F2: the as-read cells over 730 (10 cells on 9 hired plots of 2020-21,
    every one after a Yes) are what the clamp blanks; summed as read, those
    rows would not reproduce, summed clamped they do (the test above)."""
    served, inp = tanzania
    cells = TZ_HIRED + [c for c in inp.columns if TZ_SLOT.fullmatch(c)]
    as_read = inp[cells].apply(lambda s: pd.to_numeric(s, errors="coerce"))
    clamped = inp[[f"{c}_clamped" for c in cells]].astype("Float64")
    clamped.columns = cells
    dropped = as_read.notna() & clamped.isna()
    assert int(dropped.to_numpy().sum()) == 10
    rows = dropped.any(axis=1).to_numpy()
    assert int(rows.sum()) == 9
    assert set(inp.index[rows].get_level_values("t")) == {"2020-21"}
    assert not dropped[[c for c in cells if c not in TZ_HIRED]].to_numpy().any()
    assert (as_read[dropped] > 730).sum().sum() == 10
    assert (pd.to_numeric(inp.loc[rows, "ag3a_73"]) == 1).all()
    hired = served.xs("hired", level="source")
    for idx in inp.index[rows]:
        got = hired.loc[idx, "PersonDays"]
        assert float(got) == float(L.member_day_sum(clamped.loc[[idx], TZ_HIRED]).iloc[0])
        assert float(got) != float(L.member_day_sum(as_read.loc[[idx], TZ_HIRED]).iloc[0])
        assert hired.loc[idx, "Derivation"] == L.MEMBER_DAY_SUM


# Uganda -----------------------------------------------------------------------

@pytest.fixture(scope="module")
def uganda():
    return _served("Uganda"), _inputs("Uganda")


def _uganda_expected(inp):
    """Per (t, i, plot_id, source, season) on known plots: the registered
    functions over each visit's plot rows (the colmaps' cells and gates), the
    builder's max reducer over repeated plots, and, for the 2019-20 family
    rosters, each plot's member rows summed (rulings Q2 / Q6 for the keys)."""
    from lsms_library.countries.Uganda._ import uganda as U
    pieces = []
    flat = inp.reset_index()          # repeated plots: work on positions
    plots = flat[flat["member"].isna()]
    members = flat[flat["member"].notna()]
    for (t, season), g in plots.groupby(["t", "season"], sort=True):
        g = g.reset_index(drop=True)
        cm = U.LABOR_COLMAPS[t][season]
        for source, flag, no_code in (("family", cm.get("family_flag"), 0),
                                      ("hired", cm.get("hired_flag"), 2),
                                      ("other", None, None)):
            cols = [c for c in (cm.get(source) or []) if c in g.columns]
            if not cols:
                continue
            block = g[cols].apply(lambda s: pd.to_numeric(s, errors="coerce"))
            said_no = (pd.to_numeric(g[flag], errors="coerce").eq(no_code).to_numpy()
                       if flag and flag in g.columns else np.zeros(len(g), dtype=bool))
            days, gz, ov = L.gate_days(block, said_no)
            keys = L.derivation_keys(days.notna(), summed=len(cm[source]) > 1,
                                     gate_zero=gz, overruled=ov)
            pieces.append(g[["t", "i", "plot_id", "season"]].assign(
                source=source, PersonDays=days, Derivation=keys))
    rows = pd.concat(pieces, ignore_index=True)
    rows = rows[rows["plot_id"] != "unknown_plot"]
    grouped = rows.groupby(["t", "i", "plot_id", "source", "season"], sort=True)
    out = grouped["PersonDays"].max().to_frame()
    best = rows["PersonDays"].eq(grouped["PersonDays"].transform("max")).fillna(False) \
        & rows["Derivation"].notna()
    out["Derivation"] = rows[best].groupby(
        ["t", "i", "plot_id", "source", "season"])["Derivation"].agg(union_keys)
    roster = []
    for (t, season), g in members.groupby(["t", "season"], sort=True):
        rc = U.LABOR_COLMAPS[t][season]["family_roster"]
        m = g[["t", "i", "plot_id", "season"]].assign(
            d=pd.to_numeric(g[rc["days"]], errors="coerce"),
            no=pd.to_numeric(g[rc["flag"]], errors="coerce").eq(2),
            yes=pd.to_numeric(g[rc["flag"]], errors="coerce").eq(1))
        for key, x in m.groupby(["t", "i", "plot_id", "season"], sort=True):
            rec = x["d"].notna()
            # The plot's member cells as one row: the registered sum.
            total = L.member_day_sum(x[["d"]].T).iloc[0] if rec.any() else np.nan
            if not rec.any():
                if x["yes"].any() or not x["no"].any():
                    continue
                total, k = 0.0, union_keys([L.GATE_ZERO, L.MEMBER_DAY_SUM])
            elif (x["no"] & (x["d"] > 0)).any():
                k = union_keys([L.GATE_OVERRULED, L.MEMBER_DAY_SUM])
            else:
                k = L.MEMBER_DAY_SUM
            roster.append((key[0], key[1], key[2], "family", key[3], float(total), k))
    roster = pd.DataFrame(roster, columns=["t", "i", "plot_id", "source", "season",
                                           "PersonDays", "Derivation"]
                          ).set_index(["t", "i", "plot_id", "source", "season"])
    return pd.concat([out, roster])


@requires_s3
@pytest.mark.parametrize("key", KEYS)
def test_uganda_inputs_reproduce_every_keyed_known_plot(uganda, key):
    served, inp = uganda
    known = served[served.index.get_level_values("plot_id") != "unknown_plot"]
    if "labor_obs" in known.index.names:
        known = known.droplevel("labor_obs")
    _assert_reproduced(known, _uganda_expected(inp), key,
                       ["t", "i", "plot_id", "source", "season"])


@requires_s3
def test_uganda_2019_family_rows_come_from_the_roster_members(uganda):
    """R9: the 2019-20 family rows are the roster members' sums, so the
    inputs must carry the member rows behind every one of them."""
    served, inp = uganda
    fam = served.xs(("2019-20", "family"), level=("t", "source"), drop_level=False)
    fam = fam[fam["Derivation"].notna()].reset_index()
    members = inp[inp["member"].notna()].reset_index()
    members = members[members["t"] == "2019-20"]
    assert len(fam) and len(members)
    have = set(zip(members["i"], members["plot_id"], members["season"]))
    lacking = [k for k in zip(fam["i"], fam["plot_id"], fam["season"]) if k not in have]
    assert not lacking, f"{len(lacking)} 2019-20 family rows have no member rows, e.g. {lacking[:3]}"
