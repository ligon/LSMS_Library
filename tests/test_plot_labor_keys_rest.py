"""``plot_labor`` registry keys for the nine countries GH #2142 left (2026-12-24).

Benin, Cote d'Ivoire, Guinea-Bissau, Senegal, Togo, Malawi, Nigeria, Ethiopia
and GhanaSPS.  ``PersonDays`` is a member-day sum, a workers x days sum or a
weeks x days-per-week sum, and each served row says which.  No served value
moved (ledger ``sweep-plot-labor-keys-20261224.md``).

Two tiers: data-free (the function, the registry, the readers, and the
builders on synthetic rows), and served (``requires_s3``): the registered
functions over ``Country(C).derivation_inputs`` give every keyed row's
``PersonDays`` and key, both ways.
"""
import ast
import importlib.util
import re
import sys
from importlib import import_module
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.paths import countries_root

D = import_module("lsms_library.derivations")
L = import_module("lsms_library.labor_days")
NAN = np.nan
MDS, WTD, WPD, GZ = (L.MEMBER_DAY_SUM, L.WORKERS_TIMES_DAYS, L.WEEKS_TIMES_DAYS,
                     L.GATE_ZERO)
W5_WINDOW = "Nigeria::plot_labor::w5-hired-since-last-phone-call"
W3_PAY = "Nigeria::plot_labor::group-day-pay"
SEN_PAY = "Senegal::plot_labor::pay-9999-missing"
SEN_DAYS = "Senegal::plot_labor::family-days-9999-missing"
ROOT = Path(countries_root())
requires_s3 = pytest.mark.requires_s3

EHCVM = ("Benin", "CotedIvoire", "Guinea-Bissau", "Senegal", "Togo")
#: country -> the keys its rows carry
KEYS = {**{c: {MDS, WTD} for c in EHCVM}, "Malawi": {MDS, WPD},
        "Nigeria": {MDS, WTD, WPD, GZ}, "Ethiopia": {WTD, WPD, GZ}, "GhanaSPS": {WTD}}


def _module(country):
    name = country.lower()
    source = ROOT / country / "_" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"plr_{name.replace('-', '_')}", source)
    module = importlib.util.module_from_spec(spec)
    path = list(sys.path)
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = path
    return module


def _by_source(frame):
    """{(i, source): (PersonDays, key or None)}"""
    flat = frame.reset_index()
    return {(r.i, r.source): (float(r.PersonDays), None if pd.isna(r.Derivation) else r.Derivation)
            for r in flat.itertuples()}


# --- data-free ---------------------------------------------------------------

def test_weeks_times_days_sums_complete_slots():
    weeks = pd.DataFrame({"a": [2, NAN, 3], "b": [4, 5, NAN]})
    days = pd.DataFrame({"x": [5, 6, 7], "y": [1, NAN, NAN]})
    out = L.weeks_times_days(weeks, days)
    assert out.iloc[0] == 14 and pd.isna(out.iloc[1]) and out.iloc[2] == 21


def test_nobody_worked_is_a_recorded_zero_over_blank_days():
    workers = pd.DataFrame({"a": [0, 0, 0, 3, NAN, 0], "b": [0, NAN, 2, 0, NAN, 0]})
    days = pd.DataFrame({"x": [NAN, NAN, NAN, NAN, NAN, 0], "y": [NAN] * 6})
    assert L.nobody_worked(workers, days).tolist() == [True, True, False, False, False, False]


@pytest.mark.parametrize("counts,expected", [
    ([0, -99, NAN], False),
    ([NAN, NAN], False),
    ([0, NAN], True),
])
def test_nobody_worked_requires_every_recorded_count_to_be_zero(counts, expected):
    days = [NAN] * len(counts)
    assert L.nobody_worked([counts], [days]).tolist() == [expected]


def test_the_registry_names_each_country_under_its_own_keys():
    fr = D.framework_records()
    for country, keys in KEYS.items():
        for key in (MDS, WTD, WPD, GZ):
            assert (country in fr[key].countries) == (key in keys), (country, key)
    assert list(fr[WPD].countries) == ["Ethiopia", "Malawi", "Nigeria"]
    assert D.resolve_callable(fr[WPD].function) is L.weeks_times_days
    assert fr[WPD].inputs == "lsms_library.labor_days:plot_labor_inputs"


@pytest.mark.parametrize("country", list(KEYS))
def test_each_country_defines_one_reader_and_refuses_an_unknown_wave(country):
    """One definition: a second one in the same module would silently replace
    the first, and with it the waves only the first one reads."""
    name = country.lower()
    tree = ast.parse((ROOT / country / "_" / f"{name}.py").read_text(encoding="utf-8"))
    defs = [n for n in tree.body if isinstance(n, ast.FunctionDef)
            and n.name == "plot_labor_inputs"]
    assert len(defs) == 1, f"{country}: {len(defs)} definitions of plot_labor_inputs"
    reader = D.resolve_callable(f"lsms_library.countries.{country}._.{name}:plot_labor_inputs")
    with pytest.raises(KeyError):
        reader(wave="1900-01")


def _nigeria_wide(rows):
    cols = [f"sa2q1{s}{n}" for s in "abcd" for n in (1, 2, 3)]
    cols += [f"sa2q{n}" for n in range(2, 11)] + ["sa2q12a", "sa2q12b", "sa2q12c"]
    df = pd.DataFrame([{**dict.fromkeys(cols, NAN), **r} for r in rows.values()])
    return df.assign(hhid=range(1, len(df) + 1), plotid=1), list(rows)


def test_nigeria_wide_waves_key_each_construction():
    df, names = _nigeria_wide({
        "weeks x days": {"sa2q1a1": 1, "sa2q1a2": 2, "sa2q1a3": 5,
                         "sa2q1b1": 2, "sa2q1b2": 1, "sa2q1b3": 3},
        "days alone": {"sa2q1a1": 1, "sa2q1a3": 4},
        "nothing recorded": {"sa2q1a1": 1},
        "no member": {"sa2q1a2": 2, "sa2q1a3": 5},
        "hired": {"sa2q2": 3, "sa2q3": 2, "sa2q5": 0},
        "hired, days blank": {"sa2q2": 3},
        "nobody hired": {"sa2q2": 0, "sa2q5": 0},
        "0 hired beside days": {"sa2q2": 0, "sa2q3": 4},
        "exchange": {"sa2q12a": 2, "sa2q12b": 1},
    })
    got = _by_source(_module("Nigeria").plot_labor_wide("2011Q1", df))
    row = lambda name, source: got.get((str(names.index(name) + 1), source))
    assert row("weeks x days", "family") == (13.0, WPD)
    assert row("days alone", "family") == (4.0, WPD)
    assert row("nothing recorded", "family") == (0.0, None)
    assert row("no member", "family") is None
    assert row("hired", "hired") == (6.0, WTD)
    assert row("hired, days blank", "hired") == (0.0, None)
    assert row("nobody hired", "hired") == (0.0, GZ)
    assert row("0 hired beside days", "hired") == (0.0, WTD)
    assert row("exchange", "other") == (3.0, MDS)


@pytest.mark.parametrize("missing", [
    ["sa2q8"],
    ["sa2q9"],
    ["sa2q2", "sa2q5", "sa2q8"],
    ["sa2q3", "sa2q6", "sa2q9"],
    ["sa2q2", "sa2q5", "sa2q8", "sa2q3", "sa2q6", "sa2q9"],
])
def test_nigeria_missing_labor_categories_match_blank_cells(missing):
    ng = _module("Nigeria")
    df, _ = _nigeria_wide({
        "worked": {"sa2q2": 2, "sa2q3": 4},
        "nobody": {"sa2q2": 0},
        "no days": {"sa2q2": 3},
        "no counts or days": {},
    })
    df["sa2q12a"] = 2  # exchange rows survive even if every hired column is absent
    df[missing] = NAN
    full = ng.plot_labor_wide("2011Q1", df)
    sparse = ng.plot_labor_wide("2011Q1", df.drop(columns=missing))
    pd.testing.assert_frame_equal(sparse, full, check_exact=True)
    assert len(sparse.xs("other", level="source")) == 4


@pytest.mark.parametrize("block", ["pp_h", "pp_o", "ph_h", "ph_o"])
@pytest.mark.parametrize("omitted", ["count", "days", "map"])
def test_ethiopia_missing_labor_categories_match_blank_cells(block, omitted):
    eth = _module("Ethiopia")
    c = eth.plot_labor_colmap("2018-19")
    fields = [f"{block}_{kind}_{who}" for kind in "nd" for who in "mwc"]
    frame = pd.DataFrame({c[key]: [NAN] * 3 for key in fields})
    frame = frame.assign(household_id=["a", "b", "c"], holder_id="h",
                         parcel_id=1, field_id=1, s3q03=1)
    frame[c[f"{block}_n_m"]] = [2, 0, NAN]
    frame[c[f"{block}_d_m"]] = [3, NAN, NAN]

    def build(data, colmap):
        pp, ph = (data, None) if block.startswith("pp") else (None, data)
        return eth.plot_labor_for_wave("2018-19", pp, ph, colmap)

    full = build(frame, c)
    if omitted == "map":
        sparse = build(frame, {k: v for k, v in c.items() if k not in fields or k.endswith("_m")})
    else:
        key = f"{block}_n_c" if omitted == "count" else f"{block}_d_c"
        sparse = build(frame.drop(columns=c[key]), c)
    pd.testing.assert_frame_equal(sparse, full, check_exact=True)
    source = "hired" if block.endswith("_h") else "other"
    assert _by_source(sparse) == {("a", source): (6.0, WTD), ("b", source): (0.0, GZ)}


@pytest.mark.parametrize("part", ["pp", "ph"])
@pytest.mark.parametrize("case,expected", [
    ("absent id", (8.0, WPD)),
    ("blank id", (8.0, WPD)),
    ("zero id", (0.0, None)),
    ("absent weeks", None),
    ("absent days", None),
    ("blank weeks", None),
    ("blank days", None),
])
def test_ethiopia_family_keys_follow_available_time_columns(part, case, expected):
    eth = _module("Ethiopia")
    c = eth.plot_labor_colmap("2018-19")
    who, weeks, days = c[f"{part}_f_members"][0]
    fields = {"id": who, "weeks": weeks, "days": days}
    row = {"household_id": "a", "holder_id": "h", "parcel_id": 1,
           "field_id": 1, "s3q03": 1, who: 1, weeks: 2, days: 4}
    action, field = case.split()
    if action == "absent":
        del row[fields[field]]
    else:
        row[fields[field]] = 0 if action == "zero" else NAN
    data = pd.DataFrame([row])
    pp, ph = (data, None) if part == "pp" else (None, data)
    out = eth.plot_labor_for_wave("2018-19", pp, ph, c)
    assert _by_source(out) == ({} if expected is None else {("a", "family"): expected})
    key = eth._labor_line_keys(data, c, f"{part}_f").iloc[0]
    if expected is None or expected[1] is None:
        assert pd.isna(key)
    else:
        assert key == expected[1]


@pytest.mark.parametrize("part", ["pp", "ph"])
@pytest.mark.parametrize("dtype", ["Int64", "Float64", "string"])
def test_ethiopia_only_a_reported_zero_excludes_a_complete_slot(part, dtype, monkeypatch):
    eth = _module("Ethiopia")
    c = eth.plot_labor_colmap("2018-19")
    who, weeks, days = c[f"{part}_f_members"][0]
    data = pd.DataFrame({"household_id": ["a", "b", "c"], "holder_id": "h",
                         "parcel_id": 1, "field_id": 1, "s3q03": 1,
                         who: pd.Series([pd.NA, 0, 1], dtype=dtype), weeks: 2, days: 4})
    pp, ph = (data, None) if part == "pp" else (None, data)
    out = eth.plot_labor_for_wave("2018-19", pp, ph, c)
    assert _by_source(out) == {("a", "family"): (8.0, WPD),
                               ("b", "family"): (0.0, None),
                               ("c", "family"): (8.0, WPD)}

    # The registry reader must also return the weeks used in the sum.
    empty = {v: NAN for k, v in c.items() if k.startswith(("pp_h_", "pp_o_", "ph_h_", "ph_o_"))}
    monkeypatch.setattr(ll.local_tools, "get_dataframe", lambda *a, **kw: data.assign(**empty))
    inputs = eth.plot_labor_inputs("2018-19")
    assert inputs[f"{weeks}_summed"].dropna().tolist() == [2, 0, 2]


def test_ethiopia_keys_the_lines_it_sums_and_skips_member_id_0():
    eth = _module("Ethiopia")
    c = eth.plot_labor_colmap("2018-19")
    cells = sorted({v for k, v in c.items() if isinstance(v, str)}
                   | {x for k in ("pp_f_members", "ph_f_members") for t in c[k] for x in t})

    def frame(rows):
        out = pd.DataFrame([{**dict.fromkeys(cells, NAN), **r} for r in rows])
        out["s3q03"] = 1
        return out.assign(holder_id="h", parcel_id=1, field_id=1)

    who, weeks, days = c["pp_f_members"][0]
    ph_who, ph_weeks, ph_days = c["ph_f_members"][0]
    pp = frame([{"household_id": "a", who: 1, weeks: 2, days: 6, c["pp_h_n_m"]: 2, c["pp_h_d_m"]: 3},
                {"household_id": "b", who: 0, weeks: 2, days: 6, c["pp_h_n_m"]: 0},
                {"household_id": "c", c["pp_h_n_m"]: 0}])
    ph = frame([{"household_id": "a", ph_who: 2, ph_weeks: 1, ph_days: 1,
                 c["ph_o_n_w"]: 2, c["ph_o_d_w"]: 2, c["ph_h_n_w"]: 0},
                {"household_id": "c", c["ph_h_n_m"]: 0, c["ph_h_n_w"]: 3}])
    got = _by_source(eth.plot_labor_for_wave("2018-19", pp, ph, c))
    assert got[("a", "family")] == (13.0, WPD)
    assert got[("a", "hired")] == (6.0, WTD)
    assert got[("a", "other")] == (4.0, WTD)
    assert got[("b", "family")] == (0.0, None)
    assert got[("b", "hired")] == (0.0, GZ)
    # nobody at one visit, three women with no days at the other: not a No
    assert got[("c", "hired")] == (0.0, None)


def test_malawi_keys_days_and_not_a_wage_kept_alone():
    mwi = _module("Malawi")
    cols = [f"ag_d4{q}{x}" for q in (2, 3, 4) for x in "bcfgjkno"]
    cols += [f"ag_d4{q}{x}" for q in (7, 8) for x in "abcdef"]
    cols += [f"ag_d5{q}{x}" for q in (2, 4) for x in "abc"]
    df = pd.DataFrame([
        {"ag_d42b": 2, "ag_d42c": 3, "ag_d47a": 1, "ag_d48c": 4, "ag_d47b": 50, "ag_d52a": 2},
        {"ag_d47b": 80}], columns=cols).assign(hh=["a", "b"], plot=["1", "1"])
    block = mwi._plot_labor_block(df, hhid="hh", plotkey="plot", t="2010-11", hired_suffix="")
    got = _by_source(mwi.assemble_plot_labor("2010-11", [block]))
    assert got == {("a", "family"): (6.0, WPD), ("a", "hired"): (5.0, MDS),
                   ("a", "other"): (2.0, MDS), ("b", "hired"): (0.0, None)}


def test_ghanasps_keys_every_source_but_self():
    gh = _module("GhanaSPS")
    flat = pd.DataFrame({"t": "2013-14", "i": "1", "plot_id": "1", "season": "last",
                         "stage": "harvesting", "source": ["self", "hired"],
                         "PersonDays": [3.0, 8.0]})
    assert _by_source(gh.finish_labor_frame(flat, "2013-14")) == {
        ("1", "self"): (3.0, None), ("1", "hired"): (8.0, WTD)}


# --- served ------------------------------------------------------------------

def _num(frame, cols):
    return frame[cols].apply(lambda s: pd.to_numeric(s, errors="coerce")).astype(float)


def _by_count(rows, source, workers, days, piece):
    """Workers x days, the lines whose recorded counts are all 0, and any other
    line with a count of 0 and no product, which is served 0 without a key."""
    product = L.workers_times_days(rows[workers], rows[days])
    nobody = L.nobody_worked(rows[workers], rows[days])
    other = _num(rows, workers).eq(0).any(axis=1).to_numpy() & ~nobody & product.isna().to_numpy()
    yield piece(rows, source, product, WTD)
    yield piece(rows, source, np.where(nobody, 0.0, NAN), GZ)
    yield piece(rows, source, np.where(other, 0.0, NAN), pd.NA)


def _ehcvm(flat, piece):
    days = [c for c in flat if re.fullmatch(r"s16aq3[357]b_\d+", c)]
    a = [f"s16aq{q}a_{k}" for q in (39, 41, 43) for k in range(1, 5)]
    yield piece(flat, "family", L.member_day_sum(flat[days]), MDS)
    yield piece(flat, "hired", L.workers_times_days(
        flat[a], flat[[c.replace("a_", "b_") for c in a]]), WTD)


def _nigeria(flat, piece):
    w3 = flat[flat["t"].eq("2016Q1")].assign(stage="field_management")
    before = [f"sa2q1b_{s}" for s in "abcdefgh"]
    yield piece(w3, "family", L.weeks_times_days(
        w3[[f"{s}2_summed" for s in before]], w3[[f"{s}3" for s in before]]), WPD)
    yield from _by_count(w3, "hired", ["sa2q1c", "sa2q1f", "sa2q1i"],
                         ["sa2q1d", "sa2q1g", "sa2q1j"], piece)
    yield piece(w3, "other", L.member_day_sum(w3[["sa2q1n_a", "sa2q1n_b", "sa2q1n_c"]]), MDS)
    wide = flat[flat["t"].isin(["2011Q1", "2013Q1", "2016Q1"])]
    split = flat[flat["t"].eq("2019Q1")]
    slots = [f"sa2q1{s}" for s in "abcdefgh"]
    yield piece(wide, "family", L.weeks_times_days(
        wide[[f"{s}2_summed" for s in slots]], wide[[f"{s}3" for s in slots]]), WPD)
    yield from _by_count(wide, "hired", ["sa2q2", "sa2q5", "sa2q8"],
                         ["sa2q3", "sa2q6", "sa2q9"], piece)
    yield piece(wide, "other", L.member_day_sum(wide[["sa2q12a", "sa2q12b", "sa2q12c"]]), MDS)
    yield piece(split, "family", L.member_day_sum(split[["sa2aq1b"]]), MDS)
    yield piece(split, "hired", L.workers_times_days(
        split[["sa2bq2", "sa2bq5", "sa2bq8"]], split[["sa2bq3", "sa2bq6", "sa2bq9"]]), WTD)
    yield piece(split, "other", L.workers_times_days(
        split[[f"sa2bq14{g}" for g in "abc"]], split[[f"sa2bq15{g}" for g in "abc"]]), WTD)
    # GH #2005. The phone study includes two plots whose last interview
    # was still the planting visit. Only a later date marks a short window.
    w5 = flat[flat["t"].eq("2024Q1")]
    date = _module("Nigeria")._w5_date
    later = date(w5.last_interview_plot) > date(w5.ppVisitDate)
    short = w5.mm_plot.eq(1) & later
    keys = np.where(short, D.union_keys([WTD, W5_WINDOW]), WTD)
    yield piece(w5, "hired", L.workers_times_days(
        w5[[f"sa2bq2_{k}" for k in (1, 2, 3)]], w5[[f"sa2bq3_{k}" for k in (1, 2, 3)]]), keys)


def _ethiopia(flat, piece):
    eth = _module("Ethiopia")
    for wave, g in flat.groupby("t"):
        c = eth.plot_labor_colmap(wave)
        for part in ("pp", "ph"):
            members = [m for m in c[f"{part}_f_members"] if set(m) <= set(flat.columns)]
            somebody = pd.concat([pd.to_numeric(g[who], errors="coerce").ne(0)
                                  for who, _, _ in members], axis=1).to_numpy()
            weeks = _num(g, [f"{w}_summed" for _, w, _ in members]).where(somebody)
            yield piece(g, "family", L.weeks_times_days(
                weeks, g[[d for _, _, d in members]]), WPD)
            for block, source in (("h", "hired"), ("o", "other")):
                cells = [[c[f"{part}_{block}_{x}_{w}"] for w in "mwc"] for x in "nd"]
                yield from _by_count(g, source, *cells, piece)


def _malawi(flat, piece):
    for wave, g in flat.groupby("t"):
        slots = ([("b", "c"), ("f", "g"), ("j", "k"), ("n", "o")] if wave < "2016" else
                 [(f"b{n}", f"c{n}") for n in range(1, 14)])
        pairs = [(f"ag_d{q}{a}", f"ag_d{q}{b}") for q in (42, 43, 44) for a, b in slots
                 if f"ag_d{q}{a}" in g and f"ag_d{q}{b}" in g]
        days = L.weeks_times_days(g[[a for a, _ in pairs]], g[[b for _, b in pairs]])
        yield piece(g, "family", days.where(days > 0), WPD)
        for source, stems in (("hired", "4[678]"), ("other", "5[024]")):
            cells = [c for c in g if re.fullmatch(rf"ag_d{stems}[a-f]\d?_summed", c)]
            yield piece(g, source, L.member_day_sum(g[cells]), MDS)


def _ghanasps(flat, piece):
    gh = _module("GhanaSPS")
    first = flat[flat["t"].eq("2009-10")]
    later = flat[~flat["t"].eq("2009-10")]
    for stage, _, _, *blocks in gh._W1_STAGE_BLOCKS:
        for season, (lo, _hi) in zip(("major", "minor"), blocks):
            g = first[first["stage"].eq(stage) & first["season"].eq(season)]
            for source, offset in gh._W1_SOURCE_OFFSETS:
                stems = [f"s4aix_{lo + offset + k}" for k in range(3)]
                yield piece(g, source, L.workers_times_days(
                    g[[f"{s}iii_summed" for s in stems]], g[[f"{s}i_summed" for s in stems]]), WTD)
    for source, pairs in gh._LATER_SOURCE_COLUMNS.items():
        yield piece(later, source, L.workers_times_days(
            later[[f"{n}_summed" for n, _ in pairs]], later[[f"{d}_summed" for _, d in pairs]]), WTD)


LINES = {**{c: _ehcvm for c in EHCVM}, "Nigeria": _nigeria, "Ethiopia": _ethiopia,
         "Malawi": _malawi, "GhanaSPS": _ghanasps}


def _expected(country, inputs, levels):
    """Per served index: the registered functions over the inputs, lines summed."""
    def piece(rows, source, days, key):
        out = rows[[n for n in levels if n != "source" and n in rows]].copy()
        if "stage" in levels and "stage" not in out:            # Nigeria
            out["stage"] = rows["t"].isin(["2019Q1", "2024Q1"]).map(
                {True: "Farm-level", False: "harvesting"})
        out["source"] = source
        out["PersonDays"] = np.asarray(days, dtype=float)
        out["Derivation"] = key
        return out[out["PersonDays"].notna()]
    rows = pd.concat(list(LINES[country](inputs.reset_index(), piece)), ignore_index=True)
    if country == "GhanaSPS":
        labels = _module("GhanaSPS").labor_source_map()
        rows["source"] = rows["source"].map(lambda s: labels.get(s, s))
    grouped = rows.groupby(levels, sort=True)
    out = grouped["PersonDays"].sum().to_frame()
    # a gate zero counts only where every line is one
    out["Derivation"] = grouped["Derivation"].agg(
        lambda ks: GZ if ks.eq(GZ).fillna(False).all()
        else D.union_keys(k for k in ks.dropna() if k != GZ))
    return out[out["Derivation"].notna()]


@requires_s3
@pytest.mark.parametrize("country", list(KEYS))
def test_the_inputs_reproduce_every_keyed_row(country):
    model = ll.Country(country)
    served = model.plot_labor()
    levels = [n for n in ("t", "i", "plot_id", "season", "stage", "source", "labor_obs")
              if n in served.index.names]
    served = served.reset_index().set_index(levels)
    assert served.index.is_unique
    inputs = model.derivation_inputs(sorted(KEYS[country])[0])
    want = _expected(country, inputs, levels)
    if country in ("GhanaSPS", "Malawi"):  # a 0 is served only beside a wage (Malawi)
        want = want[(want["PersonDays"] > 0) | want.index.isin(served.index)]
    if country == "Nigeria":
        # Replay PersonDays independently of the 2015-16 Wage calculation.
        paid = ((served.index.get_level_values("t") == "2016Q1")
                & (served.index.get_level_values("source") == "hired")
                & served["Wage"].notna())
        marked = served["Derivation"].str.contains(W3_PAY, regex=False, na=False)
        assert (paid == marked).all()
        served.loc[paid, "Derivation"] = served.loc[paid, "Derivation"].map(
            lambda key: D.union_keys(k for k in key.split("+") if k != W3_PAY))
    if country == "Senegal":     # its own keys; tests/test_gh2774_senegal_plot_labor.py
        unknown = served.index[served["Derivation"].eq(SEN_DAYS).fillna(False).astype(bool)]
        assert len(unknown) == 1 and served.loc[unknown, "PersonDays"].isna().all()
        served, want = served.drop(unknown), want.drop(unknown)
        served["Derivation"] = served["Derivation"].map(
            lambda key: key if pd.isna(key)
            else D.union_keys(k for k in key.split("+") if k != SEN_PAY))
    got = served[served["Derivation"].notna()]
    keys = KEYS[country] | ({W5_WINDOW} if country == "Nigeria" else set())
    assert set(got["Derivation"].str.split("+").explode()) == keys
    lacking, extra = got.index.difference(want.index), want.index.difference(got.index)
    assert lacking.empty, f"{len(lacking)} keyed rows not reproduced, e.g. {list(lacking[:3])}"
    assert extra.empty, f"{len(extra)} rows the inputs key are not served keyed, e.g. {list(extra[:3])}"
    want = want.loc[got.index]
    bad = ~np.isclose(got["PersonDays"].astype(float), want["PersonDays"], rtol=1e-12, atol=1e-9)
    assert not bad.any(), f"{int(bad.sum())} rows differ, e.g. {list(got.index[bad][:3])}"
    assert (got["Derivation"].astype(object) == want["Derivation"].astype(object)).all()
    built = set(served.index.get_level_values("t"))
    assert set(got.index.get_level_values("t")) == built
    # an unkeyed row is not a sum: no days, a 0, or (GhanaSPS) the respondent's own
    rest = served[served["Derivation"].isna()]
    rest = rest[rest.index.get_level_values("source") != "self"]
    assert rest["PersonDays"].fillna(0).eq(0).all()
