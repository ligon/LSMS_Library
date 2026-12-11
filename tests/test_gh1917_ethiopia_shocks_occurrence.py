"""GH #1917: Ethiopia ESS ``shocks`` serves every shock the household reported.

Every ESS wave asks a 12-month Yes/No screen of each listed shock, ranks up to
three of those reported, and asks the effects, coping and (W1-W3) episode
counts only of the ranked ones.  The five YAML blocks read the follow-ups and
never read the screen, so an unranked Yes reached the finalizer as an all-null
row and was deleted: 1,310 Yes rows over the held releases.  The rule now
(``countries/Ethiopia/_/ethiopia_shocks.py``, bound as the ``shocks`` hook in
``_/mapping.py``; ruling 2026-12-10, A2 (a) / A3): a row is served when the
screen is Yes, or when a rank or any other answer the wave reads is recorded,
whatever the screen says.  ``Experienced`` is the screen as recorded, ``Rank``
the severity rank (1-3, NA where unranked).  No wave records the shock's date.
A row to serve whose ``(i, Shock)`` key is blank or repeated in the release
raises ``EthiopiaShocksError``: each release is a full household-by-shock grid,
so a smaller table must not stand in for a broken identifier.

The data-free tier runs the rule and the real YAML waves on invented grids;
the ``requires_s3`` tier pins the counts of the held releases.
"""
from __future__ import annotations

import warnings

import pandas as pd
import pytest
import yaml

from lsms_library import Country, local_tools
from lsms_library._formatting_leaf import load_callable
from lsms_library.paths import countries_root, data_root
from lsms_library.yaml_utils import SchemeLoader

ETHIOPIA = countries_root() / "Ethiopia"
RULE = ETHIOPIA / "_" / "ethiopia_shocks.py"
WAVES = ("2011-12", "2013-14", "2015-16", "2018-19", "2021-22")
OLD = ("2011-12", "2013-14", "2015-16")
SOURCES = {w: ("hh_s8q01", "hh_s8q02") if w in OLD else ("s9q01", "s9q02") for w in WAVES}
# Follow-ups the table does not serve, read as membership evidence (ruling
# 2026-12-11, item 4), and the waves where a row can be served on them alone.
EVIDENCE = {w: {"_fu_hh_s8q06": "hh_s8q06"} if w in OLD else {"_fu_s9q04_os": "s9q04_os"}
            for w in WAVES}
SERVED_ON_EVIDENCE = set(WAVES)
INDEX = ["t", "i", "Shock"]
BASE = ["AffectedIncome", "AffectedAssets", "AffectedProduction", "AffectedConsumption",
        "AffectedFoodStock", "Occurrence", "HowCoped0", "HowCoped1", "HowCoped2", "HowCopedSet"]


def _rule():
    return load_callable(RULE, "experienced_shocks")


def _namespace():
    """The leaf's names, constants included (``load_callable`` returns callables only)."""
    ns = {}
    exec(compile(RULE.read_text(encoding="utf-8"), str(RULE), "exec"), ns)
    return ns


# --------------------------------------------------------------- config

def test_every_wave_reads_the_screen_and_the_rank():
    for wave, (occ, rank) in SOURCES.items():
        info = yaml.safe_load((ETHIOPIA / wave / "_" / "data_info.yml").read_text())
        myvars = info["shocks"]["myvars"]
        assert myvars["Experienced"] == occ and myvars["Rank"] == rank, wave
        assert "Year" not in myvars and "Month" not in myvars, wave
        # Ruling 2026-12-11 item 4: the unserved follow-ups are read as
        # evidence; the write-in that names the shock is not read at all.
        evidence = {k: v for k, v in myvars.items() if k.startswith("_fu_")}
        assert evidence == EVIDENCE.get(wave, {}), wave
        assert "shock_type_os" not in [v if isinstance(v, str) else v[0] for v in myvars.values()]


def test_scheme_declares_the_columns_and_the_hook_is_bound():
    with open(ETHIOPIA / "_" / "data_scheme.yml", encoding="utf-8") as f:
        scheme = yaml.load(f, Loader=SchemeLoader)["Data Scheme"]["shocks"]
    assert scheme["Experienced"] == "bool" and scheme["Rank"] == "int"
    assert "materialize" not in scheme
    hooks = Country("Ethiopia", preload_panel_ids=False).formatting_functions
    assert hooks["shocks"].__name__ == "experienced_shocks"
    assert hooks["shocks"].__code__.co_filename == str(RULE.resolve())


# --------------------------------------------------------------- the rule

def test_decode_reads_both_label_families_and_numeric_ranks():
    import numpy as np
    ns = _namespace()
    decode = ns["decode"]
    got = decode(pd.Series(["Yes", "No", "1. YES", " 2.  NO ", None], dtype=object),
                 ns["SCREEN"], "occurrence")
    assert got.dtype.name == "boolean"
    assert got.tolist() == [True, False, True, False, pd.NA]
    ranks = decode(pd.Series(["Most Severe", "Second Most Severe", "Third Most Severe",
                              "1. 1st Severe", "2. 2nd Severe", "3. 3rd Severe",
                              1, 2.0, np.int8(3), np.nan], dtype=object), ns["RANK"], "rank")
    assert ranks.dtype.name == "Int64"
    assert ranks.tolist() == [1, 2, 3, 1, 2, 3, 1, 2, 3, pd.NA]


@pytest.mark.parametrize("what,values", [("occurrence", ["Yes", "Maybe"]),
                                         ("occurrence", ["Yes", 1]),
                                         ("rank", ["Most Severe", "Fourth"]),
                                         ("rank", [1, 4]),
                                         ("rank", [True])])
def test_decode_refuses_an_unknown_value(what, values):
    ns = _namespace()
    table = ns["SCREEN"] if what == "occurrence" else ns["RANK"]
    with pytest.raises(ValueError, match=f"unrecognised {what} values"):
        ns["decode"](pd.Series(values, dtype=object), table, what)


def _frame(rows):
    """Invented hook input: (i, Shock, screen, rank, AffectedIncome, HowCoped0, Occurrence)."""
    df = pd.DataFrame(rows, columns=["i", "Shock", "Experienced", "Rank",
                                     "AffectedIncome", "HowCoped0", "Occurrence"])
    df.insert(0, "t", "w")
    return df.set_index(INDEX)


def test_rule_membership_and_values():
    df = _frame([
        ("h1", "Drought", "Yes", "Most Severe", True, "Sold Livestock", 2.0),   # served before
        ("h1", "Flood", "Yes", None, None, None, None),                          # unranked Yes
        ("h1", "Fire", "Yes", "Third Most Severe", None, None, None),            # rank only
        ("h1", "Theft", "No", None, None, None, None),                           # bare No
        ("h2", "Illness", "No", None, None, "Obtained Credit", None),            # No, followed up
        ("h2", "Drought", "No", "Second Most Severe", None, None, None),         # No, rank only
        ("h3", "Theft", "No", None, None, None, 1.0),                            # No, count only
        ("h3", "Flood", None, None, None, None, None),                           # unanswered
        ("h3", "Fire", None, None, None, "Did Not Do Anything", None),           # unanswered, coping
    ])
    out = _rule()(df)
    assert out.index.is_unique
    assert set(out.index.droplevel("t")) == {
        ("h1", "Drought"), ("h1", "Flood"), ("h1", "Fire"), ("h2", "Illness"),
        ("h2", "Drought"), ("h3", "Theft"), ("h3", "Fire")}
    assert out["Experienced"].dtype.name == "boolean" and out["Rank"].dtype.name == "Int64"
    exp = out["Experienced"].droplevel("t")
    rank = out["Rank"].droplevel("t")
    assert {k: bool(v) for k, v in exp.dropna().items()} == {
        ("h1", "Drought"): True, ("h1", "Flood"): True, ("h1", "Fire"): True,
        ("h2", "Illness"): False, ("h2", "Drought"): False, ("h3", "Theft"): False}
    assert pd.isna(exp[("h3", "Fire")])
    assert rank[("h1", "Drought")] == 1 and rank[("h1", "Fire")] == 3
    assert rank[("h2", "Drought")] == 2 and pd.isna(rank[("h1", "Flood")])
    # Every row the all-null drop served before is kept with its values.
    before = df.drop(columns=["Experienced", "Rank"]).dropna(how="all")
    pd.testing.assert_frame_equal(out.loc[before.index, before.columns], before)


def test_rule_refuses_a_missing_column_and_an_empty_screen():
    df = _frame([("h1", "Drought", "Yes", None, None, None, None)])
    with pytest.raises(ValueError, match="does not read"):
        _rule()(df.drop(columns="Rank"))
    with pytest.raises(ValueError, match="empty on every row"):
        _rule()(df.assign(Experienced=None))


GOOD = [("h1", "Drought", "Yes", "Most Severe", True, "Sold Livestock", None),
        ("h1", "Flood", "No", None, None, None, None),
        ("h4", "Fire", "Yes", None, None, None, None)]


def _refused(df):
    """Run the rule, which must raise EthiopiaShocksError -- and nothing generic."""
    with pytest.raises(Exception) as caught:
        _rule()(df)
    err = caught.value
    assert type(err).__name__ == "EthiopiaShocksError", repr(err)
    assert type(err).__bases__ == (Exception,)
    assert not isinstance(err, (ValueError, KeyError, RuntimeError, LookupError))
    return str(err)


@pytest.mark.parametrize("bad,incomplete,repeated,named", [
    # an added Yes repeating another added Yes: both copies are refused
    ([("h3", "Fire", "Yes", None, None, None, None)] * 2, 0, 2, "('w', 'h3', 'Fire')"),
    # an added Yes repeating a row served before
    ([("h1", "Drought", "Yes", None, None, None, None)], 0, 2, "('w', 'h1', 'Drought')"),
    # an added Yes repeating a bare No, which is not served (so one row is counted)
    ([("h1", "Flood", "Yes", None, None, None, None)], 0, 1, "('w', 'h1', 'Flood')"),
    # blank, absent household; absent shock type; a row served before with no household
    ([("   ", "Flood", "Yes", None, None, None, None)], 1, 0, "('w', '   ', 'Flood')"),
    ([(None, "Flood", "Yes", None, None, None, None)], 1, 0, "'Flood'"),
    ([("h2", None, "Yes", "Most Severe", None, None, None)], 1, 0, "'h2'"),
    ([(None, "Theft", "No", None, None, "Obtained Credit", None)], 1, 0, "'Theft'"),
])
def test_a_blank_or_repeated_key_to_serve_raises(bad, incomplete, repeated, named):
    msg = _refused(_frame(GOOD + bad))
    assert f"{incomplete + repeated} shock(s) to serve have a broken (i, Shock) key" in msg
    assert f"{incomplete} incomplete and {repeated} repeated in the release" in msg
    assert named in msg


def test_the_error_counts_every_broken_key_and_names_ten():
    bad = [(f"h{n}", "Fire", "Yes", None, None, None, None) for n in range(10, 16)] * 2
    msg = _refused(_frame(GOOD + bad + [("   ", "Flood", "Yes", None, None, None, None)]))
    assert "13 shock(s) to serve have a broken (i, Shock) key, 1 incomplete and 12 repeated" in msg
    assert msg.count("('w', ") == 10 and ", ..." in msg


def test_a_broken_key_on_a_row_not_served_is_not_refused():
    """Only rows to be served are judged: two bare No rows, a blank unanswered one."""
    df = _frame(GOOD + [("h5", "Theft", "No", None, None, None, None),
                        ("h5", "Theft", "No", None, None, None, None),
                        ("   ", "Theft", None, None, None, None, None)])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        out = _rule()(df)
    assert set(out.index.droplevel("t")) == {("h1", "Drought"), ("h4", "Fire")}


def test_a_follow_up_read_only_as_evidence_makes_a_row_and_is_dropped():
    """Ruling 4 (2026-12-11): a ``_fu_*`` answer counts; a blank string does not."""
    df = _frame(GOOD + [("h5", "Theft", "No", None, None, None, None),     # _fu_ count 2
                        ("h5", "Flood", "No", None, None, None, None),     # _fu_ text
                        ("h5", "Fire", "No", None, None, None, None),      # _fu_ blank
                        ("h6", "Theft", None, None, None, None, None),     # unanswered, _fu_ 0
                        ("h6", "Flood", "No", None, None, None, None)])    # bare No
    df["_fu_count"] = [None] * len(GOOD) + [2.0, None, None, 0.0, None]
    df["_fu_text"] = [""] * len(GOOD) + ["", "Prayed", "   ", "", ""]
    out = _rule()(df)
    assert not [c for c in out.columns if c.startswith("_fu_")]
    assert set(out.index.droplevel("t")) == {("h1", "Drought"), ("h4", "Fire"), ("h5", "Theft"),
                                             ("h5", "Flood"), ("h6", "Theft")}
    exp = out["Experienced"].droplevel("t")
    assert not exp[("h5", "Theft")] and not exp[("h5", "Flood")] and pd.isna(exp[("h6", "Theft")])
    added = out.droplevel("t").loc[[("h5", "Theft"), ("h5", "Flood"), ("h6", "Theft")]]
    assert added[["AffectedIncome", "HowCoped0", "Occurrence", "Rank"]].isna().all().all()
    # The rows served without the evidence columns are served the same with them.
    base = _rule()(df.drop(columns=["_fu_count", "_fu_text"]))
    pd.testing.assert_frame_equal(out.loc[base.index], base)


def test_a_row_served_on_evidence_alone_still_needs_a_sound_key():
    df = _frame(GOOD + [("h1", "Flood", "No", None, None, None, None)])   # repeats GOOD's bare No
    df["_fu_count"] = [None, 1.0, None, 1.0]
    msg = _refused(df)
    assert "2 shock(s) to serve have a broken (i, Shock) key, 0 incomplete and 2 repeated" in msg


# --------------------------------------------------------------- the YAML waves

def _grid(wave):
    """Invented section 8 (W1-W3) / section 9 (W4-W5) grid for one wave."""
    old = wave in OLD
    hh = "household_id2" if wave in ("2013-14", "2015-16") else "household_id"
    yes, no = ("Yes", "No") if old else ("1. YES", "2. NO")
    r1, r2, r3 = (("Most Severe", "Second Most Severe", "Third Most Severe") if old
                  else ("1. 1st Severe", "2. 2nd Severe", "3. 3rd Severe"))
    dec = "Decrease" if old else "2. DECREASED"
    sold, nothing = (("Sold Livestock", "Did Not Do Anything") if old
                     else ("15. SOLD LIVESTOCK", "19. DID NOT DO ANYTHING"))
    drought, flood, fire, illness = (("Drought", "Flood", "Fire", "Illness of Household Member")
                                     if old else ("6. DROUGHT", "7. FLOOD", "15. FIRE",
                                                  "4. ILLNESS OF HOUSEHOLD MEMBER"))
    rows = [("h1", drought, yes, r1, dec, sold, 2.0, 3.0),
            ("h1", flood, yes, None, None, None, None, None),
            ("h1", fire, yes, r3, None, None, None, None),
            ("h2", illness, no, None, None, nothing, None, None),
            ("h2", drought, no, r2, None, None, None, None),
            ("h3", drought, yes, None, None, None, None, None),
            ("h3", flood, None, None, None, None, None, None),
            ("h3", fire, no, None, None, None, None, 2.0)]   # the unserved count Q6 only
    if old:
        cols = [hh, "hh_s8q00", "hh_s8q01", "hh_s8q02", "hh_s8q03_a", "hh_s8q04_a",
                "hh_s8q05", "hh_s8q06"]
        extra = ["hh_s8q03_b", "hh_s8q03_c", "hh_s8q03_d", "hh_s8q03_e", "hh_s8q04_b",
                 "hh_s8q04_c"]
    else:
        # W4-W5 have no Q5/Q6.  h3 Fire carries only the coping write-in
        # s9q04_os (a follow-up); h3 Flood, unanswered, only shock_type_os,
        # which names the shock and is not one.  Both are '' elsewhere.
        os_coping = {("h3", fire): "Prayed"}
        os_shock = {("h3", flood): "Hailstorm"}
        rows = [r[:6] + (os_coping.get(r[:2], ""), os_shock.get(r[:2], "")) for r in rows]
        cols = [hh, "shock_type", "s9q01", "s9q02", "s9q03a", "s9q04_1", "s9q04_os",
                "shock_type_os"]
        extra = ["s9q03b", "s9q03c", "s9q03d", "s9q03e", "s9q04_2", "s9q04_3"]
    df = pd.DataFrame(rows, columns=cols)
    for c in extra:
        df[c] = None
    for c in cols[1:6] + extra:
        df[c] = df[c].astype("category")
    return df


@pytest.fixture
def yaml_wave(tmp_path, monkeypatch):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    data_root.cache_clear()

    def build(wave):
        raw = _grid(wave)
        monkeypatch.setattr(local_tools, "get_dataframe", lambda *a, **k: raw.copy())
        c = Country("Ethiopia", preload_panel_ids=False)
        built = c[wave].grab_data("shocks")
        public = c._finalize_result(built.copy(), c.resources["Data Scheme"]["shocks"], "shocks")
        return built, public.reorder_levels(INDEX).sort_index()
    yield build
    data_root.cache_clear()


@pytest.mark.filterwarnings("ignore::lsms_library.null_read_audit.NullReadWarning")
@pytest.mark.parametrize("wave", WAVES)
def test_yaml_wave_serves_every_reported_shock(yaml_wave, wave):
    built, public = yaml_wave(wave)
    assert built.index.is_unique and public.index.is_unique
    keys = {(i, s) for _, i, s in public.index}
    drought, flood, fire = "Drought", "Flood", "Fire"
    illness = "Illness of Household Member" if wave in OLD else "Illness Of Household Member"
    # h3 Fire is a No carrying only an unserved follow-up (Q6 in W1-W3, the
    # coping write-in in W4-W5): a row where the wave reads it as evidence
    # (ruling 2026-12-11, item 4).  h3 Flood, unanswered, carries nothing but
    # (in W4-W5) shock_type_os, which names the shock: never a row.
    on_evidence = {("h3", fire)} if wave in SERVED_ON_EVIDENCE else set()
    assert keys == {("h1", drought), ("h1", flood), ("h1", fire), ("h2", illness),
                    ("h2", drought), ("h3", drought)} | on_evidence
    assert not [c for c in built.columns if str(c).startswith("_fu_")]
    assert not [c for c in public.columns if str(c).startswith("_fu_") or c.endswith("_os")]
    row = public.droplevel("t")
    assert row["Experienced"].dtype.name == "boolean" and row["Rank"].dtype.name == "Int64"
    assert row.loc[("h1", drought), "Rank"] == 1 and row.loc[("h1", fire), "Rank"] == 3
    assert row.loc[("h2", drought), "Rank"] == 2
    assert not row.loc[("h2", illness), "Experienced"]
    assert not row.loc[("h2", drought), "Experienced"]
    assert row["Experienced"].sum() == 4
    assert (row["Experienced"] == False).sum() == 2 + len(on_evidence)  # noqa: E712
    # Added rows (unranked Yes, rank-only, evidence-only) carry no served
    # follow-up and acquire no filler on the coping read path.
    added = row.loc[[("h1", flood), ("h1", fire), ("h2", drought), ("h3", drought),
                     *sorted(on_evidence)]]
    base = [c for c in BASE if c in row.columns]
    assert "HowCopedSet" in base
    assert added[base].isna().all().all()
    # The served-before rows keep their answers.
    assert bool(row.loc[("h1", drought), "AffectedIncome"])
    assert row.loc[("h2", illness), "HowCopedSet"] == row.loc[("h2", illness), "HowCoped0"]
    if wave in OLD:
        assert row.loc[("h1", drought), "Occurrence"] == 2


@pytest.mark.parametrize("wave", ["2011-12", "2021-22"])
def test_yaml_wave_refuses_an_unknown_screen_label(yaml_wave, wave, monkeypatch):
    raw = _grid(wave)
    col = "hh_s8q01" if wave in OLD else "s9q01"
    raw[col] = raw[col].astype(object).replace({"Yes": "Maybe", "1. YES": "Maybe"})
    monkeypatch.setattr(local_tools, "get_dataframe", lambda *a, **k: raw.copy())
    with pytest.raises(ValueError, match="unrecognised occurrence values"):
        Country("Ethiopia", preload_panel_ids=False)[wave].grab_data("shocks")


def _grid_plus(wave, household):
    """The grid plus a second unranked-Yes Flood row for ``household``."""
    raw = _grid(wave)
    cats = [c for c in raw.columns if str(raw[c].dtype) == "category"]
    extra = raw.iloc[[1]].astype(object).copy()
    extra.iloc[0, 0] = household
    out = pd.concat([raw.astype(object), extra], ignore_index=True)
    for c in cats:
        out[c] = out[c].astype("category")
    return out


@pytest.mark.parametrize("wave", ["2011-12", "2021-22"])
@pytest.mark.parametrize("household,broken", [("h1", "0 incomplete and 2 repeated"),
                                              ("   ", "1 incomplete and 0 repeated")])
def test_yaml_wave_refuses_a_broken_key(yaml_wave, wave, household, broken, monkeypatch):
    raw = _grid_plus(wave, household)
    monkeypatch.setattr(local_tools, "get_dataframe", lambda *a, **k: raw.copy())
    with pytest.raises(Exception) as caught:
        Country("Ethiopia", preload_panel_ids=False)[wave].grab_data("shocks")
    assert type(caught.value).__name__ == "EthiopiaShocksError", repr(caught.value)
    assert broken in str(caught.value)


def _is_the_key_refusal(err):
    """``EthiopiaShocksError`` itself, or as relayed from a parallel wave worker.

    With ``LSMS_BUILD_WORKERS`` above 1 (or unset, on a multi-wave read) the
    wave builds in a worker; the leaf's class does not pickle back, so
    ``_parallel_waves.relay`` raises ``errors.WaveWorkerError`` naming it.
    Loud either way.
    """
    name = type(err).__name__
    return name == "EthiopiaShocksError" or (
        name == "WaveWorkerError" and str(err).startswith("EthiopiaShocksError: "))


def test_a_country_read_raises_rather_than_serve_fewer_rows(yaml_wave, monkeypatch):
    """Through ``Country.shocks()``: no smaller table, cold or on a later read."""
    raw = _grid_plus("2011-12", "h1")
    monkeypatch.setattr(local_tools, "get_dataframe", lambda *a, **k: raw.copy())
    for _ in range(2):
        with pytest.raises(Exception) as caught:
            Country("Ethiopia", preload_panel_ids=False).shocks(waves=["2011-12"])
        assert _is_the_key_refusal(caught.value), repr(caught.value)
    assert not list(data_root().rglob("shocks.parquet"))


def test_a_broken_wave_fails_a_multi_wave_read(yaml_wave, monkeypatch):
    """W1 broken, W2 clean: the read raises; it does not serve W2 alone.

    Serial builds stop at W1; parallel ones may write W2's wave parquet, but
    never the country table.
    """
    grids = {"sect8_hh_w1": _grid_plus("2011-12", "h1"), "sect8_hh_w2": _grid("2013-14")}

    def fake(*a, **k):
        fn = str(a[0] if a else k.get("fn"))
        for stem, grid in grids.items():
            if stem in fn:
                return grid.copy()
        raise FileNotFoundError(fn)
    monkeypatch.setattr(local_tools, "get_dataframe", fake)
    with pytest.raises(Exception) as caught:
        Country("Ethiopia", preload_panel_ids=False).shocks(waves=["2011-12", "2013-14"])
    assert _is_the_key_refusal(caught.value), repr(caught.value)
    assert not (data_root() / "Ethiopia" / "var" / "shocks.parquet").exists()
    assert not (data_root() / "Ethiopia" / "2011-12" / "_" / "shocks.parquet").exists()


# --------------------------------------------------------------- held releases

# Measured cold on the held files (development 6cd9162e2 base vs this branch):
# served before -> after, rows added, Yes answers, Experienced False, ranked.
# Ruling 2026-12-11 item 4 adds the three Q6-only No rows (W1 2, W2 1).
HELD = {
    "2011-12": dict(before=3553, after=3633, added=80, added_yes=78, yes=3630, no=3, ranked=3571),
    "2013-14": dict(before=3128, after=3158, added=30, added_yes=28, yes=3153, no=5, ranked=3083),
    "2015-16": dict(before=5541, after=5676, added=135, added_yes=135, yes=5676, no=0, ranked=5510),
    "2018-19": dict(before=3736, after=4035, added=299, added_yes=299, yes=4035, no=0, ranked=3736),
    "2021-22": dict(before=5823, after=6593, added=770, added_yes=770, yes=6593, no=0, ranked=5823),
}


@pytest.mark.requires_s3
def test_served_rows_are_every_reported_shock_of_the_held_releases():
    served = Country("Ethiopia").shocks()
    assert served.index.is_unique
    by = served.index.get_level_values("t")
    base = [c for c in BASE if c in served.columns]
    for wave, n in HELD.items():
        w = served[by == wave]
        assert len(w) == n["after"], wave
        assert int(w["Experienced"].sum()) == n["yes"], wave
        assert int((w["Experienced"] == False).sum()) == n["no"], wave  # noqa: E712
        assert int(w["Experienced"].isna().sum()) == 0, wave
        assert int(w["Rank"].notna().sum()) == n["ranked"], wave
        # Rows this rule added: no answer the table served before.  All but
        # three are Yes: W2's No that was ranked and nothing else, and the
        # three Q6-only Nos (W1 2, W2 1).
        added = w[w[base].isna().all(axis=1)]
        assert len(added) == n["added"], wave
        assert int(added["Experienced"].sum()) == n["added_yes"], wave
    assert sum(n["after"] - n["before"] for n in HELD.values()) == 1314
    # The triage estimate of Yes rows dropped before (GH #1917, A2).
    assert sum(n["added_yes"] for n in HELD.values()) == 1310
    assert not [c for c in served.columns if str(c).startswith("_fu_")]


@pytest.mark.requires_s3
def test_the_q6_only_no_rows_are_served():
    """Ruling 2026-12-11 item 4: three held rows answer No and carry only the
    unserved count hh_s8q06 (W1 2, W2 1; Q6 = 2, 2, 1).  They are rows, with
    Experienced False, no rank and every served follow-up NA."""
    cases = {"2011-12": [("12010100401074", "Involuntary Loss of House/Farm"),
                         ("12010100401074", "Local Unrest/Violence")],
             "2013-14": [("071006088802401118", "Great Loss/Death of Livestock")]}
    for wave, keys in cases.items():
        served = Country("Ethiopia")[wave].grab_data("shocks").droplevel("t")
        assert not [c for c in served.columns if str(c).startswith("_fu_")]
        rows = served.loc[keys]
        assert len(rows) == len(keys), wave
        assert (rows["Experienced"] == False).all(), wave  # noqa: E712
        assert rows["Rank"].isna().all(), wave
        assert rows[[c for c in BASE if c in rows.columns]].isna().all().all(), wave
