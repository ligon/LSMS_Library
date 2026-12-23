"""Tanzania ``season_year`` on crop_production and plot_features (GH #2284).

Ruling of 2026-12-23: the year of the last completed short rains, as the
household recorded it, on the short-rains rows of 2008-09, 2010-11, 2012-13 and
both 2014-15 samples; NA on every other row, where a household's answers
conflict, and in 2019-20 and 2020-21.  The config tier runs the real functions
on invented answers; the served tier pins the cold build of 2026-12-23.
"""
import csv
from pathlib import Path
from types import SimpleNamespace
import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as C
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as P
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = Path(__file__).resolve().parents[1]
R1, R2, R3, R4, EXT = P.SOURCES
TABLES = ("crop_production", "plot_features")


def test_the_column_is_an_optional_integer_in_both_tables():
    canonical = yaml.safe_load((ROOT / "lsms_library/data_info.yml").read_text(encoding="utf-8"))["Columns"]
    scheme = load_yaml(countries_root() / "Tanzania/_/data_scheme.yml")["Data Scheme"]
    for table in TABLES:
        for declared in (canonical[table]["season_year"], scheme[table]["season_year"]):
            assert (declared["type"], declared["optional"]) == ("int", True)
        assert "as the household" in canonical[table]["season_year"]["note"]
        assert "not verified" in canonical[table]["season_year"]["note"]


def test_year_questions_are_the_five_releases_of_rounds_1_to_4():
    # Round 4's 3B labels say 2011 / 2012; its form prints 2013 / 2014.  No
    # later round (3885, 5639) has an entry.
    assert {k: (q.years, q.sec3a, q.sec3b, q.screen and q.screen.path.rsplit("/", 1)[-1])
            for k, q in P.YEAR_QUESTIONS.items()} == {
        76: ((2007, 2008), "s3aq64", "s3bq65", None),
        1050: ((2009, 2010), "ag3a_73", "ag3b_74", "AG_FILTERS.dta"),
        2252: ((2011, 2012), "ag3a_75", "ag3b_76", "FILTERS.dta"),
        2862: ((2013, 2014), "ag3a_75", "ag3b_76", "ag_filters.dta"),
        3455: ((2013, 2014), "ag3a_75", "ag3b_76", "ag_filters.DTA")}
    with (ROOT / "examples/tanzania_nps/members.tsv").open(encoding="utf-8", newline="") as fp:
        manifest = {(int(r["study"]), r["file"].rsplit("/", 1)[-1]): r["checksum"]
                    for r in csv.DictReader(fp, delimiter="\t")}
    for source in P.SOURCES:
        for member, _ in P.year_members(source):
            assert manifest[(source.catalog, member.name)] == member.md5


def _answers(*places):
    return [(pd.Series(list(p), dtype=object), pd.Series(list(p.values()), dtype=float)) for p in places]


def test_a_year_needs_every_answer_to_agree():
    screen = {"agree": 1, "f_v_3a": 1, "f_v_3b": 2, "only_screen": 2, "none": None, "a_v_b": None}
    sec3a = {"agree": 1, "f_v_3a": 2, "f_v_3b": 2, "a_v_b": 1, "none": None}
    sec3b = {"agree": 1, "f_v_3b": 1, "a_v_b": 2, "only_3b": 1}
    answers = _answers(screen, sec3a, sec3b)
    # Two plots of one household in 3A with different codes.
    answers.append((pd.Series(["twice", "twice", "same", "same"]), pd.Series([1, 2, 2, 2])))
    got = P.season_years(R2, answers)
    assert {h for h, y in got.items() if pd.isna(y)} == {"f_v_3a", "f_v_3b", "a_v_b", "twice"}
    assert {h: y for h, y in got.items() if pd.notna(y)} == {
        "agree": 2009, "only_screen": 2010, "only_3b": 2009, "same": 2010}
    assert "none" not in got


def test_an_unread_answer_stops_the_build():
    with pytest.raises(ValueError, match="unknown short-rains year"):
        P.season_years(R2, _answers({"h": 3}))
    with pytest.raises(ValueError, match="unknown short-rains year"):
        P.season_years(R2, [(pd.Series(["h"]), pd.Series(["SHORT RAINY SEASON 2009"]))])


def test_round3_answers_follow_the_corrected_key():
    got = P.season_years(R3, _answers({"1875-105": 1, "2431-105": 1}, {"1877-001": 1, "2432-006": 2}))
    assert got["1877-001"] == 2011 and pd.isna(got["2432-006"]) and len(got) == 2
    assert P.season_years(R2, _answers({"1875-105": 1})) == {"1875-105": 2009}


def _rows(t, plot, households=("h1", "h2", "h3")):
    index = pd.MultiIndex.from_tuples(
        [(t, h, plot, s) for h in households for s in ("long rains", "short rains", "annual")],
        names=["t", "i", "plot_id", "season"])
    return pd.DataFrame({"season_year": pd.array([pd.NA] * len(index), dtype="Int64")}, index=index)


def test_only_short_rains_rows_are_filled():
    out, report = P.add_season_year(_rows("2010-11", "M1"), {"h1": 2009, "h2": pd.NA})
    assert str(out["season_year"].dtype) == "Int64"
    filled = out["season_year"].dropna()
    assert filled.to_dict() == {("2010-11", "h1", "M1", "short rains"): 2009}
    assert report == {"rows_filled": 1, "households_filled": 1, "rows_conflict": 1,
                      "households_conflict": 1, "rows_no_answer": 1, "households_no_answer": 1}


@pytest.mark.parametrize("table", TABLES)
def test_each_sample_of_2014_15_takes_its_own_answers(monkeypatch, table):
    """The whole-build entry points, with only the reads and the other columns
    replaced: the same household key means a different household, and answers
    differently, in the Refresh and the Extended sample."""
    import lsms_library.country as country_module

    first = P.SOURCES
    codes = {s.catalog: code for s, code in zip(first, (1, 2, 1, 1, 2))}

    def read(wave, member, columns):
        source = next(s for s in first if member in [m for m, _ in P.year_members(s)])
        code = codes[source.catalog]
        # h2 answers 3B against the other places.
        second = 3 - code if member is source.sec3b else code
        return pd.DataFrame({columns[0]: ["h1", "h2"], columns[1]: [code, second]})

    class _Country:
        updated_ids = {}

        def __init__(self, *args, **kwargs):
            pass

        def __getitem__(self, wave):
            return SimpleNamespace(sources=SimpleNamespace(
                read=lambda *a, **k: pd.DataFrame({"round": [], "r_hhid": []})))

    monkeypatch.setattr(country_module, "Country", _Country)
    monkeypatch.setattr(country_module, "Wave", lambda *a: SimpleNamespace(name="ext"))

    def rows(source, *args):
        return _rows(source.wave, str(source.catalog)), {"sections": {}}

    if table == "plot_features":
        monkeypatch.setattr(P, "_read", lambda wave, member, columns: (
            read(wave, member, columns) if len(columns) == 2 else pd.DataFrame()))
        monkeypatch.setattr(P, "round_plot_features", rows)
        members = tuple(P.script_path(s, m) for s in first for m in s.members)
        build = P.build_round_plot_features
    else:
        monkeypatch.setattr(P, "_read", read)
        monkeypatch.setattr(C, "_round_frames", lambda *a: ({}, set(), frozenset()))
        monkeypatch.setattr(C, "round_crop_production", rows)
        members = tuple(P.script_path(s, m) for s in first for m in C.members(s).values())
        build = C.build_round_crop_production
    with pytest.raises(ValueError, match="sealed manifest"):
        build(members, P.COVER.path, P.year_manifest()[:-1])
    out = build(members, P.COVER.path, P.year_manifest())
    got = {k[2]: v for k, v in out["season_year"].dropna().items() if k[1] == "h1"}
    assert got == {"76": 2007, "1050": 2010, "2252": 2011, "2862": 2013, "3455": 2014}
    filled = out["season_year"].dropna().index
    assert set(filled.get_level_values("season")) == {"short rains"}
    assert set(filled.get_level_values("i")) == {"h1"}  # h2 conflicts, h3 has no answer


def test_a_release_with_no_answer_stops_the_build(monkeypatch):
    monkeypatch.setattr(P, "_read", lambda wave, member, columns: pd.DataFrame(
        {columns[0]: ["h1"], columns[1]: [float("nan")]}))
    with pytest.raises(ValueError, match="no household answers"):
        P.read_season_years(R2, {R2.wave: None})


# --- served (cold build, 2026-12-23) ---------------------------------------------------

# Short-rains rows by table and WB catalogue: {year: rows filled}, rows blank
# because the household's answers conflict, and those households.
SERVED = {
    ("crop_production", "76"): ({2007: 698, 2008: 1370}, 10, 5),
    ("crop_production", "1050"): ({2009: 1845, 2010: 69}, 6, 4),
    ("crop_production", "2252"): ({2011: 1810, 2012: 541}, 17, 8),
    ("crop_production", "2862"): ({2013: 869, 2014: 504}, 11, 6),
    ("crop_production", "3455"): ({2013: 243, 2014: 105}, 0, 0),
    ("plot_features", "76"): ({2007: 501, 2008: 901}, 5, 4),
    ("plot_features", "1050"): ({2009: 1340, 2010: 63}, 5, 4),
    ("plot_features", "2252"): ({2011: 1183, 2012: 499}, 10, 8),
    ("plot_features", "2862"): ({2013: 1088, 2014: 509}, 11, 7),
    ("plot_features", "3455"): ({2013: 350, 2014: 114}, 2, 1),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("table", TABLES)
def test_served_years_by_sample(table):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        frame = getattr(ll.Country("Tanzania"), table)()
    assert str(frame["season_year"].dtype) == "Int64"
    f = frame.reset_index()
    f["catalog"] = f["SourceMember"].astype("string").str.split("/").str[0]
    short = f[(f["season"] == "short rains") & f["catalog"].isin(["76", "1050", "2252", "2862", "3455"])]
    assert f["season_year"].notna().sum() == short["season_year"].notna().sum()
    for catalog, g in short.groupby("catalog"):
        blank = g[g["season_year"].isna()]
        got = ({int(y): int(n) for y, n in g["season_year"].value_counts().items()},
               len(blank), blank["i"].nunique())
        assert got == SERVED[(table, catalog)], catalog
    # A household has one year, or none, on all its short-rains rows.
    assert short.groupby(["t", "i"])["season_year"].nunique(dropna=False).eq(1).all()


@pytest.mark.requires_s3
def test_both_tables_give_a_household_the_same_year():
    years = {}
    for table in TABLES:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            f = getattr(ll.Country("Tanzania"), table)().reset_index()
        short = f[(f["season"] == "short rains") & ~f["t"].isin(["2019-20", "2020-21"])]
        years[table] = short.groupby(["t", "i"])["season_year"].first()
    crop, plot = years["crop_production"].align(years["plot_features"], join="inner")
    assert len(crop) > 2500
    pd.testing.assert_series_equal(crop, plot)


@pytest.mark.requires_s3
@pytest.mark.parametrize("table", TABLES)
def test_a_wave_blank_by_ruling_reads_without_a_coverage_warning(table, monkeypatch):
    monkeypatch.setenv("LSMS_READ_STRICT", "1")  # an unexpected empty column is an error
    for wave in ("2019-20", "2020-21"):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            frame = getattr(ll.Country("Tanzania"), table)(waves=[wave])
        assert len(frame) and frame["season_year"].isna().all()
        assert str(frame["season_year"].dtype) == "Int64"
        assert not [w for w in caught if "season_year" in str(w.message)]
