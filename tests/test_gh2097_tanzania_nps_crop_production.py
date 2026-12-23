"""Tanzania NPS crop_production, stage 2 of GH #2097.

Rulings of 2026-12-22 (S2-Q1 to S2-Q10) are recorded in
``Tanzania/_/CONTENTS.org`` and ``.coder/ledger/sweep-tanzania-nps-crop-20261222.md``.
The config tier runs the builder's pure functions on invented frames.  The
served tier (S3) pins the cold build's counts.
"""
import ast
import csv
import hashlib
import inspect
from pathlib import Path
import warnings

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as C
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as P

ROOT = Path(__file__).resolve().parents[1]
TZ = countries_root() / "Tanzania"
SALE, FIX, Q7 = C.HH_CROP_SALE, C.HHID_CORRECTION, C.R1_SHORT_SALE
R1, R2, R3 = P.SOURCES[:3]
LABELS = {11: "Maize (grain)", 31: "Pulses", 71: "Ripe Bananas", 34: "Coffee & Cocoa"}


def _harmonize_crop():
    table = df_from_orgfile(str(TZ / "_" / "categorical_mapping.org"), name="harmonize_crop",
                            to_numeric=False)
    return table.assign(Code=table["Code"].astype(str).str.strip()).set_index("Code")


def _same(spec, fn):
    # The registry loads country modules by path, under its own module name.
    got = resolve_callable(spec)
    return (got.__qualname__ == fn.__qualname__
            and Path(inspect.getsourcefile(got)).resolve() == Path(inspect.getsourcefile(fn)).resolve())


# --- registration, scheme and manifest ---------------------------------------------

def test_code_212_is_vanilla_in_every_wave():
    # Ruling S2-Q8: every release that labels 212 calls it vanilla; it read
    # "Other Fruits | Other Fruit" here until 2026-12-22.
    row = _harmonize_crop().loc["212"]
    assert (row["Preferred Label"], row["Crop"]) == ("Spices (crop)", "Vanilla")
    assert str(row["2019-20"]).strip() == "212" and str(row["2020-21"]).strip() == "212"


def test_new_original_release_codes_are_mapped():
    # D8: 213 Soursop (88 round-2 harvest rows); 995-997 "Other" as 998.
    table = _harmonize_crop()
    assert table.loc["213", "Preferred Label"] == "Other Fruits"
    for code in ("995", "996", "997"):
        assert table.loc[code, "Preferred Label"] == table.loc["998", "Preferred Label"] == "Other Crop"
    assert "102" not in table.index  # no label in the release: served crop_102
    assert C.crop_labels()[213] == "Other Fruits"


def test_scheme_index_leaves_and_canonical_columns():
    scheme = load_yaml(TZ / "_/data_scheme.yml")
    assert scheme["Data Scheme"]["crop_production"]["index"] == "(t, i, plot_id, j, season, production_obs)"
    assert scheme["Data Scheme"]["crop_production"]["SourceMember"] == "str"
    leaves = scheme["Independent Wave Leaves"]["crop_production"]
    assert "absent_alias_groups" not in leaves and "old_answer_compiler" not in leaves
    assert leaves["scripts"] == {
        folder: hashlib.sha256((TZ / folder / "_" / "crop_production.py").read_bytes()).hexdigest()
        for folder in ("2008-15", "2019-20", "2020-21")}
    assert "crop_production" not in scheme["Logical Table Waves"]
    canonical = yaml.safe_load((ROOT / "lsms_library/data_info.yml").read_text(encoding="utf-8"))
    columns = canonical["Columns"]["crop_production"]
    assert columns["SourceMember"]["optional"] is True
    assert "`annual`" in columns["season"]["note"]
    assert C.SEASON == {"4A": "long rains", "4B": "short rains", "6A": "annual", "6B": "annual",
                        "5A": "long rains", "5B": "short rains", "7A": "annual", "7B": "annual"}


def test_three_derivations_are_registered():
    records = derivation_records("Tanzania")
    every = ["2008-09", "2010-11", "2012-13", "2014-15", "2019-20", "2020-21"]
    assert list(records[SALE].waves) == every
    assert _same(records[SALE].inputs, C.inputs_hh_crop_sale_single_row)
    assert _same(records[FIX].function, P.derive_corrected_y3_hhid)
    assert _same(records[FIX].inputs, C.inputs_y3_hhid_correction)
    assert list(records[FIX].waves) == ["2012-13"]
    assert _same(records[Q7].function, C.derive_r1_short_sale_kg_hundredfold)
    assert _same(records[Q7].inputs, C.inputs_r1_short_sale_kg_hundredfold)
    assert list(records[Q7].waves) == ["2008-09"] and list(records[Q7].columns) == ["Quantity_sold"]
    assert [a["basis"] for a in records[Q7].assumptions] == ["derived-from-data", "modelling-choice"]


def test_sources_match_the_release_member_manifest():
    with (ROOT / "examples/tanzania_nps/members.tsv").open(encoding="utf-8", newline="") as fp:
        manifest = {(int(r["study"]), r["file"]): r["checksum"] for r in csv.DictReader(fp, delimiter="\t")}
    seen = set()
    for s in P.SOURCES:
        for section, m in C.members(s).items():
            folder = "NPS-R%d" % s.round if s.folder == "2008-15" else Path(m.path).parent.name
            key = (s.catalog, f"Data/{folder}/{m.name}")
            assert manifest[key] == m.md5, key
            seen.add(key)
    assert len(seen) == 40
    script = (TZ / "2008-15/_/crop_production.py").read_text(encoding="utf-8")
    nodes = [n for n in ast.walk(ast.parse(script))
             if isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value.lower().endswith(".dta")]
    literals = [n.value for n in sorted(nodes, key=lambda n: (n.lineno, n.col_offset))]
    expected = [m.path if s.folder == "2008-15" else f"../../{s.folder}/Data/{m.path}"
                for s in P.SOURCES for m in C.members(s).values()]
    # The short-rains year answers (issue 2284) follow the cover member.
    assert literals == expected + [P.COVER.path] + list(P.year_manifest())
    with pytest.raises(ValueError, match="sealed manifest"):
        C.build_round_crop_production(tuple(expected[:-1]), P.COVER.path, P.year_manifest())


def test_round_columns_follow_each_release():
    r1, r2, r3 = (C._round_columns(n) for n in (1, 2, 3))
    assert (r1["4B"].qty, r1["4B"].harvested, r1["4B"].value) == ("s4bq15", "s4bq1", "s4bq16")
    assert r1["5B"] == C.Sale("s5bq2", "s5bq3", "s5bq1", ("s5bq5", "s5bq7"))
    assert (r2["4A"].qty, r2["4A"].month, r2["4A"].harvested) == ("ag4a_15", "ag4a_11_2", "ag4a_06")
    # Round 3 on: 4B kilograms are ag4b_28 (ag4b_27 is a fraction remaining).
    assert (r3["4B"].qty, r3["4B"].month, r3["4B"].harvested) == ("ag4b_28", "ag4b_24_2", "ag4b_19")
    # S2-Q4: the tree-crop end month's no-calendar code, by round.
    assert [c["6A"].month_codes for c in (r1, r2, r3, C._round_columns(4))] == [(0,), (0,), (99,), (99,)]
    assert r1["4A"].month_codes == r3["4B"].month_codes == (0,)


# --- one round, invented -----------------------------------------------------------

def _frame(**cols):
    return pd.DataFrame(cols)


def _round2():
    nan = float("nan")
    h = dict(y2_hhid=["h1", "h1", "h1", "h2", "h2", "h2", "h9"],
             plotnum=["M1", "M1", "M2", "M1", "M1", "M1", "M1"],
             zaocode=[11, 31, 31, 11, 11, nan, 11],
             ag4a_06=[1, 2, 1, 1, 1, 1, 1], ag4a_15=[100, nan, 50, 10, 20, 5, 7],
             ag4a_11_2=[6, nan, 0, 7, 7, 7, 7], ag4a_04=[1, 2, 2, 2, 2, 2, 2])
    frames = {
        "4A": _frame(**h),
        "4B": _frame(y2_hhid=["h1"], plotnum=["M1"], zaocode=[11], ag4b_06=[1], ag4b_15=[30],
                     ag4b_11_2=[12], ag4b_04=[2]),
        "6A": _frame(y2_hhid=["h1"], plotnum=["M3"], zaocode=[71], ag6a_08=[5], ag6a_07_4=[0], ag6a_05=[2]),
        "6B": _frame(y2_hhid=["h2"], plotnum=["M3"], zaocode=[34], ag6b_08=[0], ag6b_07_4=[3], ag6b_05=[2]),
        "5A": _frame(y2_hhid=["h1", "h1", "h2", "h1", "h1", "h2"], zaocode=[11, 31, 11, 21, 21, 31],
                     ag5a_02=[40, 10, 5, 1, 2, 0], ag5a_03=[4000, 500, 100, 10, 20, 0]),
        "5B": _frame(y2_hhid=["h1"], zaocode=[11], ag5b_02=[7], ag5b_03=[700]),
        "7A": _frame(y2_hhid=pd.Series([], dtype=object), zaocode=pd.Series([], dtype=float),
                     ag7a_03=pd.Series([], dtype=float), ag7a_04=pd.Series([], dtype=float)),
        "7B": _frame(y2_hhid=["h2"], zaocode=[34], ag7b_03=[nan], ag7b_04=[300]),
    }
    return frames


@pytest.fixture(scope="module")
def round2():
    out, report = C.round_crop_production(R2, _round2(), {"h1", "h2"}, LABELS)
    return out.reset_index(), report


def test_a_round_serves_every_harvest_record_and_sale(round2):
    f, report = round2
    member = "1050/AG_SEC{}.dta".format
    rows = {(r.i, r.plot_id, r.production_obs): r for r in f.itertuples()}
    assert len(f) == 12 and set(f["t"]) == {"2010-11"}
    # Sale on the crop's one harvest record: keyed, both members named.
    r = rows[("h1", "M1", "reported:4A:11")]
    assert (r.season, r.j, r.Quantity, r.harvest_month, r.intercropped) == ("long rains", "Maize (grain)", 100, 6, True)
    assert (r.Quantity_sold, r.Value_sold, r.Unit_sold, r.Derivation) == (40, 4000, "kg", SALE)
    assert r.SourceMember == member("4A") + "+" + member("5A")
    # "Did not harvest" is 0 kg; month code 0 is masked, not parsed.
    r = rows[("h1", "M1", "reported:4A:31")]
    assert (r.Quantity, r.u) == (0, "kg") and pd.isna(r.Quantity_sold) and pd.isna(r.Derivation)
    assert pd.isna(rows[("h1", "M2", "reported:4A:31")].harvest_month)
    # A repeated (household, plot, section, code): every record kept, /row:<n>.
    assert [rows[("h2", "M1", f"reported:4A:11/row:{n}")].Quantity for n in (0, 1)] == [10, 20]
    # The short rains attach 5B to 4B; the tree crops are annual and perennial.
    r = rows[("h1", "M1", "reported:4B:11")]
    assert (r.season, r.Quantity, r.Quantity_sold, r.Derivation) == ("short rains", 30, 7, SALE)
    assert r.SourceMember == member("4B") + "+" + member("5B")
    r = rows[("h1", "M3", "reported:6A:71")]
    assert (r.season, r.perennial, r.Quantity) == ("annual", True, 5) and pd.isna(r.harvest_month)
    # A sale with a value and no kilograms still attaches; no Unit_sold.
    r = rows[("h2", "M3", "reported:6B:34")]
    assert (r.Quantity, r.Value_sold, r.Derivation, r.harvest_month) == (0, 300, SALE, 3)
    assert pd.isna(r.Quantity_sold) and pd.isna(r.Unit_sold)
    # Farm-level: two harvest records, a repeated sale, no harvest record.
    farm = f[f["plot_id"] == "Farm-level"].set_index(["i", "production_obs"])
    assert sorted(farm.index) == [("h1", "reported:5A:21/row:0"), ("h1", "reported:5A:21/row:1"),
                                  ("h1", "reported:5A:31"), ("h2", "reported:5A:11")]
    assert set(farm["j"]) == {"crop_21", "Pulses", "Maize (grain)"}
    assert farm["Quantity"].isna().all() and farm["Derivation"].isna().all()
    assert (farm["SourceMember"] == member("5A")).all() and (farm["season"] == "long rains").all()
    assert report["sections"]["4A"] == {
        "rows": 7, "no_crop_code": 1, "not_in_cover": 1, "kept": 5, "no_crop_code_answered": 1,
        "no_crop_code_with_kg": 1, "did_not_harvest": 1, "did_not_harvest_kg_recorded": 0,
        "month_masked": {"0": 1}, "month_masked_with_kg": 1, "served": 5, "kg_positive": 4}
    assert {k: report[k] for k in ("sales", "sales_attached", "sales_farm_level", "repeated_harvest_rows",
                                   "repeated_sale_rows", "sales_without_harvest_record",
                                   "records_unattached_without_sale")} == {
        "sales": 7, "sales_attached": 3, "sales_farm_level": 4, "repeated_harvest_rows": 2,
        "repeated_sale_rows": 2, "sales_without_harvest_record": 2, "records_unattached_without_sale": 1}


def test_masked_month_codes_reach_no_date_report():
    # S2-Q4: end-month codes are masked before the parser sees them, so no
    # date report warns (and LSMS_DATE_STRICT reads pass).
    from lsms_library.datetime_parse import DatetimeParseWarning
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        C.round_crop_production(R2, _round2(), {"h1", "h2"}, LABELS)
    assert not [w for w in caught if issubclass(w.category, DatetimeParseWarning)]


def test_a_repeated_sale_never_attaches():
    harvest = pd.DataFrame({"i": ["h1"], "_section": ["4A"], "_code": pd.array([11], dtype="Int64")})
    sales = pd.DataFrame({"i": ["h1", "h1", "h2"], "_sale_section": ["5A"] * 3, "_section": ["4A"] * 3,
                          "_code": pd.array([11, 11, 11], dtype="Int64")})
    records, attach = C.sale_attachment(harvest, sales)
    assert records.tolist() == [1, 1, 0] and attach.tolist() == [False, False, False]
    records, attach = C.sale_attachment(harvest, sales.iloc[[0]])
    assert attach.tolist() == [True]


def test_round3_masks_99_in_tree_crops_and_corrects_the_key():
    frames = {s: _frame(y3_hhid=pd.Series([], dtype=object), plotnum=pd.Series([], dtype=object),
                        zaocode=pd.Series([], dtype=float)) for s in C.SECTIONS}
    cols = C._round_columns(3)
    for s in C.SECTIONS:
        for c in C._round_columns_needed(R3, s, cols[s]):
            frames[s][c] = pd.Series([], dtype=float) if c not in ("y3_hhid", "plotnum") else frames[s][c]
    frames["6A"] = _frame(y3_hhid=["1875-105", "2000-001"], plotnum=["M1", "M1"], zaocode=[71, 71],
                          ag6a_09=[10, 20], ag6a_07_4=[99, 5], ag6a_05=[2, 2])
    from lsms_library.datetime_parse import DatetimeParseWarning
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out, report = C.round_crop_production(R3, frames, {"1877-001", "2000-001"}, LABELS)
    assert not [w for w in caught if issubclass(w.category, DatetimeParseWarning)]
    f = out.reset_index().set_index("i")
    assert pd.isna(f.loc["1877-001", "harvest_month"]) and f.loc["1877-001", "Derivation"] == FIX
    assert f.loc["2000-001", "harvest_month"] == 5
    assert report["sections"]["6A"]["month_masked"] == {"99": 1}
    assert report["sections"]["6A"]["corrected_y3_key"] == 1 and report["rows_under_corrected_key"] == 1


# --- S2-Q7 (a): round 1's short-rains sale kilograms ---------------------------------

def _q7_frames():
    nan = float("nan")
    harvest = pd.DataFrame({
        "i": ["h1", "h1", "h1", "h2", "h3", "h1"], "_code": pd.array([11, 11, 31, 11, 11, 41], dtype="Int64"),
        "s4bq1": [1, 1, 1, 1, 2, 1], "s4bq15": [300, 200, 100, 100, 500, 100],
        "s4bq16": [30000, 20000, 10000, 10000, 50000, 10000]})
    sales = pd.DataFrame({
        "i": ["h1", "h1", "h2", "h2", "h1", "h1", "h3"],
        "_code": pd.array([11, 31, 11, 21, 41, 31, 11], dtype="Int64"),
        "s5bq1": [1, 1, 1, 1, 1, 2, 1], "s5bq2": [20000, 50, 20000, 75000, 5000, 9000, 900],
        "s5bq3": [20000, 5000, 2000000, 70000, 100000, 900, 90],
        "s5bq5": [nan] * 7, "s5bq7": [nan] * 7})
    return harvest, sales


def test_q7_rule_names_a_sale_only_where_the_division_fits_harvest_and_price():
    harvest, sales = _q7_frames()
    cols = C._round_columns(1)
    named, report = C.r1_short_rains_hundredfold(sales, harvest, cols["4B"], cols["5B"])
    # Named: 20,000 kg against a 500 kg harvest, 200 kg at TSh 100/kg, the harvest's price.
    assert named.tolist() == [True, False, False, False, False, False, False]
    assert {k: report[k] for k in ("sales", "with_harvest", "above_harvest", "named",
                                   "above_harvest_not_named", "without_harvest")} == {
        "sales": 6, "with_harvest": 4, "above_harvest": 3, "named": 1,
        "above_harvest_not_named": 2, "without_harvest": 2}
    assert [(r["i"], r["crop"]) for r in report["above_harvest_not_named_records"]] == [("h2", 11), ("h1", 41)]
    # A household whose only record answers "not harvested" has no harvest.
    assert [(r["i"], r["crop"]) for r in report["without_harvest_records"]] == [("h2", 21), ("h3", 11)]


def test_q7_derive_divides_only_the_named_records():
    got = C.derive_r1_short_sale_kg_hundredfold([20000, 50, None, 300], [True, False, True, None])
    assert got.tolist() == [200, 50, pd.NA, 300]


def _round1_frames():
    harvest, sales = _q7_frames()
    cols = C._round_columns(1)
    frames = {}
    for s in C.SECTIONS:
        need = C._round_columns_needed(R1, s, cols[s])
        frames[s] = pd.DataFrame({c: pd.Series([], dtype=object if c in ("hhid", "plotnum") else float)
                                  for c in need})
    frames["4B"] = harvest.rename(columns={"i": "hhid", "_code": "zaocode"}).assign(
        plotnum="M1", s4bq11_2=5, s4bq6=2)
    frames["4B"]["zaocode"] = frames["4B"]["zaocode"].astype(float)
    frames["4B"]["plotnum"] = ["M1", "M2", "M1", "M1", "M1", "M1"]
    frames["5B"] = sales.rename(columns={"i": "hhid", "_code": "zaocode"}).astype({"zaocode": float})
    return frames


def test_round1_build_stops_unless_the_rule_names_76():
    with pytest.raises(ValueError, match=r"S2-Q7 rule names \(1, 0, 1\), not \(76, 61, 15\)"):
        C.round_crop_production(R1, _round1_frames(), {"h1", "h2", "h3"}, LABELS)


def test_round1_named_sale_is_divided_and_keyed(monkeypatch):
    # #2270 review F4: the S2-Q7 key was pinned only by the served (S3) tier.
    # With the guard set to what these invented frames name, the one named
    # sale (h1's maize: two 4B records, so Farm-level) is served at 1/100 and
    # carries the key; no other row does.
    monkeypatch.setattr(C, "R1_SHORT_SALE_NAMED", (1, 0, 1))
    out, report = C.round_crop_production(R1, _round1_frames(), {"h1", "h2", "h3"}, LABELS)
    f = out.reset_index()
    d = f["Derivation"].astype("string")
    q7 = d.str.contains(Q7, regex=False).fillna(False).to_numpy(dtype=bool)
    assert q7.sum() == 1 and report["s2q7"]["named"] == 1
    r = f[q7].iloc[0]
    assert (r["t"], r["i"], r["plot_id"], r["j"], r["season"]) == (
        "2008-09", "h1", "Farm-level", "Maize (grain)", "short rains")
    assert (r["Quantity_sold"], r["Value_sold"]) == (200, 20000)
    assert r["production_obs"] == "reported:5B:11"
    # Every other sale keeps its recorded kilograms.
    assert set(f.loc[~q7, "Quantity_sold"].dropna()) <= set(_q7_frames()[1]["s5bq2"])


def test_build_serves_short_rains_records_with_no_plot_elsewhere(monkeypatch):
    # #2270 review F4 / S2-Q3: a short-rains record whose plot no other
    # section (and no plot roster) names is served, not dropped.  Pinned
    # until now only by the served (S3) tier.  The whole-build entry point
    # runs on invented round-2 frames: its reads are replaced, nothing else.
    import lsms_library.country as country_module
    from types import SimpleNamespace

    frames = _round2()
    frames["4B"] = pd.concat([frames["4B"], _frame(
        y2_hhid=["h2"], plotnum=["M9"], zaocode=[31], ag4b_06=[1], ag4b_15=[12],
        ag4b_11_2=[1], ag4b_04=[1])], ignore_index=True)

    class _Country:
        def __init__(self, *args, **kwargs):
            self.updated_ids = {}

        def __getitem__(self, wave):
            return SimpleNamespace(sources=SimpleNamespace(
                read=lambda *a, **k: pd.DataFrame({"round": [], "r_hhid": []})))

    monkeypatch.setattr(country_module, "Country", _Country)
    monkeypatch.setattr(C, "SOURCES", (R2,))
    monkeypatch.setattr(C, "_round_frames", lambda *a: (frames, {"h1", "h2"}, frozenset()))
    monkeypatch.setattr(C, "year_manifest", lambda: ())
    monkeypatch.setattr(C, "read_season_years", lambda *a: {"h2": 2009})
    members = tuple(m.path for m in C.members(R2).values())
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", C.CropProductionBridgeWarning)
        out = C.build_round_crop_production(members, C.COVER.path, ())
    f = out.reset_index()
    on_m9 = f[(f["i"] == "h2") & (f["plot_id"] == "M9")]
    assert len(on_m9) == 1
    r = on_m9.iloc[0]
    assert (r["t"], r["season"], r["production_obs"], r["Quantity"]) == (
        "2010-11", "short rains", "reported:4B:31", 12)
    assert r["season_year"] == 2009
    assert not ((f["i"] == "h2") & (f["plot_id"] == "M9") & (f["season"] != "short rains")).any()
    assert out.attrs["crop_production_report"]["2010-11/1050"]["sections"]["4B"]["served"] == 2


# --- the modern short rains (S2-Q2) --------------------------------------------------

def test_modern_rows_gain_season_and_the_short_rains():
    idx = pd.MultiIndex.from_tuples(
        [("2019-20", "0101-001", "1", "Maize (grain)", "reported:4A:11"),
         ("2019-20", "0101-001", "2", "Ripe Bananas", "reported:6A:71"),
         ("2019-20", "0101-001", "Farm-level", "Pulses", "reported:5A:31")],
        names=["t", "i", "plot_id", "j", "production_obs"])
    df = pd.DataFrame({"Quantity": [100.0, 5.0, None], "u": ["kg", "kg", None],
                       "Quantity_sold": [40.0, None, 3.0], "Value_sold": [4000.0, None, 300.0],
                       "harvest_month": [6, 2, None], "intercropped": [True, False, None],
                       "perennial": [False, True, False], "Derivation": [SALE, None, None],
                       "Unit_sold": ["kg", None, "kg"]}, index=idx)
    s4b = pd.DataFrame({"sdd_hhid": ["0101-001", "0101-001"], "plotnum": ["1", "3"], "cropid": [11, 31],
                        "ag4b_28": [30.0, 8.0], "ag4b_19": [1, 1], "ag4b_24_2": [12, 0], "ag4b_04": [2, 1]})
    s5b = pd.DataFrame({"sdd_hhid": ["0101-001"], "cropid": [11], "ag5b_02": [7.0], "ag5b_03": [700.0]})
    names = {s: f"AG_SEC_{s}.dta" for s in C.SECTIONS}
    colmap = dict(hhid="sdd_hhid", plot="plotnum", crop="cropid", qty="ag4b_28", harvested="ag4b_19",
                  month="ag4b_24_2", intercrop="ag4b_04", sold_qty="ag5b_02", sold_value="ag5b_03")
    out, report = C.modern_crop_production(df, "2019-20", 3885, s4b, s5b, colmap, names, LABELS)
    f = out.reset_index().set_index(["plot_id", "production_obs"])
    assert str(out["season_year"].dtype) == "Int64" and out["season_year"].isna().all()  # issue 2284
    assert f.loc[("1", "reported:4A:11"), "season"] == "long rains"
    assert f.loc[("1", "reported:4A:11"), "SourceMember"] == "3885/AG_SEC_4A.dta+3885/AG_SEC_5A.dta"
    assert f.loc[("2", "reported:6A:71"), ["season", "SourceMember"]].tolist() == ["annual", "3885/AG_SEC_6A.dta"]
    assert f.loc[("Farm-level", "reported:5A:31"), "SourceMember"] == "3885/AG_SEC_5A.dta"
    pd.testing.assert_frame_equal(
        out.xs("long rains", level="season", drop_level=True).iloc[:1].drop(columns=["SourceMember", "season_year"]),
        df.iloc[:1].astype({c: t for c, t in C._DTYPES.items() if c in df}), check_index_type=False)
    short = f.loc[("1", "reported:4B:11")]
    assert (short["season"], short["Quantity"], short["Quantity_sold"], short["Derivation"]) == (
        "short rains", 30, 7, SALE)
    assert short["SourceMember"] == "3885/AG_SEC_4B.dta+3885/AG_SEC_5B.dta"
    assert pd.isna(f.loc[("3", "reported:4B:31"), "harvest_month"])  # month 0 masked (D6)
    assert report["long_rows"] == 3 and report["4B"]["month_masked"] == {"0": 1}


# --- served (cold build, 2026-12-22) ---------------------------------------------------

@pytest.fixture(scope="module")
def served():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        frame = ll.Country("Tanzania").crop_production()
    out = frame.reset_index()
    out["catalog"] = out["SourceMember"].str.split("/").str[0]
    return frame, out


@pytest.mark.requires_s3
def test_served_vanilla_rows(served):
    # Cold build 2026-12-22: 13 modern permanent-crop (6A) records carry code
    # 212, two of them with a sale (3 kg and 2 kg, 2020-21), and one each in
    # rounds 1, 2 and 4, round 1's with a 10 kg sale.  All "Spices (crop)"
    # (S2-Q8); the modern 13 read "Other Fruits" before it.
    _, f = served
    code = f["production_obs"].astype("string").str.extract(r"^reported:[^:]+:(\d+)")[0]
    v = f[code == "212"]
    assert set(v["j"]) == {"Spices (crop)"} and set(v["season"]) == {"annual"}
    assert v.groupby("t").size().to_dict() == {"2008-09": 1, "2010-11": 1, "2014-15": 1,
                                               "2019-20": 1, "2020-21": 12}
    assert sorted(pd.to_numeric(v["Quantity_sold"]).dropna().tolist()) == [2.0, 3.0, 10.0]


# Cold build at 6b61afcb8 plus the stage-2 diff, 2026-12-22: rows and
# households by wave, season and WB catalogue (from SourceMember).
SERVED = {
    ("2008-09", "annual", "76"): (5993, 1581), ("2008-09", "long rains", "76"): (6047, 1961),
    ("2008-09", "short rains", "76"): (2078, 724),
    ("2010-11", "annual", "1050"): (9150, 1973), ("2010-11", "long rains", "1050"): (6458, 2173),
    ("2010-11", "short rains", "1050"): (1920, 681),
    ("2012-13", "annual", "2252"): (10833, 2396), ("2012-13", "long rains", "2252"): (8492, 2761),
    ("2012-13", "short rains", "2252"): (2368, 785),
    ("2014-15", "annual", "2862"): (6026, 1404), ("2014-15", "annual", "3455"): (1891, 437),
    ("2014-15", "long rains", "2862"): (6027, 1812), ("2014-15", "long rains", "3455"): (1684, 537),
    ("2014-15", "short rains", "2862"): (1384, 504), ("2014-15", "short rains", "3455"): (348, 138),
    ("2019-20", "annual", "3885"): (2119, 528), ("2019-20", "long rains", "3885"): (1463, 586),
    ("2019-20", "short rains", "3885"): (302, 138),
    ("2020-21", "annual", "5639"): (7353, 1822), ("2020-21", "long rains", "5639"): (6043, 2215),
    ("2020-21", "short rains", "5639"): (1198, 543),
}


@pytest.mark.requires_s3
def test_served_rows_by_wave_season_and_catalogue(served):
    frame, f = served
    assert frame.index.is_unique and len(f) == 89177
    got = f.groupby(["t", "season", "catalog"]).agg(rows=("i", "size"), hh=("i", "nunique"))
    assert {k: (int(r.rows), int(r.hh)) for k, r in got.iterrows()} == SERVED
    farm = f[f["plot_id"] == "Farm-level"]
    assert farm.groupby("t").size().to_dict() == {
        "2008-09": 681, "2010-11": 950, "2012-13": 1190, "2014-15": 1001,
        "2019-20": 201, "2020-21": 789}
    assert farm["Quantity"].isna().all()
    # D5: a repeated release record keeps its row, suffixed /row:<n>.
    assert f[f["production_obs"].str.contains("/row:", regex=False)].groupby("t").size().to_dict() == {
        "2008-09": 6, "2010-11": 357, "2012-13": 147, "2014-15": 56}
    # v is NA only on the 50 Extended households with two origin EAs, as in plot_features.
    na = f[f["v"].isna()]
    assert (len(na), na["i"].nunique(), set(na["t"])) == (363, 50, {"2014-15"})


@pytest.mark.requires_s3
def test_served_derivations_and_sales(served):
    _, f = served
    d = f["Derivation"].astype("string")
    keyed = d.str.contains(SALE, regex=False).fillna(False)
    q7 = d.str.contains(Q7, regex=False).fillna(False)
    sold = f["Quantity_sold"].fillna(0).gt(0) | f["Value_sold"].fillna(0).gt(0)
    by_t = {t: (int(keyed[x.index].sum()), int((x["plot_id"] == "Farm-level").sum()))
            for t, x in f[sold].groupby("t")}
    assert by_t == {"2008-09": (2368, 681), "2010-11": (2807, 950), "2012-13": (3426, 1190),
                    "2014-15": (2878, 1001), "2019-20": (650, 201), "2020-21": (2535, 789)}
    assert int(keyed.sum()) == 14664 and not (keyed & ~sold).any()
    # S2-Q7 (a): 76 records, 61 on the crop's 4B row and 15 Farm-level, all round 1.
    assert (int(q7.sum()), int((q7 & (f["plot_id"] != "Farm-level")).sum())) == (76, 61)
    assert set(f.loc[q7, "t"]) == {"2008-09"} and f.loc[q7, "Quantity_sold"].sum() == 22768
    assert int(d.str.contains(FIX, regex=False).fillna(False).sum()) == 1
    # The modern totals are the raw sums of 5A, 5B, 7A and 7B (#1457's oracle).
    modern = f[sold & f["t"].isin(["2019-20", "2020-21"])].groupby("t")["Value_sold"].sum()
    assert modern.to_dict() == {"2019-20": 330031400, "2020-21": 1469180570}


@pytest.mark.requires_s3
def test_served_short_rains_records_without_a_short_rains_plot(served):
    # S2-Q3: served and counted; plot_features is unchanged.  D13: 13 records
    # name a plot plot_features has in no season.
    _, f = served
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        plots = ll.Country("Tanzania").plot_features().reset_index()
    rows = f[f["plot_id"] != "Farm-level"]  # every wave: 2019-20 and 2020-21 have none
    keys = ["t", "i", "plot_id"]
    short = rows[rows["season"] == "short rains"].merge(
        plots[plots["season"] == "short rains"][keys].drop_duplicates(), on=keys,
        how="left", indicator=True)
    assert short[short["_merge"] == "left_only"].groupby("t").size().to_dict() == {
        "2008-09": 55, "2010-11": 4, "2014-15": 1}
    anywhere = rows.merge(plots[keys].drop_duplicates(), on=keys, how="left", indicator=True)
    missing = anywhere[anywhere["_merge"] == "left_only"]
    assert missing.groupby(["t", "season"]).size().to_dict() == {
        ("2008-09", "annual"): 10, ("2008-09", "short rains"): 2, ("2014-15", "annual"): 1}


# S2-Q4 on the releases: rows whose end-month code is masked, per section, from
# the build report of the cold build (2026-12-22).  Rounds 1-2 code the tree-crop
# month 0, rounds 3-4 and Extended 99; 4A and 4B use 0 in every round.
MASKED = {
    ("2008-09", 76): {"4A": {"0": 84}, "4B": {"0": 87}, "6A": {"0": 1159}, "6B": {"0": 1232}},
    ("2010-11", 1050): {"4A": {"0": 34}, "4B": {"0": 6}, "6A": {"0": 1643}, "6B": {"0": 2236}},
    ("2012-13", 2252): {"4A": {"0": 32}, "4B": {"0": 15}, "6A": {"99": 1563}, "6B": {"99": 2226}},
    ("2014-15", 2862): {"4A": {"0": 23}, "4B": {"0": 29}, "6A": {"99": 851}, "6B": {"99": 1218}},
    ("2014-15", 3455): {"4A": {"0": 11}, "4B": {"0": 6}, "6A": {"99": 238}, "6B": {"99": 342}},
}


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", ["2008-09", "2010-11", "2012-13", "2014-15"])
def test_release_month_codes_are_masked_before_parsing(wave):
    from lsms_library.datetime_parse import DatetimeParseWarning
    sources, country, cover, updated_ids = C._original_sources(wave)
    for source in sources:
        frames, cover_keys, ambiguous = C._round_frames(source, country, cover, updated_ids)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            out, report = C.round_crop_production(source, frames, cover_keys, C.crop_labels(), ambiguous)
        assert not [w for w in caught if issubclass(w.category, DatetimeParseWarning)]
        got = {s: report["sections"][s]["month_masked"] for s in ("4A", "4B", "6A", "6B")}
        assert got == MASKED[(wave, source.catalog)]
        assert out["harvest_month"].dropna().between(1, 12).all()


@pytest.mark.requires_s3
def test_served_strict_warm_read_passes(served, monkeypatch):
    # S2-Q4: no date report warns, so a warm read under LSMS_DATE_STRICT=1
    # (which replays the build's date reports) serves the same frame.
    frame, _ = served
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        strict = ll.Country("Tanzania").crop_production()
    pd.testing.assert_frame_equal(strict, frame)
