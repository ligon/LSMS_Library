"""Release membership, row conservation and survey-specific examples for #2097."""

import csv
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from examples.tanzania_nps_agriculture import (
    crop_areas, family_work, hired_work, interview_counts, source,
)
from lsms_library.paths import countries_root
from lsms_library.provenance import read_provenance, render_source_org


EXAMPLES = Path(__file__).resolve().parents[1] / "examples" / "tanzania_nps"
SAMPLES = [(1, 76, "Original", 31), (2, 1050, "Original", 32),
           (3, 2252, "Original", 29), (4, 2862, "Refresh", 23),
           (4, 3455, "Extended", 22)]


def _rows(table, study):
    with (EXAMPLES / (table + ".tsv")).open(encoding="utf-8", newline="") as fp:
        return [r for r in csv.DictReader(fp, delimiter="\t") if int(r["study"]) == study]


def test_partial_acquisition_keeps_primary_study_and_release_notes():
    record = read_provenance(countries_root(), "Tanzania", "2008-15")
    assert record.catalog_ids == ["3814"]
    assert record.covers == ["76", "1050", "2252", "2862"]
    assert record.idno == "TZA_2008-2014_NPS-UPD_v01_M"
    text = render_source_org(record)
    path = countries_root() / "Tanzania/2008-15/Documentation/SOURCE.org"
    assert text == path.read_text(encoding="utf-8")
    assert "TZA_2008_NPS1_v02_M_STATA_English_labels.zip" in text
    assert "TZA_2014_NPS-R4_v03_M_STATA11.zip" in text
    assert "c392941c91ffddf786455107ae4fb343" in text


@pytest.mark.parametrize("rd,study,sample,total", SAMPLES)
def test_file_identity_and_coverage_are_specific_to_each_release(rd, study, sample, total):
    tz = ll.Country("Tanzania")
    assert "2014-15-EXT" not in tz.waves
    files = _rows("members", study)
    report = _rows("coverage", study)
    assert len(files) == len(report) == total
    assert len({r["section"] for r in files}) == total
    year = ("2008-09", "2010-11", "2012-13", "2014-15")[rd - 1]
    if sample == "Extended":
        view = ll.Wave(year, "2014-15-EXT", tz)
    else:
        view = tz[year]
    inventory = view.sources.files().set_index("file").checksum.to_dict()
    if sample != "Extended":
        # Data/NPS-R4/npsy4.ea.offset.dta (added by GH #2290) is cluster-keyed
        # (419 EA offset rows, no y4_hhid) and sits outside the 23 household-keyed
        # WB 2862 interview members tracked in examples/tanzania_nps/members.tsv.
        cluster_only = {"Data/NPS-R4/npsy4.ea.offset.dta"} if rd == 4 else set()
        assert {r["file"] for r in files} == (
            {path for path in inventory if path.startswith(f"Data/NPS-R{rd}/")}
            - cluster_only
        )
    for member, evidence in zip(files, report, strict=True):
        assert member["wave"] == evidence["wave"] == year
        assert int(member["round"]) == int(evidence["round"]) == rd
        assert evidence["sample"] == sample
        assert member["section"] == evidence["section"]
        assert inventory[member["file"]] == member["checksum"]
        assert int(member["rows"]) == int(evidence["raw_rows"])
        assert int(evidence["complete"]) + int(evidence["incomplete"]) == int(member["rows"])
        assert (int(evidence["distinct_keys"]) + int(evidence["excess_above_first"])
                == int(evidence["complete"]))


def test_round_and_release_must_agree():
    for rd in (True, 0, 5, "2"):
        with pytest.raises(ValueError):
            source(rd, "3A")
    with pytest.raises(ValueError, match="Original"):
        source(3, "3a", sample="Refresh")
    with pytest.raises(ValueError, match="member"):
        source(4, "hh_geo")


def test_interview_counts_respect_source_grain_and_do_not_multiply_splits():
    cover = pd.DataFrame({"round": [1, 1, 2], "r_hhid": ["001", "001", "002"]})
    native = pd.DataFrame({
        "hhid": ["001", "001", "001", "002", "003", ""],
        "plotnum": ["01", "01", "1", "2", None, "3"],
    }, index=[7, 7, 8, 8, 9, 9])
    assert interview_counts(1, native, cover, keys=["plotnum"]) == {
        "raw_rows": 6, "complete": 4, "distinct_keys": 3, "excess_above_first": 1,
        "incomplete": 2, "complete_homes": 2, "complete_homes_matching_upd": 1,
        "complete_matching_upd": 3, "excess_tracking_line_joins": 3,
    }


def test_round4_is_not_a_single_population():
    cover = pd.DataFrame({"round": [4, 4, 4, 3], "r_hhid": ["a", "a", "b", "a"],
                          "ha_07_1": [1, 1, 2, None]})
    native = pd.DataFrame({"y4_hhid": ["a", "a", "b"]})
    with pytest.raises(ValueError, match="sample"):
        interview_counts(4, native, cover)
    assert interview_counts(4, native, cover, sample="Refresh")["complete_matching_upd"] == 1
    native.attrs["nps"] = {"round": 4, "study": 3455, "section": "3a", "sample": "Extended"}
    result = interview_counts(4, native, cover)
    assert result["complete_matching_upd"] == result["excess_tracking_line_joins"] == 2
    with pytest.raises(ValueError, match="sample"):
        interview_counts(4, native, cover, sample="Refresh")
    with pytest.raises(ValueError, match="study"):
        interview_counts(4, native.assign(study=2862), cover)
    derived = native.assign(sample="Extended", study=3455, round=4)
    derived.attrs.clear()
    assert interview_counts(4, derived, cover) == result
    for name, value in (("sample", "Refresh"), ("study", 2862), ("round", 3), ("sample", None)):
        mixed = derived.copy()
        mixed.loc[1, name] = value
        with pytest.raises(ValueError, match="sample"):
            interview_counts(4, mixed, cover)
    cover.loc[1, "ha_07_1"] = 2
    with pytest.raises(ValueError, match="sample"):
        interview_counts(4, native, cover)
    with pytest.raises(ValueError, match="round"):
        interview_counts(3, native, cover)


def test_short_rains_reuse_long_roster_keep_zeros_and_do_not_guess_shares():
    first = pd.DataFrame({"hhid": ["001", "001"], "plotnum": ["1", "0"],
                          "s2aq4": [8, 0], "area": [9, 4]})
    extra = pd.DataFrame({"hhid": ["001"], "plotnum": ["01"], "s2bq9": [2], "area": [0]})
    crops = pd.DataFrame({
        "hhid": ["001"] * 12,
        "plotnum": ["1", "1", "01", "01", "1", "1", "1", "1", "0", "", "3", "01"],
        "zaocode": [3] * 11 + [None], "s4bq1": [1] * 10 + [2, 2],
        "s4bq3": [1, 2, 2, 2, 2, 1, 2, None, 1, 1, 1, 1],
        "s4bq4": [None, 1, 2, 3, 0.25, 1, None, 1, None, None, None, None],
        "s4bq8": [0] + [None] * 11, "s4bq15": [4] * 10 + [None, 0], "s4bq16": [5] * 12,
    }, index=[1] * 12)
    result = crop_areas(1, crops, first, section="4B", plots_2b=extra)
    pd.testing.assert_frame_equal(result[crops.columns], crops.reset_index(drop=True))
    assert result.source_row.tolist() == list(range(len(crops)))
    assert result.roster_section.iloc[:4].tolist() == ["2A", "2A", "2B", "2B"]
    assert result.planted_acres.iloc[:4].tolist() == [8, 2, 1, 1.5]
    assert result.planted_acres.iloc[4:].isna().all()
    assert result.planted_ha.iloc[0] == pytest.approx(8 * 0.40468564224)
    assert result.gps_plot_acres.iloc[2] == result.harvested_acres.iloc[0] == 0
    assert pd.isna(result.harvest_kg.iloc[10]) and result.harvest_kg.iloc[11] == 0
    with pytest.raises(ValueError, match="both"):
        crop_areas(1, crops, first, section="4b")
    with pytest.raises(ValueError, match="more than once"):
        crop_areas(1, crops, first, section="4b", plots_2b=extra.assign(plotnum="1"))


def test_mixed_surveys_or_sections_rejected_before_attaching_area():
    plots, crops = pd.DataFrame(), pd.DataFrame()
    plots.attrs["nps"] = {"round": 4, "section": "2a", "study": 3455, "sample": "Extended"}
    crops.attrs["nps"] = {"round": 4, "section": "4a", "study": 2862, "sample": "Refresh"}
    with pytest.raises(ValueError, match="samples"):
        crop_areas(4, crops, plots, section="4a")
    with pytest.raises(ValueError, match="every input"):
        crop_areas(4, crops, pd.DataFrame(), section="4a")
    crops.attrs["nps"]["section"] = "4b"
    with pytest.raises(ValueError, match="samples"):
        extra = pd.DataFrame()
        extra.attrs["nps"] = {"round": 4, "section": "2b", "study": 2862, "sample": "Refresh"}
        crop_areas(4, crops, plots, section="4b", plots_2b=extra)
    with pytest.raises(ValueError, match="section"):
        crop_areas(4, crops, plots, section="4a")


def test_r1_family_keeps_repeated_slots_and_ambiguous_links():
    raw = {"hhid": ["a", "a", "b"], "plotnum": ["p", "p", None], "s3aq36": [1, 1, None]}
    for slot in range(1, 37):
        raw[f"s3aq61_id{slot}"] = [None] * 3
        raw[f"s3aq61_{slot}"] = [None] * 3
    raw.update(
        s3aq61_id1=[1, 2, None], s3aq61_1=[4, 7, 3],
        s3aq61_id2=[1, 99, None], s3aq61_2=[6, 99, None],
        s3aq61_id36=[8, None, None], s3aq61_36=[0, None, None],
    )
    plots = pd.DataFrame(raw, index=[7, 7, 1])
    roster = pd.DataFrame({
        "hhid": ["a", "a", "a", "a", "b"], "rosterid": [1, 2, 2, 99, None],
        "s1q2": [30, 9, 12, 15, 20], "s1q3": [1, 2, 1, 1, 2],
    })
    work = family_work(1, plots, roster, section="3A")
    assert len(work) == 3 * 36
    w = work.set_index(["source_row", "slot"])
    assert w.index.is_unique
    assert w.loc[(0, 1), "age"] == 30 and w.loc[(0, 2), "days"] == 6
    assert w.loc[(1, 1), "roster_matches"] == 2 and pd.isna(w.loc[(1, 1), "age"])
    assert w.loc[(1, 2), "worker_id"] == 99 and w.loc[(1, 2), "roster_matches"] == 0
    assert w.loc[(1, 2), "days"] == 99 and pd.isna(w.loc[(1, 2), "sex_code"])
    assert w.loc[(1, 2), "reported_99_days"]
    assert pd.isna(w.loc[(2, 2), "reported_99_days"]) and not w.loc[(0, 2), "reported_99_days"]
    assert w.loc[(2, 1), "days"] == 3 and pd.isna(w.loc[(2, 1), "age"])
    assert w.loc[(0, 36), "task"] == "harvest" and w.loc[(0, 36), "days"] == 0
    assert w.loc[(0, 36), "roster_matches"] == 0
    with pytest.raises(ValueError, match="numeric worker"):
        family_work(1, plots.assign(s3aq61_id1="01"), roster, section="3a")


def test_r1_hire_disagreements_and_unknown_sex():
    raw = {"hhid": ["a", "b", "c"], "plotnum": [1, 1, 1],
           "s3bq36": [1, 1, None], "s3bq62": [1, 2, None]}
    for j in range(1, 10):
        raw[f"s3bq63_{j}"] = [None, 0, None]
    raw.update(s3bq63_1=[None, 4, None], s3bq63_2=[None, 2, None],
               s3bq63_3=[1000, 900, None], s3bq63_8=[None, 0, 6])
    work = hired_work(1, pd.DataFrame(raw, index=[5, 1, 5]), section="3b")
    assert len(work) == 9 and "women_days" not in work and "child_days" not in work
    w = work.set_index(["source_row", "task"])
    assert w.index.is_unique
    assert pd.isna(w.loc[(0, "prepare_plant"), "r1_first_days"])
    assert w.loc[(0, "prepare_plant"), "wage_tsh"] == 1000
    assert w.loc[(1, "prepare_plant"), "hire_code"] == 2
    assert w.loc[(1, "prepare_plant"), "r1_first_days"] == 4
    assert pd.isna(w.loc[(2, "harvest"), "hire_code"])
    assert w.loc[(2, "harvest"), "r1_second_days"] == 6


@pytest.mark.parametrize("r,starts,hire,expected", [
    (2, [1, 13, 37, 25], [1, 2, 21, 3, 4, 5, 51, 6, 61, 62, 63, 64, 7, 8, 81, 9], [62, 61, 63, 64]),
    (3, [1, 7, 13, 19], range(1, 17), [9, 10, 11, 12]),
    (4, [1, 7, 13], [*range(1, 9), 13, 14, 15, 16], [13, 14, 15, 16]),
])
def test_later_rounds_use_native_task_order_and_keep_hours_separate(r, starts, hire, expected):
    hh = f"y{r}_hhid"
    q = 70 if r == 2 else 72
    stem = "ag1a_0" if r == 2 else "ag01_0"
    roster = pd.DataFrame({hh: ["a"], f"indidy{r}": [1], stem+"2": [27], stem+"3": [2]})
    raw = {hh: "a", "plotnum": 1, "occ": 3, f"ag3b_{q-32}": 1, f"ag3b_{q+1}": 1}
    for first in starts:
        for j in range(first, first + 6):
            raw[f"ag3b_{q}_id{j}"] = 1
            raw[f"ag3b_{q}_{j}"] = j
    for j in hire:
        raw[f"ag3b_{q+2}_{j}"] = j
    if r >= 3:
        for j in range(25, 29):
            raw[f"ag3b_72_{j}"] = j - 20
    plots = pd.DataFrame([raw])
    if r == 4:
        with pytest.raises(ValueError, match="every input"):
            family_work(r, plots, roster, section="3B")
        plots.attrs["nps"] = {"round": 4, "section": "3b", "study": 3455, "sample": "Extended"}
        roster.attrs["nps"] = {"round": 4, "section": "1", "study": 2862, "sample": "Refresh"}
        with pytest.raises(ValueError, match="samples"):
            family_work(r, plots, roster, section="3B")
        roster.attrs["nps"].update(study=3455, sample="Extended")
    family = family_work(r, plots, roster, section="3B")
    assert len(family) == len(starts) * 6
    assert family.slot.tolist()[::6] == starts
    assert family.days.tolist() == family.slot.tolist()
    assert family.sex_code.eq(2).all() and family.occ.eq(3).all()
    if r >= 3:
        assert family.typical_hours_per_day.iloc[-1] == 8
    paid = hired_work(r, plots, section="3B")
    assert len(paid) == len(starts)
    if r == 4:
        cover = pd.DataFrame({"round": [4, 4], "r_hhid": ["a", "b"], "ha_07_1": [1, 2]})
        for frame in (family, paid):
            assert frame.attrs["nps"] == plots.attrs["nps"]
            assert interview_counts(4, frame, cover)["complete_matching_upd"] == len(frame)
    assert paid.loc[2, ["women_days", "men_days", "child_days", "wage_tsh"]].tolist() == expected
    with pytest.raises(ValueError):
        hired_work(r, plots, section="4B")


def test_all_blank_slots_keep_the_plot_and_match_no_one():
    raw = {"hhid": "a", "plotnum": "p", "s3aq36": 2}
    for slot in range(1, 37):
        raw[f"s3aq61_id{slot}"] = raw[f"s3aq61_{slot}"] = None
    roster = pd.DataFrame([{"hhid": "a", "rosterid": 1, "s1q2": 30, "s1q3": 1}])
    work = family_work(1, pd.DataFrame([raw]), roster, section="3A")
    assert len(work) == 36 and work.roster_matches.eq(0).all()
    assert work[["worker_id", "days", "age", "sex_code"]].isna().all().all()


@pytest.mark.requires_s3
@pytest.mark.parametrize("rd,study,sample,total", SAMPLES)
def test_reproduce_both_seasons_from_the_native_release(rd, study, sample, total):
    """Rebuild the season counts, check interview links and access input blocks."""
    report = {r["section"]: r for r in _rows("coverage", study)}
    cover = ll.Country("Tanzania")["2008-09"].sources.read(
        "Data/upd4_hh_a.dta", columns=["round", "r_hhid", "ha_07_1"],
        checksum="dd8133164050755f4e2e33d37f08daa3",
    )

    def read(section):
        table = source(rd, section, sample=sample)
        expected = report[section]
        keys = expected["candidate_key"].split()
        actual = interview_counts(rd, table, cover, keys=keys[1:])
        assert actual == {name: int(expected[name]) for name in actual}
        return table

    assert len(report) == total
    if study in {1050, 2252, 2862}:
        filters = read("hh_filters")
        assert filters.shape == {1050: (3924, 9), 2252: (5010, 13), 2862: (3352, 13)}[study]
        key = f"y{rd}_hhid"
        assert filters[key].is_unique
        assert set(filters[key]) == set(read("hh_cover")[key])
    roster, base = read("1"), read("2a")
    if rd == 4:
        # An affirmative GPS gate does not guarantee a recorded measurement.
        plots = base.loc[base.plotnum.ne("") & base.plotnum.notna()]
        yes = plots.ag2a_07.eq(1)
        measured = plots.ag2a_09.notna()
        assert (len(plots), yes.sum(), measured.sum()) == {
            "Refresh": (4275, 2920, 2919), "Extended": (1359, 894, 893),
        }[sample]
        assert (yes & ~measured).sum() == 1 and not (~yes & measured).any()
    seasons = _rows("seasons", study)
    assert [r["season"] for r in seasons] == ["long", "short"]
    for suffix, counts in zip("ab", seasons, strict=True):
        assert counts["sample"] == sample and int(counts["round"]) == rd
        expected = {k: int(v) for k, v in counts.items() if k not in ("sample", "season")}
        plots, crops, sales = (read(section + suffix) for section in "345")
        assert len(plots) == expected["sec3_raw"]
        assert len(crops) == expected["sec4_raw"]
        hh = report["3" + suffix]["candidate_key"].split()[0]
        # The native reader retains empty Stata strings. dropna() alone
        # counts household placeholders as plots in rounds 3 and 4.
        keyed = plots[plots[[hh, "plotnum"]].replace("", pd.NA).notna().all(axis=1)]
        assert len(keyed) == expected["complete_plots"]
        assert keyed[hh].nunique() == expected["plot_households"]
        family = family_work(rd, plots, roster, section="3" + suffix)
        pair = (family.source_row.isin(keyed.index) & family.worker_id.notna()
                & family.days.notna())
        linked = pair & family.roster_matches.eq(1) & family.age.notna() & family.sex_code.isin([1, 2])
        assert pair.sum() == expected["family_id_day_pairs"]
        assert linked.sum() == expected["linked_age_sex"]
        # #2113. A recorded worker can lack an Agriculture Section 1 row.
        # Count slots and those with days before the R1 day-99 decision.
        listed = family.worker_id.notna() & family.source_row.isin(keyed.index)
        if rd in (1, 2):
            listed &= family.worker_id.ne(99)
        unmatched = family[listed & family.roster_matches.eq(0)]
        assert unmatched[["age", "sex_code"]].isna().all().all()
        assert (len(unmatched), unmatched.days.count()) == {
            (76, "a"): (46, 46), (76, "b"): (10, 10),
            (1050, "a"): (20, 19), (1050, "b"): (26, 11),
            (2252, "a"): (8, 8), (2252, "b"): (0, 0),
            (2862, "a"): (25, 6), (2862, "b"): (3, 0),
            (3455, "a"): (1, 1), (3455, "b"): (0, 0),
        }[study, suffix]

        hired = hired_work(rd, plots, section="3" + suffix)
        hired = hired[hired.source_row.isin(keyed.index)]
        assert hired.loc[hired.cultivated_code.eq(1), "source_row"].nunique() == expected["cultivated"]
        if rd == 1:
            # #2106. Keep the six answers in file order without guessing sex.
            positions = ["r1_first_days", "r1_second_days"]
            observed = hired.groupby("task")[positions].count()
            assert observed.loc[["prepare_plant", "weed", "harvest"]].values.tolist() == (
                [[1300, 1301], [1299, 1299], [1301, 1300]] if suffix == "a" else [[382, 382]] * 3)
        yes = hired[hired.hire_code.eq(1)]
        days = yes.filter(regex="_days$")
        assert yes.source_row.nunique() == expected["hire_yes"]
        assert yes.loc[days.notna().any(axis=1), "source_row"].nunique() == expected["yes_with_days"]
        assert yes.loc[days.gt(0).any(axis=1), "source_row"].nunique() == expected["yes_positive_days"]
        assert yes.loc[yes.wage_tsh.gt(0), "source_row"].nunique() == expected["yes_positive_wages"]

        areas = crop_areas(rd, crops, base, section="4" + suffix,
                           plots_2b=read("2b") if suffix == "b" else None)
        assert len(areas) == len(crops)
        if rd == 4:
            for frame, keys in ((areas, ["plotnum", "zaocode"]), (family, ["plotnum"]),
                                (hired, ["plotnum"])):
                assert frame.attrs["nps"]["study"] == study
                assert frame.attrs["nps"]["sample"] == sample
                linked = interview_counts(rd, frame, cover, keys=keys)
                assert linked["complete_matching_upd"] == linked["complete"] > 0
        keyed = areas[areas.complete_crop_key]
        assert len(keyed) == expected["complete_plot_crop_rows"]
        assert keyed.planted_acres.count() == expected["computed_planted_areas"]
        assert keyed.harvest_kg.count() == expected["harvest_kg_reported"]
        assert keyed.harvest_value_tsh.count() == expected["harvest_value_reported"]
        assert len(sales[[hh, "zaocode"]].replace("", pd.NA).dropna()) == expected["sales_rows"]

        # Purchase values, use amounts and household receipts stay at their own grains.
        plot_fields, seed_fields = {
            1: ("37 38 39 40 41 43 45 46 49 51_amount 51_measure 52", "19 20"),
            2: ("39 40 41 42 43 45 47 49 52 54 56 58 60_1 60_2 61", "19 20 21"),
            3: ("41 42 43 44 45 47 49 51 54 56 58 60 62_1 62_2 63", "10_1 10_2 11 12"),
            4: ("41 42 43 44 45 47 49 51 54 56 58 59a 60 62_1 62_2 63 65a 65b_1 65b_2 65c",
                "10_1 10_2 10a_1 10a_2 10c_1 10c_2 12 13a"),
        }[rd]
        for table, section, fields in [(plots, 3, plot_fields), (crops, 4, seed_fields),
                                       (sales, 5, "1 2 3" if rd == 1 else "01 02 03")]:
            prefix = f"s{section}{suffix}q" if rd == 1 else f"ag{section}{suffix}_"
            assert {prefix + q for q in fields.split()} <= set(table.columns)
        if rd == 4:
            assert {f"ag3{suffix}_{n}" for n in ("22", "23", "24", "08_3", "09_3")} <= set(plots)
            assert f"ag6{suffix}_09" in read("6" + suffix)
            assert f"ag7{suffix}_04" in read("7" + suffix)
