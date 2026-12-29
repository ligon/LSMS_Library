"""Read the original Tanzania National Panel Survey agriculture questionnaires.

Run with python -m examples.tanzania_nps_agriculture from the checkout.
The demonstration prints counts. Functions return data for local analysis.
See examples/tanzania_nps/README.md for the instruments and field definitions.
"""

import csv
from pathlib import Path

import pandas as pd

import lsms_library as ll
from lsms_library.countries.Tanzania._.tanzania_geovariables import _plot_key, _text_key


_DIRECTORY = Path(__file__).with_name("tanzania_nps")
_INTERVIEWS = {
    1: ("2008-09", "hhid", 76),
    2: ("2010-11", "y2_hhid", 1050),
    3: ("2012-13", "y3_hhid", 2252),
    4: ("2014-15", "y4_hhid", 2862),  # Refresh only
}


def _survey(round_number):
    if type(round_number) is not int or round_number not in _INTERVIEWS:
        raise ValueError("Choose an original NPS round (1, 2, 3 or 4)")
    return _INTERVIEWS[round_number]


def _study(round_number, sample):
    _, _, study = _survey(round_number)
    if round_number == 4 and sample == "Extended":
        return 3455
    if sample != ("Refresh" if round_number == 4 else "Original"):
        raise ValueError("Use Original for rounds 1–3 or Refresh or Extended for round 4")
    return study


def source(round_number, section, *, sample=None, columns=None):
    """Read one original member at native grain, including blanks and repeats.

    Select by round and section (e.g. "1", "3A", "4B", "hh_cover").
    All four logical waves share Data/. The directory and release matter as
    much as the basename. The manifest pins the acquired bytes independently
    of subsequent changes to a DVC pointer. Round 4 defaults to WB2862
    Refresh. Pass sample="Extended" for the separate WB3455 release.
    """
    wave, _, _ = _survey(round_number)
    if sample is None:
        sample = "Refresh" if round_number == 4 else "Original"
    study = _study(round_number, sample)
    with (_DIRECTORY / "members.tsv").open(encoding="utf-8", newline="") as stream:
        found = [row for row in csv.DictReader(stream, delimiter="\t")
                 if int(row["study"]) == study and row["section"] == str(section).lower()]
    if len(found) != 1:
        raise ValueError(f"Expected one member for NPS round {round_number}, section {section!r}")
    entry = found[0]
    country = ll.Country("Tanzania")
    if study == 3455:
        # One native source view only. Do not register a seventh wave.
        survey = ll.Wave(wave, "2014-15-EXT", country)
        directory = Path("Data", "TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11")
    else:
        survey = country[wave]
        directory = Path("Data", f"NPS-R{round_number}")
    if (entry["wave"] != wave or int(entry["round"]) != round_number
            or Path(entry["file"]).parent != directory):
        raise ValueError("Source manifest disagrees with the survey round")
    native = survey.sources.read(entry["file"], columns=columns, checksum=entry["checksum"])
    native.attrs["nps"] = {
        "round": round_number, "section": entry["section"], "study": study,
        "sample": sample, "file": entry["file"], "checksum": entry["checksum"],
    }
    return native


def _frame_study(round_number, frame, sample=None):
    """Require unambiguous membership even if a pandas operation lost attrs."""
    tag = frame.attrs.get("nps", {})
    if tag and tag["round"] != round_number:
        raise ValueError("Unexpected survey round")
    if sample is None:
        sample = tag.get("sample")
    if sample is None and "sample" in frame and len(frame):
        sample = frame["sample"].iloc[0]
    if sample is None and round_number != 4:
        sample = "Original"
    if not isinstance(sample, str):
        raise ValueError("Specify sample for untagged round 4 records")
    study = _study(round_number, sample)
    for name, expected in (("round", round_number), ("study", study), ("sample", sample)):
        if (tag.get(name, expected) != expected or
                (name in frame and not frame[name].eq(expected).fillna(False).all())):
            raise ValueError("Mixed or conflicting NPS round, study or sample")
    return study


def _check_sources(round_number, *sources):
    """Catch an accidental cross-season or cross-release join of example inputs."""
    studies = set()
    for section, frame in sources:
        tag = frame.attrs.get("nps")
        if tag and tag["section"] != section.lower():
            raise ValueError("Unexpected survey section")
        if not tag and (round_number == 4 or any(f.attrs.get("nps") for _, f in sources)):
            raise ValueError("Use source() for every input so release membership can be checked")
        studies.add(_frame_study(round_number, frame))
    if len(studies) > 1:
        raise ValueError("Cannot combine records from different NPS samples")


def _identify(rows, frame):
    tag = frame.attrs.get("nps")
    if tag:
        rows["study"] = tag["study"]
        rows["sample"] = tag["sample"]


def _derived(result, primary):
    # A merge can discard attrs. Preserve the release and primary section,
    # without presenting the primary file checksum as one for the result.
    tag = primary.attrs.get("nps")
    if tag:
        result.attrs["nps"] = {k: tag[k] for k in ("round", "study", "sample", "section")}
    return result


def _complete(frame, keys):
    valid = frame[keys[0]].map(_text_key)
    for name in keys[1:]:
        valid &= frame[name].map(_plot_key)
    return valid


def interview_counts(round_number, native, cover, *, keys=(), sample=None):
    """Compare one source to the UPD cover without expanding split households.

    Supply the UPD's original numeric codes. The first key is always the
    interview household. Extra keys define the candidate grain, e.g.
    ("plotnum", "zaocode"). Counts use all complete rows, including repeats.
    For round 4 without a sample column or source tag, specify sample explicitly.
    """
    _, household, _ = _survey(round_number)
    study = _frame_study(round_number, native, sample)
    cols = [household, *keys]
    complete = native.loc[_complete(native, cols), cols]
    current = cover.loc[cover["round"].eq(round_number)]
    if current.empty or not current["r_hhid"].map(_text_key).all():
        raise ValueError("Missing or malformed UPD household cover for this round")
    if round_number == 4:
        flag = current["ha_07_1"]
        if (not flag.isin([1, 2]).all()
                or current.groupby("r_hhid")["ha_07_1"].nunique().gt(1).any()):
            raise ValueError("Unknown or conflicting UPD sample membership")
        current = current[flag.eq(1 if study == 3455 else 2)]
        if current.empty:
            raise ValueError("Missing requested Round 4 sample")
    lines = current["r_hhid"].value_counts()
    multiplicity = complete[household].map(lines).fillna(0)
    distinct = len(complete.drop_duplicates())
    return {
        "raw_rows": len(native),
        "complete": len(complete),
        "distinct_keys": distinct,
        "excess_above_first": len(complete) - distinct,
        "incomplete": len(native) - len(complete),
        "complete_homes": complete[household].nunique(),
        "complete_homes_matching_upd": complete.loc[multiplicity.gt(0), household].nunique(),
        "complete_matching_upd": int(multiplicity.gt(0).sum()),
        "excess_tracking_line_joins": int(multiplicity.sub(1).clip(lower=0).sum()),
    }


def _field(round_number, section, question):
    return (f"s{section}q{question}" if round_number == 1
            else f"ag{section}_{question:02d}")


def _plot_roster(round_number, section, frame):
    """Use the two area fields independently. Never use coordinates."""
    _, household, _ = _survey(round_number)
    long = section == "2a"
    reported = _field(round_number, section, 4 if long else (9 if round_number == 1 else 15))
    gps = "area" if round_number == 1 else _field(round_number, section, 9 if long else 20)
    keys = [household, "plotnum"]
    frame = frame.reset_index(drop=True)
    out = frame[keys].copy()
    out["roster_section"] = section.upper()
    out["roster_row"] = frame.index
    out["reported_plot_acres"] = frame[reported]
    out["gps_plot_acres"] = frame[gps]
    if round_number > 1:
        out["gps_measured_code"] = frame[_field(round_number, section, 7 if long else 18)]
        out["gps_reason_code"] = frame[_field(round_number, section, 8 if long else 19)]
    return out.loc[_complete(out, keys)]


def crop_areas(round_number, crops, plots_2a, *, section, plots_2b=None):
    """Attach reported area and estimate planted area for each section 4 line.

    Short rains can reuse plots from 2A and add plots in 2B. Preserve all
    section 4 rows, including unusable keys, occurrence numbers and repeats.
    Only the respondent's positive plot area and a consistent share enter
    planted area. Neither GPS nor actual harvested area is a fallback.
    """
    _, household, _ = _survey(round_number)
    section = section.lower()
    if section not in ("4a", "4b") or (section == "4b") != (plots_2b is not None):
        raise ValueError("Supply 2A for 4A, or both 2A and the additional 2B plots for 4B")
    inputs = [(section, crops), ("2a", plots_2a)]
    if section == "4b":
        inputs.append(("2b", plots_2b))
    _check_sources(round_number, *inputs)
    roster = _plot_roster(round_number, "2a", plots_2a)
    if section == "4b":
        extra = _plot_roster(round_number, "2b", plots_2b)
        roster = pd.concat([roster, extra], ignore_index=True)
    keys = [household, "plotnum"]
    if roster.duplicated(keys).any():
        raise ValueError("A plot occurs more than once in its survey roster")
    lines = crops.reset_index(drop=True)
    _identify(lines, crops)
    lines["source_row"] = lines.index
    lines["round"] = round_number
    lines["section"] = section.upper()
    out = lines.merge(roster, how="left", on=keys, validate="many_to_one", sort=False)
    out["complete_crop_key"] = _complete(out, [*keys, "zaocode"])

    # Whole plot (1) bypasses the fraction question. Only codes 1/2/3
    # following a "no" (2) signify one, two or three quarters.
    whole, portion, harvested, area, weight, value = {
        1: (3, 4, 1, 8, 15, 16),
        2: (1, 2, 6, 8, 15, 16),
        3: (1, 2, 19, 21, 28, 29),
        4: (1, 2, 19, 21, 28, 29),
    }[round_number]

    def answer(number):
        return out[_field(round_number, section, number)]

    gate, fraction = answer(whole), answer(portion)
    share = pd.Series(pd.NA, index=out.index, dtype="Float64")
    share.loc[gate.eq(1) & fraction.isna()] = 1.0
    partial = gate.eq(2) & fraction.isin([1, 2, 3])
    share.loc[partial] = fraction.loc[partial] / 4
    out["planted_share"] = share
    acres = out["reported_plot_acres"]
    out["planted_acres"] = share * acres.where(acres.gt(0) & out["complete_crop_key"])
    out["planted_ha"] = out["planted_acres"] * 0.40468564224
    out["harvest_code"] = answer(harvested)
    out["harvested_acres"] = answer(area)
    out["harvest_kg"] = answer(weight)
    out["harvest_value_tsh"] = answer(value)
    return _derived(out, crops)


# Section 3 task, first family slot, hired suffixes in output order, typical hours.
# R2 ridging puts men before women in the file. R4 combines maintenance tasks.
_LABOR_TASKS = {
    1: (
        ("prepare_plant", 1, (1, 2, 3), None),
        ("weed", 13, (4, 5, 6), None),
        ("harvest", 25, (7, 8, 9), None),
    ),
    2: (
        ("prepare_plant", 1, (1, 2, 21, 3), None),
        ("weed", 13, (4, 5, 51, 6), None),
        ("ridge_fertilize_other", 37, (62, 61, 63, 64), None),
        ("harvest", 25, (7, 8, 81, 9), None),
    ),
    3: (
        ("prepare_plant", 1, (1, 2, 3, 4), 25),
        ("weed", 7, (5, 6, 7, 8), 26),
        ("ridge_fertilize_other", 13, (9, 10, 11, 12), 27),
        ("harvest", 19, (13, 14, 15, 16), 28),
    ),
    4: (
        ("prepare_plant", 1, (1, 2, 3, 4), 25),
        ("weed_ridge_fertilize_other", 7, (5, 6, 7, 8), 26),
        ("harvest_thresh", 13, (13, 14, 15, 16), 28),
    ),
}


def _labor_rows(round_number, plots, section):
    section = section.upper()
    _, hh, _ = _survey(round_number)
    if section not in ("3A", "3B"):
        raise ValueError("Use NPS round 1–4 and section '3A' or '3B'")
    prefix = f"s{section.lower()}q" if round_number == 1 else f"ag{section.lower()}_"
    cultivated, family = {1: (36, 61), 2: (38, 70), 3: (40, 72), 4: (40, 72)}[round_number]
    _check_sources(round_number, (section, plots))
    keys = [hh, "plotnum"] + (["occ"] if "occ" in plots else [])
    rows = plots[keys].reset_index(drop=True)
    _identify(rows, plots)
    rows["source_row"] = rows.index
    rows["round"] = round_number
    rows["section"] = section
    rows["cultivated_code"] = plots[f"{prefix}{cultivated}"].array
    return rows, hh, prefix, family


def family_work(round_number, plots, roster, *, section):
    """One row per section 3 source row and family slot, including blanks.

    Supply native codes from section 3A or 3B and the same release's section 1.
    'source_row' counts from zero, 'slot' is the native suffix, and 'days'
    is the member's work on that task. Typical hours per day describe the
    whole task and repeat across slots. Only a unique roster match supplies
    age and sex. A repeated worker within a task keeps each reported slot.
    In round 1, 99 days deserves review (#2116). The flag leaves the report intact.
    """
    rows, hh, prefix, q = _labor_rows(round_number, plots, section)
    _check_sources(round_number, (section, plots), ("1", roster))
    blocks = []
    for task, first, _, hours in _LABOR_TASKS[round_number]:
        for slot in range(first, first + (12 if round_number == 1 else 6)):
            block = rows.assign(
                task=task, slot=slot,
                worker_id=plots[f"{prefix}{q}_id{slot}"].array,
                days=plots[f"{prefix}{q}_{slot}"].array,
            )
            if hours is not None:
                block["typical_hours_per_day"] = plots[f"{prefix}{q}_{hours}"].array
            blocks.append(block)
    work = pd.concat(blocks, ignore_index=True)
    # All four source questionnaires use numeric member IDs. A completely
    # blank block can have object dtype. Do not coerce a text ID like "01".
    if pd.api.types.infer_dtype(work["worker_id"]) not in {
        "integer", "floating", "mixed-integer-float", "empty",
    }:
        raise ValueError("Expected numeric worker IDs in section 3")
    work["worker_id"] = pd.to_numeric(work["worker_id"])
    if round_number == 1:
        work["reported_99_days"] = work["days"].eq(99).where(work["days"].notna()).astype("boolean")
    member = "rosterid" if round_number == 1 else f"indidy{round_number}"
    stem = {1: "s1q", 2: "ag1a_0", 3: "ag01_0", 4: "ag01_0"}[round_number]
    people = roster[[hh, member, stem + "2", stem + "3"]].copy()
    people.columns = [hh, "worker_id", "age", "sex_code"]
    key = [hh, "worker_id"]
    people = people.dropna(subset=key)
    # With no complete roster keys, map can return an empty non-boolean
    # Series. Keep the columns for the left join and every reported day.
    people = people.loc[people[hh].map(_text_key).astype(bool)]
    if round_number in (1, 2):  # 99 is a missing worker ID. Preserve the raw slot.
        people = people[people.worker_id.ne(99)]
    people["roster_matches"] = people.groupby(key, observed=True)["worker_id"].transform("size")
    people.loc[people.roster_matches.ne(1), ["age", "sex_code"]] = pd.NA
    work = work.merge(people.drop_duplicates(key), on=key, how="left", validate="many_to_one")
    work["roster_matches"] = work.roster_matches.fillna(0).astype("Int64")
    return _derived(work, plots)


def hired_work(round_number, plots, *, section):
    """One row per section 3 source row and task, including unanswered tasks.

    Read native codes. Hire responses (1 yes, 2 no), person-days and total
    task wages in TSh remain independent, even where they disagree. English
    and Kiswahili R1 day labels conflict (#2106), so retain the two fields
    in source order. The child category first appears in R2.
    """
    rows, _, prefix, q = _labor_rows(round_number, plots, section)
    rows["hire_code"] = plots[f"{prefix}{q + 1}"].array
    days = (["r1_first_days", "r1_second_days"] if round_number == 1
            else ["women_days", "men_days", "child_days"])
    blocks = []
    for task, _, suffixes, _ in _LABOR_TASKS[round_number]:
        block = rows.assign(task=task)
        for name, suffix in zip([*days, "wage_tsh"], suffixes, strict=True):
            block[name] = plots[f"{prefix}{q + 2}_{suffix}"].array
        blocks.append(block)
    return _derived(pd.concat(blocks, ignore_index=True), plots)


def main():
    """Print round and season counts from the original surveys."""
    cover = ll.Country("Tanzania")["2008-09"].sources.read(
        "Data/upd4_hh_a.dta", columns=["round", "r_hhid", "ha_07_1"],
        checksum="dd8133164050755f4e2e33d37f08daa3",
    )
    print("wave season crop_rows keyed_rows UPD_matches planted_area_known")
    for number, (wave, _, _) in _INTERVIEWS.items():
        base = source(number, "2a")
        for suffix, season in (("a", "long"), ("b", "short")):
            crops = source(number, "4" + suffix)
            counts = interview_counts(number, crops, cover, keys=("plotnum", "zaocode"))
            areas = crop_areas(number, crops, base, section="4" + suffix,
                               plots_2b=source(number, "2b") if suffix == "b" else None)
            print(wave, season, len(crops), counts["complete"],
                  counts["complete_matching_upd"], areas["planted_acres"].count())


if __name__ == "__main__":
    main()
