"""Original Tanzania NPS form questions, using invented responses throughout."""

import pandas as pd
import pytest

from lsms_library import datetime_parse, missing_codes
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots


R1, R2, R3, REFRESH, EXTENDED = plots.SOURCES


@pytest.mark.parametrize("source", [REFRESH, EXTENDED], ids=["Refresh", "Extended"])
def test_short_plot_membership_and_year_use_different_questions(source):
    """GH #2107. An unused plot can still contribute to the household's answer."""

    def section(member, keys, **answers):
        frame = pd.DataFrame(keys, columns=[source.household_key, source.plot_key])
        return frame.reindex(columns=plots._columns(source, member)).assign(**answers)

    shared = [("conflict", "cultivated"), ("conflict", "unused")]
    additions = [("skip", "new"), ("only_3b", "new"), ("silent", "new")]
    a2 = section(source.sec2a, shared)
    b2 = section(source.sec2b, additions)
    a3 = section(source.sec3a, shared, ag3a_75=[1, 2])
    b3 = section(source.sec3b, shared + additions,
                 ag3b_01b=[1, 1, 2, 2, 2], ag3b_40=[1, 2, 2, 1, 1],
                 ag3b_75=[1, 1, 1, 2, 2], ag3b_76=[None, None, None, 2, None])
    original = b3.copy()
    assert (source.listed, source.cultivated) == ("ag3b_01b", "ag3b_40")
    assert {"ag3b_75", "ag3b_76"}.isdisjoint(plots._columns(source, source.sec3b))
    screen = pd.DataFrame({source.household_key: ["conflict", "skip"], "ag2a_11": [1, 1]})
    places = [screen, a3, b3]
    answers = [(member, var, frame[source.household_key], frame[var])
               for (member, var), frame in zip(plots.year_members(source), places, strict=True)]
    years = plots.season_years(source, answers)
    cover = {household for household, _ in shared + additions}
    frame, _ = plots.round_plot_features(source, a2, b2, a3, b3, cover, plots.plot_codes())
    dated, report = plots.add_season_year(frame, years)
    short = dated.xs("short rains", level="season")["season_year"].droplevel("t")

    assert set(short.index) == {shared[0], *additions}
    assert pd.isna(short.loc[shared[0]])  # disagreement on the unused 3A plot
    assert short.loc[additions[0]] == 2013  # Q75 skipped Q76 but the filter was answered
    assert short.loc[additions[1]] == 2014  # form year for Q76 code 2 in both samples
    assert pd.isna(short.loc[additions[2]])
    assert (report["rows_conflict"], report["rows_no_answer"]) == (1, 1)
    assert dated.xs("long rains", level="season")["season_year"].isna().all()
    pd.testing.assert_frame_equal(b3, original)


def test_conflict_inputs_keep_repeated_answers_in_their_own_release(monkeypatch):
    """GH #2107. Only one of two independent interviews has conflicting codes."""
    import lsms_library.country as country

    monkeypatch.setattr(country, "Country", lambda *args, **kwargs: {REFRESH.wave: None})
    monkeypatch.setattr(country, "Wave", lambda *args: None)
    screen, a, b = plots.year_members(REFRESH)
    responses = {screen[0]: [1], a[0]: [1, 1], b[0]: [None, 2]}

    def read(wave, member, columns):
        codes = responses.get(member, [2])  # unanimous in Extended
        return pd.DataFrame({columns[0]: "same_token", columns[1]: codes})

    monkeypatch.setattr(plots, "_read", read)
    inputs = plots.inputs_season_year_conflict(REFRESH.wave)
    assert len(inputs) == 4
    for member, variable in (screen, a, b):
        rows = inputs.loc[inputs["member"] == f"2862/{member.name}"]
        assert rows[variable].tolist() == [v for v in responses[member] if v is not None]
        assert rows.drop(columns=["member", variable]).isna().all().all()


@pytest.mark.parametrize("source", [R3, REFRESH, EXTENDED], ids=["R3", "Refresh", "Extended"])
@pytest.mark.parametrize("section", ["6A", "6B"])
def test_perennial_end_month_is_independent_of_year(source, section, monkeypatch):
    """GH #2119. Production periods can have just one usable component."""
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    prefix = f"ag{section.lower()}_"
    member = crops.members(source)[section]
    spec = crops._round_columns(source.round)[section]
    needed = crops._round_columns_needed(source, section, spec)
    assert spec.month == prefix + "07_4"
    assert set(needed).isdisjoint(prefix + q for q in ("03", "07_1", "07_2", "07_3"))
    raw = pd.DataFrame({
        source.household_key: "trees", source.plot_key: range(5), "zaocode": 1,
        prefix + "03": [9999, 2001, None, 2002, 2003], prefix + "05": 1,
        prefix + "07_1": [9999, 2009, 2010, 9999, 2008], prefix + "07_2": [99, 4, 6, 8, 99],
        prefix + "07_3": [9999, 2010, 9999, None, 9999], prefix + "07_4": [7, 99, None, 12, 99],
        prefix + "09": [1, 2, 0, 3, 0],
    })
    original = raw.copy()
    decoded, _, _ = missing_codes.decode(raw, "Tanzania", f"{source.folder}/Data/{member.path}")
    pd.testing.assert_frame_equal(decoded, original)
    rows, _ = crops.key_records(raw, source, {"trees"})
    result, report = crops.harvest_rows(rows, section, spec, source.wave, member.name)
    expected = pd.Series([7, None, None, 12, None], dtype="Int64", name="harvest_month")
    pd.testing.assert_series_equal(result["harvest_month"], expected)
    assert report["month_masked"] == {"99": 2}
    assert report["month_masked_with_kg"] == 1
    pd.testing.assert_series_equal(
        result["Quantity"], pd.Series([1, 2, 0, 3, 0], name="Quantity", dtype="Float64"))
    assert crops.SEASON[section] == "annual"
    audit, = datetime_parse.datetime_reports("Tanzania", "crop_production")
    assert (audit["kind"], audit["column"], audit["parsed"], audit["missing"]) == (
        "month", prefix + "07_4", 2, 3)
    pd.testing.assert_frame_equal(raw, original)


def test_round_two_quantities_keep_literal_9999(monkeypatch):
    """GH #2119. A year screen cannot be applied to harvest and sale amounts."""
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    specs = crops._round_columns(R2.round)
    members = crops.members(R2)
    keys = {"i": ["trees"], "_code": [1], "_corrected": [False]}
    trees = pd.DataFrame(keys).assign(plot_id="plot", ag6b_08=9999, ag6b_07_4=0, ag6b_05=2)
    sales = pd.DataFrame(keys).assign(ag7b_03=9999, ag7b_04=1)
    harvest, _ = crops.harvest_rows(trees, "6B", specs["6B"], R2.wave, members["6B"].name)
    sale = crops.sale_records(sales, "7B", specs["7B"], members["7B"].name)
    rows, _ = crops.assemble(R2.wave, [harvest], [sale], {})
    expected = pd.array([9999], dtype="Float64")
    for column in ("Quantity", "Quantity_sold"):
        pd.testing.assert_extension_array_equal(rows[column].array, expected)
    assert rows["harvest_month"].isna().all()


@pytest.mark.parametrize("source", [R3, REFRESH, EXTENDED], ids=["R3", "Refresh", "Extended"])
@pytest.mark.parametrize("section", ["3A", "3B"])
def test_fallow_uses_current_use_and_preserves_the_history(source, section):
    """GH #2120. Neither the spell nor the valuation determines current use."""
    member, detail = ((source.sec3a, source.detail3a) if section == "3A"
                      else (source.sec3b, source.detail3b))
    prefix = f"ag{section.lower()}_"
    history = [prefix + q for q in ("22", "23", "24")]
    assert set(plots._columns(source, member)).isdisjoint(history)
    raw = pd.DataFrame({
        prefix + "03": [1, 4, None, 4, 5],
        history[0]: [None, 0, 98, None, 2009],
        history[1]: [3, 2, None, 0, 1],
        history[2]: [100, 100, 100, None, 0],
    }).reindex(columns=[*(var for _, var in detail), *history])
    original = raw.copy()
    decoded, _, _ = missing_codes.decode(raw, "Tanzania", f"{source.folder}/Data/{member.path}")
    result = plots.plot_attributes(decoded, detail, source.coding, plots.plot_codes())
    expected = pd.Series([False, True, None, True, False], dtype="boolean", name="Fallow")
    pd.testing.assert_series_equal(result["Fallow"], expected)
    pd.testing.assert_frame_equal(decoded, original)
    pd.testing.assert_frame_equal(raw, original)


@pytest.mark.parametrize("source,prefix,start",
                         [(R1, "s3aq", 19), (R2, "ag3a_", 21)], ids=["R1", "R2"])
def test_earlier_fallow_block_ends_before_tenure(source, prefix, start):
    """GH #2120. Applying the R3 question numbers here would lose tenure."""
    year, spell, value, tenure = [prefix + str(n) for n in range(start, start + 4)]
    columns = plots._columns(source, source.sec3a)
    assert {year, spell, value}.isdisjoint(columns)
    assert tenure in columns
    raw = pd.DataFrame({year: [None, 0], spell: [1, None], value: [2, 1], tenure: [1, 2]})
    rows = raw.reindex(columns=columns)
    result = plots.plot_attributes(rows, source.detail3a, source.coding, plots.plot_codes())
    expected = pd.Series([True, False], dtype="boolean", name="Owned")
    pd.testing.assert_series_equal(result["Owned"], expected)
