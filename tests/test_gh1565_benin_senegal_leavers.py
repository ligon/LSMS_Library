"""#1565. Continued membership, residence and household linkage are separate.

The held comparison builds expected people from native codes and the release's
own reason dictionary. Only the existing household rename map is shared.
"""
from __future__ import annotations

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import dependency_ratio, roster_to_characteristics
from tests._held_checks import private_held_check


OLD, NEW = "2018-19", "2021-22"
COUNTRIES = ["Benin", "Senegal"]
FLAGS = ["Departed", "DepartureReason"]


def _invented():
    # A blank status is normal for an arrival. Only an explicit Non admits
    # a person with an otherwise empty payload, even without a coded reason.
    rows = [
        ("stayer", "Oui", None, "F", 34, "Head", 12),
        ("arrival", None, None, "M", 9, None, 12),
        ("infant", " ", " ", "F", 0, None, 0),
        ("left", " Non ", "Reason A", None, None, None, None),
        ("uncoded", "NON", None, None, None, None, None),
        ("kin", "Non", "Reason B", None, None, "Child", None),
        ("stub", None, None, None, None, None, None),
    ]
    frame = pd.DataFrame(rows, columns=[
        "pid", "StillMember", "DepartureReason", "Sex", "Age", "Relationship", "MonthsSpent"])
    frame["Age"] = [[age, None, None, None] for age in frame["Age"]]
    return frame.assign(t=NEW, i="house", interview_date="2021-07-15").set_index(["t", "i", "pid"])


@pytest.mark.parametrize("country", COUNTRIES)
def test_wave_preserves_answers_without_promoting_empty_stubs(country):
    c = ll.Country(country)
    fields = c[NEW].resources["household_roster"]["df_main"]["myvars"]
    assert fields["StillMember"] == "s01q00aa"
    assert fields["DepartureReason"] == "s01q00b"
    scheme = c.resources["Data Scheme"]["household_roster"]
    assert scheme["DepartureReason"] == {"type": "str", "optional": True}
    assert "Departed" not in scheme  # already canonical
    r = c[NEW].formatting_functions["household_roster"](_invented()).reset_index()
    assert "StillMember" not in r
    assert r.pid.tolist() == ["stayer", "arrival", "infant", "left", "uncoded", "kin"]
    assert r.Departed.tolist() == [False, False, False, True, True, True]
    assert str(r.Departed.dtype) == "boolean" and str(r.DepartureReason.dtype) == "string"
    assert r.DepartureReason.fillna("-").tolist() == ["-", "-", "-", "Reason A", "-", "Reason B"]
    assert r.loc[r.Departed, "MonthsSpent"].isna().all()
    assert r.loc[~r.Departed, "MonthsSpent"].tolist() == [12, 12, 0]
    assert r.loc[r.pid == "kin", "Relationship"].item() == "Child"


@pytest.mark.parametrize("country", COUNTRIES)
@pytest.mark.parametrize("person,field,value,match", [
    ("arrival", "StillMember", "unexpected", "s01q00aa"),
    ("stayer", "DepartureReason", "misrouted", "s01q00b"),
    ("arrival", "DepartureReason", "misrouted", "s01q00b"),
    ("stub", "DepartureReason", "misrouted", "s01q00b"),
    ("left", "MonthsSpent", 0, "s01q12"),
    ("uncoded", "MonthsSpent", 12, "s01q12"),
    ("left", "ResidenceMissingCode", True, "s01q12"),
])
def test_contradictory_answers_are_refused(country, person, field, value, match):
    df = _invented()
    df["ResidenceMissingCode"] = False
    df.loc[(NEW, "house", person), field] = value
    with pytest.raises(ValueError, match=match) as error:
        ll.Country(country)[NEW].formatting_functions["household_roster"](df)
    if isinstance(value, str):
        assert value not in str(error.value)


def test_invented_mixed_waves_through_country_and_feature(monkeypatch):
    # Substitute only at the cache read. Exercise the real hooks, finalizer,
    # sample join, characteristics and cross-country assembly.
    def read(self, method_name, waves):
        assert self.name in COUNTRIES
        if method_name == "sample":
            return pd.DataFrame({"i": "house", "t": waves, "v": "village",
                                 "strata": "zone", "Rural": "Rural",
                                 "weight": 1., "panel_weight": 1.}).set_index(["i", "t"])
        assert method_name == "household_roster"
        people = _invented()
        # An asked member with a missing-value code still counts (GH #1983).
        people["ResidenceMissingCode"] = people.index.get_level_values("pid") == "arrival"
        people.loc[people.ResidenceMissingCode, "MonthsSpent"] = None
        later = self[NEW].formatting_functions[method_name](people)
        earlier = later.iloc[:1].drop(columns=FLAGS + ["ResidenceMissingCode"])
        earlier = earlier.rename(index={NEW: OLD}, level="t")
        return pd.concat([{OLD: earlier, NEW: later}[w] for w in waves])

    monkeypatch.setattr(ll.Country, "_read_assumed_fresh_cache", read)
    mixed = ll.Feature("household_roster")(countries=COUNTRIES)
    assert mixed.index.is_unique
    assert len(mixed) == 14
    for country in COUNTRIES:
        c = ll.Country(country)
        for r in (c.household_roster(), mixed.xs(country, level="country")):
            assert str(r.Departed.dtype) == "boolean"
            assert str(r.DepartureReason.dtype) == "string"
            assert r.xs(OLD, level="t")[FLAGS].isna().all(axis=None)
            current = r[~r.Departed.fillna(False)]
            assert current.groupby(level="t").size().to_dict() == {OLD: 1, NEW: 3}
            pd.testing.assert_frame_equal(roster_to_characteristics(r),
                                          roster_to_characteristics(current))
        counts = c.household_characteristics().drop(columns="log HSize").sum(axis=1)
        assert counts.groupby(level="t").sum().to_dict() == {OLD: 1, NEW: 3}


@pytest.mark.requires_s3
@pytest.mark.parametrize("country,source,n_old,n_active,n_left,all_hh,left_hh,codes", [
    ("Benin", "s01_me_ben2021.dta", 42343, 42660, 6138, 8032, 2860, 14),
    ("Senegal", "s01_me_sen2021.dta", 66119, 63530, 15202, 7120, 4610, 15),
], ids=COUNTRIES)
@private_held_check
def test_every_released_person_and_reason(country, source, n_old, n_active, n_left,
                                          all_hh, left_hh, codes):
    role = countries_root() / country / NEW / "Data" / source
    raw = get_dataframe(role, convert_categoricals=False, missing_codes=False,
                        columns=["grappe", "menage", "membres__id", "s01q00aa", "s01q00b",
                                 "s01q01", "s01q02", "s01q03a", "s01q03b", "s01q03c",
                                 "s01q04a", "s01q12"])
    labels = get_dataframe(role, categories_only=True)
    assert [labels["s01q00aa"][k].strip().lower() for k in (1, 2)] == ["oui", "non"]
    assert set(raw.s01q00aa.dropna()) == {1, 2}
    assert raw.s01q00aa.isna().any()
    left = raw.s01q00aa.eq(2)
    assert left.sum() == n_left and len(raw) == n_left + n_active
    hh = ["grappe", "menage"]
    assert len(raw.loc[left, hh].drop_duplicates()) == left_hh
    assert len(raw.loc[~left, hh].drop_duplicates()) == len(raw[hh].drop_duplicates()) == all_hh
    blank = ["s01q01", "s01q03a", "s01q03b", "s01q03c", "s01q04a", "s01q12"]
    assert raw.loc[left, blank].isna().all(axis=None)
    assert raw.loc[~left, "s01q12"].notna().all()
    assert set(raw.s01q12.dropna()) == {1, 2}
    assert raw.loc[left, "s01q02"].notna().any() == (country == "Senegal")
    assert raw.loc[~left, "s01q00b"].isna().all()
    assert set(raw.s01q00b.dropna()) == set(labels["s01q00b"]) == set(range(1, codes + 1))
    assert round(raw.loc[left, "s01q00b"].notna().mean(), 4) == (0.9998 if country == "Benin" else 1.)

    c = ll.Country(country)
    r = c.household_roster()
    assert r.index.is_unique and len(r) == n_old + len(raw)
    assert r.attrs["population"] == {country: c.population}
    assert r.xs(OLD, level="t")[FLAGS].isna().all(axis=None)
    assert "StillMember" not in r
    cur = r.xs(NEW, level="t").reorder_levels(["v", "i", "pid"])
    # Spell the native keys independently. Apply the existing renames once,
    # including swaps. No link or cover flag decides who left.
    v = raw.grappe.astype(int).astype(str)
    m = raw.menage.astype(int).astype(str)
    i = "E2_" + v + m.str.zfill(3) if country == "Benin" else v + "0" + m.str.zfill(2)
    rename = c.updated_ids[NEW]
    key = pd.MultiIndex.from_arrays([v, i.map(lambda x: rename.get(x, x)),
                                     raw.membres__id.astype(int).astype(str)], names=cur.index.names)
    assert key.is_unique and len(cur) == len(key) and key.isin(cur.index).all()
    got = cur.reindex(key).reset_index(drop=True)
    assert got.Departed.equals(left.astype("boolean"))
    assert got.DepartureReason.equals(raw.s01q00b.map(labels["s01q00b"]).astype("string"))
    assert got.MonthsSpent.equals(raw.s01q12.map({1: 12, 2: 0}).astype("Float64"))
    assert got.loc[left, ["Sex", "Age", "MonthsSpent"]].isna().all(axis=None)
    assert got.Relationship.notna().equals(raw.s01q02.notna())
    active = r[~r.Departed.fillna(False)]
    assert len(active) == n_old + n_active
    pd.testing.assert_frame_equal(dependency_ratio(r), dependency_ratio(active))
    pd.testing.assert_frame_equal(c.household_characteristics(), roster_to_characteristics(active))


@pytest.mark.requires_s3
@private_held_check
def test_country_and_feature_subsets_keep_people_and_nullable_flags():
    for waves in ([OLD], [NEW], [OLD, NEW]):
        feature = ll.Feature("household_roster")(countries=COUNTRIES, waves=waves)
        assert feature.index.is_unique and set(feature.index.get_level_values("country")) == set(COUNTRIES)
        assert set(feature.index.get_level_values("t")) == set(waves)
        for name in COUNTRIES:
            country = ll.Country(name).household_roster(waves=waves)
            part = feature.xs(name, level="country").reorder_levels(country.index.names)
            pd.testing.assert_frame_equal(part.sort_index(), country.sort_index(), check_like=True)
            assert feature.attrs["population"][name] == country.attrs["population"][name]
            if NEW in waves:
                assert str(part.Departed.dtype) == "boolean"
                assert str(part.DepartureReason.dtype) == "string"
                assert part.xs(NEW, level="t").Departed.notna().all()
            if OLD in waves:
                assert part.xs(OLD, level="t").filter(items=FLAGS).isna().all(axis=None)
