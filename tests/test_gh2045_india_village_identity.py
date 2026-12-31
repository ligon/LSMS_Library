"""Test India village diagnostics with invented keys and aggregate release checks."""

from collections import Counter
import json
import warnings

import pandas as pd
import pytest

from lsms_library import _india_village_identity_audit as audit


# Arbitrary test keys beyond the native integer storage range. These sets
# simulate a single district with two gaps and an unaffected control.
A, B, CONTROL = 84735109, 41177627, 75031801
X, Y = 65048357, 13285793
H, J, K = 9861201719, 7351834901, 5517374213


def test_invalid_keys_and_missing_evidence_are_visible():
    frame = pd.DataFrame({"v": [A, f"{A}.0", f"{A}.25", None, "  ", "bad", "Mover"]})
    counts = {}
    v = audit._key(frame, "v", counts, mover=True)
    assert counts == {"v_empty": 2, "v_invalid": 2, "mover": 1}
    coverage = audit._coverage(v, {A, B})
    assert coverage == dict(rows=7, villages=1, missing=1, extra=0, repeated=1, excess=1)
    native = {}
    audit._key(frame, "v", native)
    assert native["v_invalid"] == 3
    absent = {}
    missing = audit._key(frame, "village", absent)
    assert absent == {"village_absent": True}
    assert audit._coverage(missing, {A, B})["missing"] == 2


def test_orphans_and_ambiguous_or_conflicting_households_are_distinct():
    listed = pd.DataFrame({"village": [A, B, B]}, index=[H, H, J])
    i = pd.Series([H, J, J, K, K, pd.NA], dtype="Int64")
    v = pd.Series([A, A, B, A, A, pd.NA], dtype="Int64")
    result = audit._households(i, v, listed, {A, B}, number=i)
    assert result["ambiguous"] == result["conflicting"] == result["multiple_villages"] == 1
    assert result["orphans"] == result["incomplete"] == 1
    assert result["orphan_rows"] == result["orphan_reserve_rows"] == 2
    assert result["arithmetic_errors"] == 5
    assert result["exact_reserves"] == 0


def test_reserve_presence_is_weaker_than_household_coverage():
    listed = pd.DataFrame({"village": [X, X, Y]}, index=[H, J, K])
    v = pd.Series([X, Y, Y])
    result = audit._households(pd.Series([H, K, K]), v, listed, {X, Y}, number=v)
    assert result["exact_reserves"] == 1
    assert result["missing_households"] == 1
    assert result["multiple_villages"] == result["orphans"] == 0


def test_missing_weights_and_labels_do_not_match_even_when_both_missing():
    frame = pd.DataFrame(dict(village=[X, Y], state=[A, A], district=[B, B],
                              stratum=[A, B], weight=[0.5, None], vname=["Tag", "  "],
                              state_label="S", district_label="D", stratum_label="T"))
    hh = frame.assign(hhcode=[H, J], hh=[A, B], stratum=[B, B])
    result = audit._lists(frame, hh, {X, Y})
    assert result["invalid_weights"] == 2
    assert not result["uniform_district_weights"]
    assert result["weight"]["missing"] == result["vname"]["missing"] == 1
    assert result["stratum"]["different"] == 1
    duplicate = pd.concat([frame, frame.iloc[:1]], ignore_index=True)
    result = audit._lists(duplicate, hh, {X, Y})
    assert result["multiply_matched"] == result["matched_rows"] == 1


def test_labels_compare_only_singletons_and_detect_a_shared_name():
    psu = pd.DataFrame(dict(village=[X, Y, A], vname=["Test-A", "Test-B", None],
                            state_label="S", district_label="D"))
    cover = pd.DataFrame(dict(village=[X, X, Y, A], q1a03=["Test-A", "Test-B", "test-a", None],
                              q1a01="s", q1a02="d"))
    names = audit._labels(psu, cover, {X, Y})["vname"]
    assert names["conflicting_keys"] == names["compared"] == 1
    assert names["same"] == names["prefixes"] == 0
    assert names["shared_names"] == names["missing_labels"] == 2


def _alternatives(note, *, complete=True):
    slots = {A, B, CONTROL}
    frame = {X, Y, CONTROL}
    modules = {"partial": {A}, "control": frame}
    if complete:
        modules["complete"] = {CONTROL, A, X}
    return audit._assignments(slots, frame, [(slots, frame)], modules, note)


def test_coverage_discriminates_only_on_the_full_module():
    note = f"Try to recode {A}s to {Y}s."
    ambiguous = _alternatives(note, complete=False)
    assert ambiguous["candidates"] == ambiguous["compatible"] == 2
    assert "direction_agrees" not in ambiguous
    result = _alternatives(note)
    assert result["within_district"] == 2
    assert result["compatible"] == result["full_after"] == 1
    assert result["direction_agrees"]
    assert result["options"] == {"partial": 2, "complete": 1}
    assert result["collisions"] == {"partial": 0, "complete": 1, "control": 0}
    rendered = json.dumps(result)
    assert all(str(token) not in rendered for token in (A, B, X, Y, CONTROL, note))


def test_direction_and_boundaries_are_required():
    assert not _alternatives(f"Try to recode {Y}s to {A}s.")["direction_agrees"]
    for text in (f"{A} or {B} might mean {Y}", f"Try to recode {A}s to {Y}suffix",
                 f"Try to recode X{A}s to {Y}s", f"Try to recode {A}s to {Y}s. " * 2):
        assert "direction_agrees" not in _alternatives(text)


def test_no_assignment_from_an_unseen_slot_or_incomplete_partition():
    slots, frame = {A, CONTROL}, {X, CONTROL}
    note = f"Try to recode {A}s to {X}s."
    for blocks, modules in (([(slots, frame)], {"only": frame}), ([], {"only": slots})):
        result = audit._assignments(slots, frame, blocks, modules, note)
        assert not result["compatible"] and "direction_agrees" not in result


def test_failure_output_cannot_include_reader_payload(monkeypatch, capsys):
    marker = "artificial-sensitive-string"

    def fail(*args, **kwargs):
        warnings.warn(marker)
        raise ValueError(marker)

    monkeypatch.setattr(audit, "get_dataframe", fail)
    with pytest.raises(RuntimeError, match="India village audit failed") as caught:
        audit.audit()
    assert caught.value.__context__ is None
    assert marker not in str(caught.value)
    assert marker not in str(capsys.readouterr())


@pytest.fixture(scope="module")
def release():
    # Check the output shape before pytest gets a chance to display a bad result.
    def aggregates(value):
        if isinstance(value, dict):
            return all(isinstance(k, str) and aggregates(v) for k, v in value.items())
        return type(value) in {int, bool}

    result = audit.audit()
    if not aggregates(result):
        pytest.fail("Expected only counts and predicates in the India audit", pytrace=False)
    return result


@pytest.mark.requires_s3
def test_lists_and_original_labels(release):
    files = release["sources"]
    assert len(files) == 52
    assert all(m["key_reads_agree"] and m["village_invalid"] == 0 for m in files.values())
    assert files["PSULIST"]["rows"] == files["PSULIST"]["villages"] == 120
    assert files["HHLIST"]["rows"] == files["HHLIST"]["households"] == 2251
    assert files["HHLIST"]["villages"] == 120
    assert files["HHLIST"]["incomplete"] == files["HHLIST"]["arithmetic_errors"] == 0
    lists = release["lists"]
    assert lists["matched_rows"] == 2251
    assert not any(lists[k] for k in ("multiply_matched", "orphan_villages", "duplicate_slots",
                                      "duplicate_households", "invalid_weights"))
    for field in ("state", "district", "stratum", "weight", "vname", "state_label", "district_label"):
        assert lists[field] == {"missing": 0, "different": 0}
    assert lists["stratum_label"] == {"missing": 0, "different": 2251}
    assert lists["reserve_districts"] == 2 and lists["reserve_stratum_rows"] == 3
    assert lists["uniform_district_weights"]
    assert lists["sample_strata_agree"] and lists["sample_weights_agree"]

    assert files["VILL01A1"]["rows"] == files["VILL01A1"]["villages"] == 120
    labels = release["labels"]
    for field, distinct, same, reserve_same in (
        ("vname", 120, 113, 3), ("state_label", 2, 57, 3), ("district_label", 25, 72, 2)
    ):
        counts = labels[field]
        assert counts["compared"] == 120
        assert counts["same"] == same and counts["same_reserves"] == reserve_same
        assert counts["distinct_left"] == counts["distinct_right"] == counts["associations"] == distinct
        assert counts["missing_labels"] == counts["conflicting_keys"] == 0
    assert labels["vname"]["prefixes"] == 7 and labels["vname"]["shared_names"] == 0


@pytest.mark.requires_s3
def test_all_household_modules(release):
    sections = {k: v for k, v in release["sources"].items() if k.startswith("SECT")}
    assert len(sections) == 31 and sum(v["rows"] for v in sections.values()) == 211731
    assert {k: m["missing"] for k, m in sections.items() if m["missing"]} == {
        "SECT02E": 1, "SECT09D2": 2, "SECT10B": 11,
    }
    for counts in sections.values():
        assert counts["reserves"] == 3
        assert not any(counts[k] for k in ("incomplete", "arithmetic_errors", "extra", "ambiguous",
                                           "conflicting", "multiple_villages", "orphan_reserve_rows"))
    assert Counter(m["exact_reserves"] for m in sections.values()) == {0: 12, 1: 2, 2: 4, 3: 13}
    assert sum(m["orphans"] for m in sections.values()) == 26
    assert sum(m["orphan_rows"] for m in sections.values()) == 74
    assert release["native_orphans"] == 1 and release["additional_section_links"] == 0


@pytest.mark.requires_s3
def test_village_module_coverage_and_conditional_assignments(release):
    modules = {k: v for k, v in release["sources"].items() if k.startswith("VILL")}
    assert len(modules) == 19
    assert sum(not (m["missing"] or m["extra"]) for m in modules.values()) == 10
    assert {k for k, m in modules.items() if m["missing"] and not m["extra"]} == {"VILL05B"}
    assert {k: m["excess"] for k, m in modules.items() if m["excess"]} == {
        "VILL01A2": 5, "VILL05A": 64, "VILL05B": 33,
    }
    assert sum(m["village_empty"] for m in modules.values()) == 4
    assert sum(bool(m["village_empty"]) for m in modules.values()) == 4
    assert sum(m["unkeyed_populated"] for m in modules.values()) == 1
    assert modules["VILL02B"]["unkeyed_populated"] == 1
    a = release["alternatives"]
    assert a["reserves"] == a["unlisted_slots"] == 3 and a["observed_slots"] == 2
    assert a["candidates"] == 6 and a["within_district"] == 2 and a["compatible"] == 1
    assert a["clauses"] == 1 and a["direction_agrees"] and a["note_district_reserves"] == 1
    assert a["same_direction"] == 2
    assert a["note_modules"] == 6 and a["other_modules"] == 2 and a["both"] == 1
    assert len(a["options"]) == 7 and a["full_after"] == 5 and a["subset_after"] == 2
    assert {k for k, n in a["options"].items() if n > 1} == {"VILL05A"}
    assert modules["VILL05A"]["reserves"] == 0
    assert {k for k, m in modules.items() if m["extra"]} - a["options"].keys() == {"VILL04B2"}
    assert modules["VILL04B2"]["extra"] == modules["VILL04B2"]["missing"] == 1
    assert sum(m["outside_both"] for m in modules.values()) == modules["VILL04B2"]["outside_both"] == 1
    assert modules["VILL06"]["rows"] == modules["VILL06"]["villages"] == 120
    assert sum(a["collisions"].values()) == a["collisions"]["VILL06"] == 1


@pytest.mark.requires_s3
def test_wave_and_country_joins(release):
    wave = release["wave_education"]
    assert wave["complete"] and wave["orphan_rows"] == 3 and wave["v_empty"] == 0
    assert release["served_orphans"] == release["shared_orphans"] == 1
    assert release["lists"]["text_overlap"] == 0 and release["lists"]["suffix_only"]
    joined = release["served"]
    nulls = {"household_roster": 3, "individual_education": 3, "employment": 1,
             "housing": 1, "interview_date": 1, "months_food_inadequate": 1}
    assert set(joined) == set(nulls) | {"sample", "assets", "cluster_features",
                                        "household_characteristics"}
    assert joined["cluster_features"]["rows"] == 120
    assert joined["sample"]["rows"] == joined["sample"]["households"] == 2251
    assert joined["household_characteristics"]["mover_listed"] == 0
    for name, m in joined.items():
        assert m["villages"] == 120 and m["extra"] == m["missing"] == 0
        assert m["explicit"] == (name != "assets")
        assert m["v_invalid"] == 0 and m["v_empty"] == nulls.get(name, 0)
        if name == "cluster_features":
            continue
        assert not any(m[k] for k in ("i_empty", "i_invalid", "ambiguous", "multiple_villages",
                                       "conflicting", "unverified"))
        assert m.get("mover", 0) == int(name == "household_characteristics")
        assert m["orphan_rows"] == m["v_empty"] + m.get("mover", 0)
