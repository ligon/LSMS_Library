"""GH #2425: a Tanzania household id must not join two different households.

Until 2026-12-24, 87 links between consecutive served rounds joined households
with no person in common: 50 because 2012-13 and 2014-15 reuse household numbers,
36 because ``map_08_15`` ranks households afresh in every round, so an id passed to
a split-off when its holder dropped out of the ranking, and 1 because the 2020-21
roster spells ``head`` in lower case.  ``Tanzania/_/panel_ids.py`` corrects them and
the committed JSON follows.  One link that shares no person number is kept on
purpose (0771-001, ``SAME_PEOPLE_NEW_NUMBERS``).

The invented-frame tests need no data.  ``TestAgainstTheReleasedPersons``
(``requires_s3``) reads the producer's person numbers itself and imports nothing
from ``Tanzania/_/`` for its oracle, so a mistake in the generator cannot agree
with itself.
"""
from __future__ import annotations

import importlib.util
import json
import warnings
from itertools import pairwise

import pandas as pd
import pytest

from lsms_library.local_tools import _walk_partition, get_dataframe
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Tanzania" / "_"
R1, R2, R3, R4 = ROUNDS = ("2008-09", "2010-11", "2012-13", "2014-15")
WAVES = ROUNDS + ("2019-20", "2020-21")


@pytest.fixture(scope="module")
def gen():
    spec = importlib.util.spec_from_file_location("tanzania_panel_ids_2425", C_DIR / "panel_ids.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def updated():
    return json.loads((C_DIR / "updated_ids.json").read_text())


@pytest.fixture(scope="module")
def panel():
    return json.loads((C_DIR / "panel_ids.json").read_text())


# ---------------------------------------------------------------------------
# Invented households (no data)
# ---------------------------------------------------------------------------

def repair(gen, persons, linked, previous=()):
    """Run the rule.  ``persons``: {(wave, household): "abc"}, a letter per person;
    ``linked``: {(wave, household): id}; ``previous``: {(wave, h): (wave, h)}.
    Returns the served id of every household, and the prefixed ones."""
    linkage = pd.DataFrame([(t, h, i) for (t, h), i in linked.items()],
                           columns=["t", "i", "previous_i"])
    # As persons_and_previous does: only households that exist in both rounds.
    previous = {k: p for k, p in dict(previous).items() if k in persons and p in persons}
    out, prefixed = gen.repair_2008_15(linkage, {k: set(v) for k, v in persons.items()}, previous)
    served = {k: k[1] for k in persons}
    served.update({(t, h): i for t, h, i in out.itertuples(index=False)})
    assert not {k for k in prefixed if (R3, k) in linked and served[(R3, k)] != k}
    served.update({(R3, h): i for h, i in prefixed.items()})
    return served, prefixed


A, A1, A2 = "10000000000001", "1000000000000101", "1000000000000102"
#: Household A splits in 2010-11: A1 keeps parents a and b, A2 is daughter c.
SPLIT = {(R1, A): "abc", (R2, A1): "ab", (R2, A2): "cx"}
TREE = {(R3, "0001-001"): (R2, A1), (R3, "0002-001"): (R2, A2),
        (R4, "0011-001"): (R3, "0001-001"), (R4, "0012-001"): (R3, "0002-001")}


class TestRule:

    def test_a_split_off_does_not_move_up_when_the_holder_is_gone(self, gen):
        # 07010163570065: household 1 is not in 2014-15, so household 2 got its rank.
        persons = SPLIT | {(R3, "0001-001"): "ab", (R3, "0002-001"): "cx", (R4, "0012-001"): "cx"}
        linked = {(R2, A1): A, (R3, "0001-001"): A, (R3, "0002-001"): f"{A}-s02", (R4, "0012-001"): A}
        served, _ = repair(gen, persons, linked, TREE)
        assert served[(R4, "0012-001")] == f"{A}-s02"
        assert served[(R3, "0001-001")] == A and served[(R3, "0002-001")] == f"{A}-s02"

    def test_it_takes_its_own_number_when_its_previous_household_has_no_panel_id(self, gen):
        persons = SPLIT | {(R3, "0002-001"): "cx"}
        served, prefixed = repair(gen, persons, {(R2, A1): A, (R3, "0002-001"): A}, TREE)
        assert served[(R3, "0002-001")] == "0002-001" and not prefixed

    def test_the_holders_own_continuation_takes_the_id_back(self, gen):
        # 18030050020492: 2948-001 had it, 2947-001 shares 6 with the holder.
        persons = SPLIT | {(R3, "0001-001"): "ab", (R3, "0002-001"): "cx"}
        served, _ = repair(gen, persons, {(R2, A1): A, (R3, "0002-001"): A}, TREE)
        assert served[(R3, "0001-001")] == A and served[(R3, "0002-001")] == "0002-001"

    def test_two_households_that_both_moved_up_go_back(self, gen):
        # 06010060180044: -s03 / -s04 in 2014-15 belong to the holders of -s04 / -s05.
        r3 = {(R3, f"000{n}-001"): p for n, p in ((1, "a"), (2, "b"), (3, "c"))}
        persons = {(R1, A): "abc", (R2, A1): "abc"} | r3 | {(R4, "0012-001"): "b", (R4, "0013-001"): "c"}
        linked = {(R2, A1): A, (R3, "0001-001"): A, (R3, "0002-001"): f"{A}-s02",
                  (R3, "0003-001"): f"{A}-s03", (R4, "0012-001"): A, (R4, "0013-001"): f"{A}-s02"}
        previous = {(R3, "0001-001"): (R2, A1), (R4, "0012-001"): (R3, "0002-001"),
                    (R4, "0013-001"): (R3, "0003-001")}
        served, _ = repair(gen, persons, linked, previous)
        assert served[(R4, "0012-001")] == f"{A}-s02" and served[(R4, "0013-001")] == f"{A}-s03"

    def test_a_parent_and_child_linked_today_move_together(self, gen):
        # 07010211740071: 0936-001 (2012-13) and 0228-001 (2014-15) share 6.
        persons = SPLIT | {(R3, "0002-001"): "cx", (R4, "0012-001"): "cx"}
        linked = {(R2, A1): A, (R3, "0002-001"): A, (R4, "0012-001"): A}
        served, _ = repair(gen, persons, linked, TREE)
        assert served[(R3, "0002-001")] == served[(R4, "0012-001")] == "0002-001"

    def test_a_link_with_one_shared_person_stays(self, gen):
        # 1605-001 and 0414-001: the cover names a sibling, but somebody is shared.
        persons = SPLIT | {(R3, "0001-001"): "ab", (R3, "0002-001"): "cxa"}
        served, _ = repair(gen, persons, {(R2, A1): A, (R3, "0002-001"): A}, TREE)
        assert served[(R3, "0002-001")] == A and served[(R3, "0001-001")] == "0001-001"

    def test_missing_links_are_not_added(self, gen):
        # A2 is served under its own number; its continuation keeps its -s02 id.
        persons = SPLIT | {(R3, "0001-001"): "ab", (R3, "0002-001"): "cx"}
        linked = {(R2, A1): A, (R3, "0001-001"): A, (R3, "0002-001"): f"{A}-s02"}
        served, _ = repair(gen, persons, linked, TREE)
        assert served == {k: k[1] for k in persons} | linked

    def test_a_reused_number_gets_a_prefix_and_is_no_link(self, gen):
        persons = {(R3, "1062-001"): "ab", (R4, "1062-001"): "yz", (R3, "0005-002"): "q"}
        served, prefixed = repair(gen, persons, {})
        assert prefixed == {"1062-001": "Y3-1062-001"}
        assert served[(R4, "1062-001")] == "1062-001" and served[(R3, "0005-002")] == "0005-002"

    def test_a_reused_number_takes_the_id_of_a_linked_previous_household(self, gen):
        # 1120-001: its 2010-11 household has a panel id.
        persons = {(R1, A): "a", (R2, A1): "ab", (R3, "0001-001"): "b", (R4, "0001-001"): "yz"}
        served, prefixed = repair(gen, persons, {(R2, A1): A}, {(R3, "0001-001"): (R2, A1)})
        assert served[(R3, "0001-001")] == A and not prefixed

    def test_a_household_sent_back_to_a_reused_number_is_prefixed(self, gen):
        # 1021-001: a wrong holder whose own number 2014-15 also uses.
        persons = SPLIT | {(R3, "0002-001"): "cx", (R4, "0002-001"): "yz"}
        served, prefixed = repair(gen, persons, {(R2, A1): A, (R3, "0002-001"): A}, TREE)
        assert served[(R3, "0002-001")] == "Y3-0002-001" and prefixed == {"0002-001": "Y3-0002-001"}

    def test_the_same_number_for_the_same_people_is_left_alone(self, gen):
        persons = {(R3, "0005-002"): "ab", (R4, "0005-002"): "ab"}
        assert repair(gen, persons, {})[0] == {k: k[1] for k in persons}

    def test_two_households_with_one_id_are_refused(self, gen):
        # 0002-001 goes back to A2's -s02 id, which another household of A2's people has.
        r2 = {(R1, A): "abcd", (R2, A1): "ab", (R3, "0001-001"): "ab", (R3, "0002-001"): "cd"}
        persons = r2 | {(R4, "0012-001"): "c", (R4, "0013-002"): "d"}
        linked = {(R2, A1): A, (R3, "0001-001"): A, (R3, "0002-001"): f"{A}-s02",
                  (R4, "0012-001"): A, (R4, "0013-002"): f"{A}-s02"}
        with pytest.raises(ValueError, match="2014-15: two households share an id"):
            repair(gen, persons, linked, TREE)

    def test_two_households_numbered_as_one_continuation_are_refused(self, gen):
        persons = SPLIT | {(R3, "0001-001"): "a", (R3, "0002-001"): "b"}
        with pytest.raises(ValueError, match="two households numbered as its continuation"):
            repair(gen, persons, {}, {(R3, "0001-001"): (R2, A1), (R3, "0002-001"): (R2, A1)})

    def test_the_named_exception_keeps_its_link_and_is_checked(self, gen):
        (k, before), = gen.SAME_PEOPLE_NEW_NUMBERS.items()
        assert (k, before) == ((R3, "0771-001"), (R2, "0701008005002401"))
        family = "07010080050024"
        persons = {(R1, family): "abc", before: "ab", k: "cde"}
        linked = {before: family, k: family}
        served, _ = repair(gen, persons, linked)
        assert served[k] == family
        with pytest.raises(ValueError, match="review it"):        # a release that shares a number now
            repair(gen, persons | {k: "bcde"}, linked)
        with pytest.raises(ValueError, match="review it"):        # or no longer links them
            repair(gen, persons, {before: family})


class TestSources:

    def test_persons_and_previous(self, gen):
        cover = pd.DataFrame({"round": [2, 3, 3, 4, 4], "r_hhid": ["p1", "1877-001", "0002-001", "0419-001", "1000-001"]})
        roster = pd.DataFrame({"round": [2, 3, 3, 4, 4, 4], "UPI": [1, 1, 2, 1, 9, 5],
                               "r_hhid": ["p1", "1877-001", "0002-001", "0419-001", "1000-001", "not-a-cover"]})
        r3 = pd.DataFrame({"y3_hhid": ["1875-105", "0002-001"], "hh_a09": ["p1", "N/A"]})
        ext = pd.DataFrame({"y4_hhid": ["0419-001"], "hh_a09": ["1875-105"]})
        persons, previous = gen.persons_and_previous(roster, cover, r3, ext)
        assert persons[(R3, "1877-001")] == {1} and len(persons) == 5
        assert previous == {(R3, "1877-001"): (R2, "p1"), (R4, "0419-001"): (R3, "1877-001")}
        with pytest.raises(ValueError, match="no roster rows"):
            gen.persons_and_previous(roster.iloc[1:], cover, r3, ext)

    def test_the_head_is_found_whatever_the_case_of_the_label(self, gen):
        # 2450-001: the first cover row is a split-off, the former head is in the second.
        cover = pd.DataFrame({"y5_hhid": ["b", "a"], "y4_hhid": ["P", "P"]})
        roster = pd.DataFrame({"y5_hhid": ["b", "a", "a"], "hh_b06": [3.0, 1.0, 2.0],
                               "hh_b05": pd.Categorical(["head", "head", "spouse"])})
        pick = lambda r: gen._map_with_head_tracking(cover, r, "y5_hhid", "y4_hhid").i.tolist()
        assert pick(roster) == ["b"]                              # the fault
        assert pick(gen.with_head_label(roster)) == ["a"]
        assert roster.hh_b05.tolist() == ["head", "head", "spouse"]
        with pytest.raises(ValueError, match="nobody is labelled HEAD"):
            gen.with_head_label(roster.assign(hh_b05=[1, 1, 2]))


# ---------------------------------------------------------------------------
# The committed files (no data)
# ---------------------------------------------------------------------------

def test_the_committed_map(updated, panel):
    assert {t: len(m) for t, m in updated.items()} == {
        R2: 3077, R3: 3585, R4: 626, "2019-20": 907, "2020-21": 3042}
    for wave, m in updated.items():
        assert len(set(m.values())) == len(m), wave
        assert not _walk_partition(m)[2], wave
    prefixed = {h: i for h, i in updated[R3].items() if i.startswith("Y3-")}
    assert len(prefixed) == 52 and all(i == f"Y3-{h}" for h, i in prefixed.items())
    # A prefixed number is no link: updated_ids has it, panel_ids does not.
    links = {f"{t},{h}": i for t, m in updated.items() if t != R2 for h, i in m.items()
             if not i.startswith("Y3-")}
    assert links == {k: v.split(",", 1)[1] for k, v in panel.items()}


def test_the_examples_of_the_ledger(updated):
    served = lambda t, h: updated[t].get(h, h)
    # A reused number, and its unrelated 2014-15 and 2020-21 namesake.
    assert served(R3, "1062-001") == "Y3-1062-001"
    assert served(R4, "1062-001") == served("2020-21", "1062-001-01") == "1062-001"
    # An id that passed to a split-off, and its later round.
    assert served(R3, "0879-001") == "07010163570065"
    assert served(R4, "0214-001") == served("2019-20", "0214-001-001") == served(R3, "0880-001") \
        == "07010163570065-s02"
    # Moved together.
    assert served(R3, "0936-001") == served(R4, "0228-001") == served("2019-20", "0228-001-005") == "0936-001"
    # The rightful continuation.
    assert served(R3, "2947-001") == "18030050020492" and served(R3, "2948-001") == "2948-001"
    # Left alone on purpose; CONTENTS.org says why.
    assert served(R3, "0771-001") == "07010080050024"
    assert served(R3, "1605-001") == "09020160030115" and served(R4, "0414-001") == "10020140040188"
    # The one 2020-21 family.
    assert served("2020-21", "2450-001-01") == "2450-001"
    assert served("2020-21", "2446-001-03") == "2446-001-03"


# ---------------------------------------------------------------------------
# Against the released person numbers
# ---------------------------------------------------------------------------

def _read(name):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return get_dataframe(countries_root() / "Tanzania" / name)


def _groups(frame, household, person):
    d = pd.DataFrame({"h": frame[household].astype("string").str.strip(), "p": frame[person]}).dropna()
    d = d[d.h != ""]
    return {h: set(g) for h, g in d.groupby("h").p}


@pytest.mark.requires_s3
class TestAgainstTheReleasedPersons:

    @pytest.fixture(scope="class")
    def persons(self):
        """[(waves, {(wave, household): persons})], one entry per person numbering:
        the uniform panel's, and the two individual keys for the later rounds."""
        b = _read("2008-15/Data/upd4_hh_b.dta")
        upd = {(t, h): p for n, t in enumerate(ROUNDS, start=1)
               for h, p in _groups(b[b["round"] == n], "r_hhid", "UPI").items()}
        k = _read("2019-20/Data/npssdd.panel.key.dta")
        sdd = {(t, h): p for t, c in ((R4, "y4_hhid"), ("2019-20", "sdd_hhid"))
               for h, p in _groups(k, c, "UPI").items()}
        k = _read("2020-21/Data/npsy5.panel.key.dta")
        y5 = {(t, h): p for t, c in ((R4, "y4_hhid"), ("2020-21", "y5_hhid"))
              for h, p in _groups(k, c, "upi").items()}
        return [upd, sdd, y5]

    @pytest.fixture(scope="class")
    def households(self):
        a = _read("2008-15/Data/upd4_hh_a.dta")
        out = {(ROUNDS[int(n) - 1], h.strip()) for n, h in zip(a["round"], a["r_hhid"].astype(str))}
        out |= {("2019-20", h) for h in _read("2019-20/Data/HH_SEC_A.dta")["sdd_hhid"].astype(str)}
        return out | {("2020-21", h) for h in _read("2020-21/Data/hh_sec_a.dta")["y5_hhid"].astype(str)}

    def links(self, updated, households, persons):
        """{(round, next served round): [(id, households, persons shared)]}"""
        by_id = {}
        for t, h in households:
            assert by_id.setdefault(updated.get(t, {}).get(h, h), {}).setdefault(t, h) == h
        out = {}
        for i, held in by_id.items():
            for pair in pairwise(sorted(held.items())):
                shared = [len(p[pair[0]] & p[pair[1]]) for p in persons if pair[0] in p and pair[1] in p]
                assert shared, (i, pair)
                out.setdefault((pair[0][0], pair[1][0]), []).append((i, pair, max(shared)))
        return out

    def test_every_consecutive_link_shares_a_person_except_the_named_one(self, updated, households, persons):
        links = self.links(updated, households, persons)
        assert {k: len(v) for k, v in links.items()} == {
            (R1, R2): 3077, (R2, R3): 2893, (R3, R4): 502, (R1, R3): 76, (R2, R4): 12, (R1, R4): 2,
            (R4, "2019-20"): 907, (R4, "2020-21"): 3042}
        nobody = [(i, pair) for v in links.values() for i, pair, n in v if not n]
        assert nobody == [("07010080050024", ((R2, "0701008005002401"), (R3, "0771-001")))]

    def test_the_oracle_sees_the_two_old_faults(self, updated, households, persons):
        """Put back one reused number, one slipped id and the 2020-21 family: three are found."""
        old = {t: dict(m) for t, m in updated.items()}
        del old[R3]["1062-001"]
        old[R3]["0825-001"] = "07010100710045"
        old["2020-21"].pop("2450-001-01")
        old["2020-21"]["2446-001-03"] = "2450-001"
        nobody = {i for v in self.links(old, households, persons).values() for i, _, n in v if not n}
        assert nobody == {"07010080050024", "1062-001", "07010100710045", "2450-001"}

    def test_the_generator_rebuilds_the_committed_files(self, gen, updated, panel, monkeypatch):
        monkeypatch.chdir(C_DIR)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            links, ids = gen.build()
        assert ids == updated
        assert {",".join(k): ",".join(v) for k, v in links.data.items()} == panel

    def test_one_family_changes_with_the_2020_21_head_label(self, gen):
        """Reading ``head`` moves 2450-001 alone, of 3,042 families."""
        cover, roster = _read("2020-21/Data/hh_sec_a.dta"), _read("2020-21/Data/hh_sec_b.dta")
        def pick(r):          # 9000-001-99 names no previous household
            out = gen._map_with_head_tracking(cover, r, "y5_hhid", "y4_hhid").dropna()
            return out.set_index("previous_i").i
        before, after = pick(roster), pick(gen.with_head_label(roster))
        assert len(before) == len(after) == 3042
        moved = before[before != after.reindex(before.index)]
        assert moved.to_dict() == {"2450-001": "2446-001-03"} and after["2450-001"] == "2450-001-01"
        # 2019-20 spells it HEAD already: nothing moves there.
        cover, roster = _read("2019-20/Data/HH_SEC_A.dta"), _read("2019-20/Data/HH_SEC_B.dta")
        pick = lambda r: gen._map_with_head_tracking(cover, r, "sdd_hhid", "y4_hhid").set_index("previous_i").i
        assert pick(roster).equals(pick(gen.with_head_label(roster)))
