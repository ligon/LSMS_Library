"""GH #2425: a Tanzania household id must not join two different households.

Until 2026-12-24, 87 links between consecutive served rounds joined households
with no person in common: 50 because 2012-13 and 2014-15 reuse household numbers,
36 because ``map_08_15`` ranks households afresh in every round, so an id passed to
a split-off when its holder dropped out of the ranking, and 1 because the 2020-21
roster spells ``head`` in lower case.  ``Tanzania/_/panel_ids.py`` corrects them and
the committed JSON follows.

The second change of 2026-12-24 makes the id follow the head from 2012-13 on
(``follow_head``): a household whose head headed a household of the round before has
that household's id.  960 such links were missing.  Eight more have the head's number but
another sex or age; the maintainer had them linked too, because the cover names the
household before and somebody else in both fits.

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

def repair(gen, persons, linked, previous=(), heads=None, others=()):
    """Run the rule, and the head rule after it where ``heads`` is given ({(wave, h): head, or (head, sex, age)}).  ``others``: {(wave, h, person): (sex, age)} where not as invented.  ``persons``: {(wave, household): "abc"}, a letter per person;
    ``linked``: {(wave, household): id}; ``previous``: {(wave, h): (wave, h)}.
    Returns the served id of every household, and the prefixed ones."""
    linkage = pd.DataFrame([(t, h, i) for (t, h), i in linked.items()],
                           columns=["t", "i", "previous_i"])
    # As persons_and_previous does: only households that exist in both rounds.
    previous = {k: p for k, p in dict(previous).items() if k in persons and p in persons}
    result = gen.repair_2008_15(linkage, {k: set(v) for k, v in persons.items()}, previous)
    assert result.keys() == persons.keys()
    if heads is not None:
        usual = lambda k: ("F", 30 + 2 * ROUNDS.index(k[0]))
        heads = {k: h if isinstance(h, tuple) else (h, *usual(k)) for k, h in heads.items()}
        members = {k: {p: dict(others).get((*k, p), usual(k)) for p in persons[k]} for k in persons}
        for k, (p, *who) in heads.items():
            members[k][p] = tuple(who)
        result = gen.follow_head(result, heads, members, previous)
    out, prefixed = gen.as_linkage(result, linkage)
    served = {k: k[1] for k in persons}
    served.update({(t, h): i for t, h, i in out.itertuples(index=False)})
    assert not {k for k in prefixed if (R3, k) in linked and served[(R3, k)] != k}
    served.update({(R3, h): i for h, i in prefixed.items()})
    assert served == result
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

    def test_a_reused_number_does_not_take_an_id_that_is_held(self, gen):
        # 0001-001 comes from A1, but 0002-001 has A1's id and shares person a.
        persons = SPLIT | {(R3, "0001-001"): "b", (R3, "0002-001"): "cxa", (R4, "0001-001"): "yz"}
        served, prefixed = repair(gen, persons, {(R2, A1): A, (R3, "0002-001"): A}, TREE)
        assert served[(R3, "0002-001")] == A and prefixed == {"0001-001": "Y3-0001-001"}

    def test_a_round_that_is_done_is_not_reopened(self, gen):
        # The id was last held in 2010-11.  Its holder's continuation is in 2012-13, not in
        # 2014-15 where the id is given up, and keeps the number it has.
        persons = SPLIT | {(R3, "0001-001"): "ab", (R4, "0012-001"): "cx"}
        served, _ = repair(gen, persons, {(R2, A1): A, (R4, "0012-001"): A}, TREE)
        assert served[(R4, "0012-001")] == "0012-001" and served[(R3, "0001-001")] == "0001-001"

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


class TestHeadRule:
    """A2 is a split-off of 2010-11, served under its own number; c heads it."""

    persons = SPLIT | {(R3, "0001-001"): "ab", (R3, "0002-001"): "cx", (R4, "0012-001"): "cx"}
    linked = {(R2, A1): A, (R3, "0001-001"): A, (R3, "0002-001"): f"{A}-s02", (R4, "0012-001"): f"{A}-s02"}
    heads = {(R1, A): "a", (R2, A1): "a", (R2, A2): "c", (R3, "0001-001"): "a", (R3, "0002-001"): "c",
             (R4, "0012-001"): "c"}

    def test_a_split_off_keeps_its_id(self, gen):
        # 5502018021006807 (2010-11) and 3923-001 (2012-13); the later round follows.
        served, _ = repair(gen, self.persons, self.linked, TREE, self.heads)
        assert served[(R2, A2)] == served[(R3, "0002-001")] == served[(R4, "0012-001")] == A2
        assert served[(R3, "0001-001")] == A
        assert repair(gen, self.persons, self.linked, TREE)[0][(R3, "0002-001")] == f"{A}-s02"

    def test_it_follows_the_head_and_not_the_number(self, gen):
        # The cover and the 001 number say 0002-001; the head is in 0002-004.
        persons = SPLIT | {(R3, "0002-001"): "x", (R3, "0002-004"): "c"}
        heads = self.heads | {(R3, "0002-001"): "x", (R3, "0002-004"): "c"}
        served, _ = repair(gen, persons, {(R2, A1): A}, TREE, {k: heads[k] for k in persons})
        assert served[(R3, "0002-004")] == A2 and served[(R3, "0002-001")] == "0002-001"

    def test_a_former_head_who_no_longer_heads_it_makes_no_link(self, gen):
        heads = self.heads | {(R3, "0002-001"): "x", (R4, "0012-001"): "x"}
        served, _ = repair(gen, self.persons, self.linked, TREE, heads)
        assert served[(R3, "0002-001")] == served[(R4, "0012-001")] == f"{A}-s02"

    @pytest.mark.parametrize("later, linked", [
        (("c", "F", 42.0), True), (("c", "F", 42.1), False), (("c", "F", 21.9), False),
        (("c", "M", 32), False), (("c", "", 32), True), (("c", "F", float("nan")), True), (("x", "F", 32), False)])
    def test_sex_and_age_must_not_contradict_the_number(self, gen, later, linked):
        # x is in neither household here, so nobody but the head can speak for the link.
        assert gen.same_person(("c", "F", 30), later) is linked
        heads = self.heads | {(R2, A2): ("c", "F", 30), (R3, "0002-001"): later}
        served, _ = repair(gen, self.persons | {(R3, "0002-001"): "cy"}, self.linked, TREE, heads)
        assert (served[(R3, "0002-001")] == A2) is linked

    @pytest.mark.parametrize("other, named, head, linked", [
        (("M", 12), True, "c", True), (("M", 12.1), True, "c", True), (("M", 0), True, "c", False),
        (("F", 12), True, "c", False), (("M", 12), False, "c", False), (("M", 12), True, "y", False)])
    def test_somebody_else_who_fits_and_the_cover_link_it_all_the_same(self, gen, other, named, head, linked):
        # 2380-001: the head is 30 and then 44; a child of 10 and then 12 is in both, and the
        # cover names the household.  A new head of the same household stays unlinked.
        heads = self.heads | {(R2, A2): ("c", "F", 30), (R3, "0002-001"): (head, "F", 44)}
        tree = TREE if named else {k: p for k, p in TREE.items() if k != (R3, "0002-001")}
        persons = self.persons | {(R3, "0002-001"): "cxy"}
        others = {(R2, A2, "x"): ("M", 21 if other[1] == 0 else 10), (R3, "0002-001", "x"): other}
        served, _ = repair(gen, persons, self.linked, tree, heads, others)
        assert (served[(R3, "0002-001")] == A2) is linked
        assert served[(R4, "0012-001")] == (A2 if linked else f"{A}-s02")

    def test_the_id_starts_in_2012_13_too(self, gen):
        # 0003-010 (2012-13) and 0004-001 (2014-15).
        persons = {(R3, "0003-010"): "ab", (R4, "0004-001"): "ab"}
        served, _ = repair(gen, persons, {}, {}, {k: "a" for k in persons})
        assert served[(R4, "0004-001")] == "0003-010"

    def test_a_prefixed_number_is_passed_on_as_a_link(self, gen):
        # The 2014-15 household has the raw number of a prefixed 2012-13 one, and a link.
        persons = {(R3, "0001-001"): "a", (R4, "0001-001"): "b", (R3, "0002-001"): "b", (R4, "0009-001"): "a"}
        served, prefixed = repair(gen, persons, {}, {}, {k: v for k, v in persons.items()})
        assert served == {(R3, "0001-001"): "Y3-0001-001", (R4, "0009-001"): "Y3-0001-001",
                          (R3, "0002-001"): "0002-001", (R4, "0001-001"): "0002-001"}
        assert prefixed == {"0001-001": "Y3-0001-001"}

    def test_the_head_outranks_a_link_to_an_older_household(self, gen):
        # 0059-001: linked to 2008-09; its head headed a split-off in 2010-11.
        persons = {(R1, A): "abc", (R2, A2): "bc", (R3, "0002-001"): "bc", (R4, "0012-001"): "bc"}
        heads = {(R1, A): "a"} | {k: "b" for k in list(persons)[1:]}
        served, _ = repair(gen, persons, {(R3, "0002-001"): A, (R4, "0012-001"): A}, TREE, heads)
        assert served[(R3, "0002-001")] == served[(R4, "0012-001")] == A2

    def test_two_households_change_places_with_their_heads(self, gen):
        # 1604-001 / 1605-001: 1605-001 had the id through one person, the 2008-09 head.
        persons = SPLIT | {(R3, "0001-001"): "b", (R3, "0002-001"): "cxa"}
        heads = {(R1, A): "a", (R2, A1): "b", (R2, A2): "c", (R3, "0001-001"): "b", (R3, "0002-001"): "c"}
        served, _ = repair(gen, persons, {(R2, A1): A, (R3, "0002-001"): A}, TREE, heads)
        assert served[(R3, "0001-001")] == A and served[(R3, "0002-001")] == A2

    def test_an_id_that_would_go_to_two_households_is_refused(self, gen):
        # The head left for 0001-004; 0001-001 still holds the id through b.
        persons = SPLIT | {(R3, "0001-001"): "b", (R3, "0001-004"): "a"}
        heads = {(R1, A): "a", (R2, A1): "a", (R2, A2): "c", (R3, "0001-001"): "b", (R3, "0001-004"): "a"}
        with pytest.raises(ValueError, match="2012-13: two households share an id"):
            repair(gen, persons, {(R2, A1): A, (R3, "0001-001"): A}, TREE, heads)


class TestSources:

    def test_heads(self, gen):
        roster = pd.DataFrame({"round": [3, 3, 4], "r_hhid": ["h1 ", "h1 ", "h1"], "UPI": [7.0, 8.0, 8.0],
                               "hb_02": ["Male", "FEMALE", None], "hb_04": [40, 38, None],
                               "hb_05": pd.Categorical(["head", "SPOUSE", "HEAD "])})
        read = lambda r, *more: gen.heads_2008_15(r, gen.members_2008_15(r, [(R3, "h1"), (R4, "h1"), *more]))
        members = gen.members_2008_15(roster, [(R3, "h1")])
        assert members == {(R3, "h1"): {7: ("M", 40.0), 8: ("F", 38.0)}}
        # h1 of round 4 is on no cover here, so it is left out (none is in the released files)
        assert gen.heads_2008_15(roster, members) == {(R3, "h1"): (7, "M", 40.0)}
        heads = read(roster)
        assert heads[(R3, "h1")] == (7, "M", 40.0) and heads[(R4, "h1")][:2] == (8, "")
        assert pd.isna(heads[(R4, "h1")][2])
        with pytest.raises(ValueError, match="1 households have no head"):
            read(roster.iloc[:2])
        with pytest.raises(ValueError, match="two heads"):
            read(roster.assign(hb_05="HEAD"))
        with pytest.raises(ValueError, match="a head of two households"):
            read(pd.concat([roster, roster.iloc[:1].assign(r_hhid="h2")]), (R3, "h2"))

    def test_the_moved_head(self, gen):
        # member 1 of A headed it in 2014-15; in 2019-20 he is member 3 of B-1 and heads it
        before = pd.DataFrame({"round": [4, 4, 4, 3], "r_hhid": ["A ", "A", "B", "A"], "r_id": [1, 2, 1, 2],
                               "hb_05": ["HEAD", "SPOUSE", "Head", "HEAD"]})
        now = pd.DataFrame({"sdd_hhid": ["A-2", "B-1", "B-1"], "sdd_indid": [4.0, 1.0, 3.0],
                            "hh_b05": ["HEAD", "SPOUSE", "HEAD"]})
        key = pd.DataFrame({"y4_hhid": ["A", "A", "B", ""], "indidy4": [1, 2, 1, None],
                            "sdd_hhid": ["B-1", "A-2", "B-1", "A-2"], "sdd_indid": [3, 2, 1, 4]})
        links = pd.DataFrame({"i": ["A-2", "B-1", "C-1"], "previous_i": ["A", "B", "C"]})
        out = gen.follow_moved_head(links, before, now, key, {"B-1": "A"})
        assert list(zip(out.i, out.previous_i)) == [("B-1", "A"), ("C-1", "C")]
        assert list(links.previous_i) == ["A", "B", "C"]
        for bad in ({"A-2": "A"}, {"B-1": "B"}, {"C-1": "A"}, {"B-1": "none"}):
            with pytest.raises(ValueError, match="did not head"):
                gen.follow_moved_head(links, before, now, key, bad)
        with pytest.raises(ValueError, match="did not head"):           # there, but not as head
            gen.follow_moved_head(links, before, now.assign(hh_b05=["HEAD", "HEAD", "SPOUSE"]), key, {"B-1": "A"})
        with pytest.raises(ValueError, match="no 2019-20 link"):
            gen.follow_moved_head(links.iloc[[0, 2]], before, now, key, {"B-1": "A"})
        assert gen.MOVED_HEAD == {"0503-001-001": "0502-001"}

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

#: The head has the number of the head before, but another sex or age.  Linked by the
#: maintainer's decision of 2026-12-24.  {household: (household before, others in both)}
EIGHT = {(R3, "0658-001"): ((R2, "0605012004003902"), 3), (R3, "2304-001"): ((R2, "1401010022000903"), 8),
         (R3, "2380-001"): ((R2, "1403016002032906"), 1), (R3, "2821-001"): ((R2, "1707012001001603"), 8),
         (R3, "2998-001"): ((R2, "1805007004040306"), 1), (R3, "3531-001"): ((R2, "5301013012008408"), 1),
         (R4, "0546-001"): ((R3, "2428-006"), 3), (R4, "0643-001"): ((R3, "2879-006"), 6)}


def test_the_eight_with_another_sex_or_age(updated):
    served = lambda k: updated[k[0]].get(k[1], k[1])
    assert {k: served(k) for k in EIGHT} == {k: served(p) for k, (p, _) in EIGHT.items()}
    # Their later rounds go with them.
    assert served((R3, "2380-001")) == served((R4, "0531-001")) == served(("2019-20", "0531-001-001"))
    assert served((R4, "0643-001")) == served(("2019-20", "0643-001-001")) == "2879-006"


def test_the_moved_head_of_2019_20(updated):
    """The head of 0502-001 heads 0503-001-001 in 2019-20 and takes the id along (@ligon,
    2026-12-24).  The household that had it has its own number, and nobody the other id."""
    served = lambda t, h: updated[t].get(h, h)
    assert served(R4, "0502-001") == served("2019-20", "0503-001-001") == "13010020030145"
    assert "0502-001-002" not in updated["2019-20"]
    assert served(R4, "0503-001") == "1301002003014503"
    for t in ("2019-20", "2020-21"):
        assert "1301002003014503" not in updated[t].values()
    assert "13010020030145" not in updated["2020-21"].values()


def test_the_committed_map(updated, panel):
    assert {t: len(m) for t, m in updated.items()} == {
        R2: 3077, R3: 3676, R4: 735, "2019-20": 906, "2020-21": 3042}
    for wave, m in updated.items():
        assert len(set(m.values())) == len(m), wave
        assert not _walk_partition(m)[2], wave
    prefixed = {h: i for h, i in updated[R3].items() if i.startswith("Y3-")}
    assert len(prefixed) == 15 and all(i == f"Y3-{h}" for h, i in prefixed.items())
    # A 2012-13 household's own prefixed number is no link: updated_ids has it, panel_ids
    # does not.  Handed on to 2014-15 it is one.
    assert {t for t, m in updated.items() if any(i.startswith("Y3-") for i in m.values())} == {R3, R4, "2019-20"}
    links = {f"{t},{h}": i for t, m in updated.items() if t != R2 for h, i in m.items()
             if not (t == R3 and h in prefixed)}
    assert links == {k: v.split(",", 1)[1] for k, v in panel.items()}


def test_the_examples_of_the_ledger(updated):
    served = lambda t, h: updated[t].get(h, h)
    # A split-off of 2010-11 keeps its id in every later round.
    assert served(R2, "5502018021006807") == served(R3, "3923-001") == "5502018021006807"
    assert served(R3, "0003-010") == served(R4, "0004-001") == "0003-010"
    # 0059-001 had the id of its 2008-09 household, and another one in 2010-11.
    assert served(R2, "0104031001017402") == served(R3, "0059-001") == "0104031001017402"
    # Two that changed places, and a household its parent's former head has joined.
    assert served(R3, "1604-001") == served(R2, "0902016003011501") == "09020160030115"
    assert served(R3, "1605-001") == served(R2, "0902016003011502") == "0902016003011502"
    assert served(R4, "0414-001") == served(R3, "1832-005") == "1832-005"
    # She lived alone as head of 0701008005002403 in 2010-11.
    assert served(R3, "0771-001") == served(R2, "0701008005002403") == "0701008005002403"
    # A reused number, and its unrelated 2014-15 and 2020-21 namesake.
    assert served(R3, "0072-003") == "Y3-0072-003"
    assert served(R3, "1062-001") == served(R2, "0702009028005405") == "0702009028005405"
    assert served(R4, "1062-001") == served("2020-21", "1062-001-01") == "1062-001"
    # An id that had passed to a split-off.
    assert served(R3, "0879-001") == "07010163570065"
    assert served(R4, "0214-001") == served("2019-20", "0214-001-001") == served(R3, "0880-001") \
        == "0701016357006503"
    # The rightful continuation.
    assert served(R3, "2947-001") == "18030050020492" and served(R3, "2948-001") != "18030050020492"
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

    def test_every_link_to_the_next_holder_shares_a_person(self, updated, households, persons):
        links = self.links(updated, households, persons)
        assert {k: len(v) for k, v in links.items()} == {
            (R1, R2): 3077, (R2, R3): 3635, (R3, R4): 725, (R1, R3): 4, (R2, R4): 2, (R1, R4): 2,
            (R4, "2019-20"): 906, (R4, "2020-21"): 3042}
        assert not [(i, pair) for v in links.values() for i, pair, n in v if not n]

    def test_the_id_follows_the_head(self, updated):
        """Every household whose one head headed a household of the round before has its id.
        Sex or age contradicts the person number in 22 of them from 2012-13 on; the
        maintainer linked the eight below on 2026-12-24, the others were linked before."""
        b = _read("2008-15/Data/upd4_hh_b.dta")
        b = b[b["hb_05"].astype(str).str.strip().str.upper() == "HEAD"]
        heads = [b[b["round"] == n].assign(h=lambda d: d["r_hhid"].str.strip()).set_index("UPI") for n in (1, 2, 3, 4)]
        assert all(d.index.is_unique and d.h.is_unique for d in heads)
        served = lambda t, h: updated.get(t, {}).get(h, h)
        same, against = {}, set()
        for n, (x, y) in enumerate(pairwise(heads), start=1):
            d = x.join(y, how="inner", lsuffix="_x", rsuffix="_y")
            for h, k, sx, sy, ax, ay in zip(d.h_x, d.h_y, d.hb_02_x.astype(str), d.hb_02_y.astype(str), d.hb_04_x, d.hb_04_y):
                assert served(ROUNDS[n - 1], h) == served(ROUNDS[n], k), (h, k)
                same[ROUNDS[n]] = same.get(ROUNDS[n], 0) + 1
                if n > 1 and (sx != sy or abs(ay - ax - 2) > 10):
                    against.add((ROUNDS[n], k))
        assert same == {R2: 3010, R3: 3571, R4: 718}
        assert len(against) == 22 and against > EIGHT.keys()

    def test_the_heads_of_2014_15_keep_their_id(self, updated, persons):
        """Of the heads of 2019-20 and 2020-21 who headed a household in 2014-15, all have
        its id.  A person is looked up by household and member number in the key."""
        b = _read("2008-15/Data/upd4_hh_b.dta")
        b = b[(b["round"] == 4) & (b["hb_05"].astype(str).str.strip().str.upper() == "HEAD")]
        number = lambda s: pd.to_numeric(s, errors="coerce")
        headed = set(zip(b["r_hhid"].str.strip(), number(b["r_id"])))
        served = lambda t, h: updated.get(t, {}).get(h, h)
        found = {}
        for t, roster, key, h, m in (
                ("2019-20", "2019-20/Data/HH_SEC_B.dta", "2019-20/Data/npssdd.panel.key.dta", "sdd_hhid", "sdd_indid"),
                ("2020-21", "2020-21/Data/hh_sec_b.dta", "2020-21/Data/npsy5.panel.key.dta", "y5_hhid", "indidy5")):
            r, k = _read(roster), _read(key)
            r = r[r["hh_b05"].astype(str).str.strip().str.upper() == "HEAD"]
            heads = set(zip(r[h].astype(str).str.strip(), number(r[m])))
            found[t] = [(served(R4, a), served(t, c)) for a, i, c, n in zip(
                k["y4_hhid"].astype(str).str.strip(), number(k["indidy4"]), k[h].astype(str).str.strip(), number(k[m]))
                if (a, i) in headed and (c, n) in heads]
        assert {t: len(x) for t, x in found.items()} == {"2019-20": 813, "2020-21": 2692}
        assert not [x for v in found.values() for x in v if x[0] != x[1]]
        # The two people he lived with are in 0502-001-002, which has lost the id.
        sdd = persons[1]
        assert len(sdd[(R4, "0502-001")] & sdd[("2019-20", "0502-001-002")]) == 2
        assert len(sdd[(R4, "0502-001")] & sdd[("2019-20", "0503-001-001")]) == 1

    def test_another_person_is_in_both_of_the_eight(self, persons):
        """Three of the eight links rest on one other person."""
        assert {k: len(persons[0][k] & persons[0][p]) - 1 for k, (p, _) in EIGHT.items()} == {
            k: n for k, (_, n) in EIGHT.items()}

    def test_the_oracle_sees_the_two_old_faults(self, updated, households, persons):
        """Put back a reused number, a slipped id, 0771-001 and the 2020-21 family: all are found."""
        old = {t: dict(m) for t, m in updated.items()}
        del old[R3]["0072-003"]
        old[R3]["0771-001"] = "07010080050024"
        old[R3]["0825-001"] = "07010100710045"
        old["2020-21"].pop("2450-001-01")
        old["2020-21"]["2446-001-03"] = "2450-001"
        nobody = {i for v in self.links(old, households, persons).values() for i, _, n in v if not n}
        assert nobody == {"07010080050024", "0072-003", "07010100710045", "2450-001"}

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
