"""Issue 2425: Uganda's 2013-14 and 2015-16 households are linked by the survey's person numbers.

``GSEC1.HHID_old`` of 2013-14 is positional: the NN-th entry of the family's sorted list of earlier ids, not the household's own
earlier id.  Read as a link it was wrong for 215 households of 2013-14, and 2015-16's reused split number was wrong for 60.
``Uganda/_/panel_ids.py`` holds the rule approved by the maintainer on 2026-12-24.

``TestCommittedFiles`` and ``TestTheRule`` need no microdata.  ``TestAgainstTheFiles`` looks every person up again with its own
code, so a crosswalk regenerated from the recorded numbers, or by a changed rule, fails here.  ``TestServed`` reads built tables.
"""
from __future__ import annotations

import collections
import csv
import importlib.util
import json
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Uganda" / "_"
ROUNDS = ("2013-14", "2015-16", "2018-19", "2019-20")
KEPT_BY_DECISION = "H22110-04-01"
#: Recorded links replaced and dropped, and links added: 2013-14, then 2015-16.
REPLACED, DROPPED, DROPPED_NOBODY, ADDED = (197, 52), (17, 6), (0, 4), (32, 55)
# The three approved groups among 66 households on AGSEC1 alone.
SAME_HEAD, OTHER_HEAD, NO_NUMBERS = 43, 12, 2
FARM_COVER = SAME_HEAD + OTHER_HEAD + NO_NUMBERS
#: The former head remains, and two new members come from another household.
KEPT_FOR_THE_HEAD = "H2971002"
#: 2015-16 households whose recorded link was dropped, and those who hold the people (None: they are in a household with a link of its own).
MOVED = {"H1290502": "H1290503", "H2560904": "H2560903", "H2620602": "H2620603", "H1950402": None}
GONE, GUEST = {6, 7, 10}, 5          # h2q7: left more than six months ago, left permanently, deceased; a guest


def _generator():
    """``_/panel_ids.py`` as a module: its reads and writes sit under ``if __name__ == '__main__'``."""
    spec = importlib.util.spec_from_file_location("uganda_panel_ids_for_test", C_DIR / "panel_ids.py")
    module = importlib.util.module_from_spec(spec)
    path = list(sys.path)
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = path
    return module


def _updated():
    return json.loads((C_DIR / "updated_ids.json").read_text(encoding="utf-8"))


def _table():
    with open(C_DIR / "evidence" / "household_links.csv", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


class TestCommittedFiles:

    def test_the_rename_is_safe_for_a_single_pass(self):
        updated = _updated()
        assert set(updated) == set(ROUNDS)
        for wave, ids in updated.items():
            moved = {k: v for k, v in ids.items() if k != v}
            assert not set(moved) & set(moved.values()), wave
            assert len(set(ids.values())) == len(ids), wave

    def test_the_link_table_is_the_crosswalk(self):
        updated, rows = _updated(), _table()
        before = {"2013-14": {}, "2015-16": updated["2013-14"], "2018-19": updated["2015-16"]}
        assert len({(r["round"], r["household"]) for r in rows}) == len(rows)
        for r in rows:
            assert updated[r["round"]].get(r["household"], r["household"]) == r["served_id"], r
        for r in rows:
            if r["linked_to"]:      # the earlier household's own served id, or that id with a split suffix
                earlier = before[r["round"]].get(r["linked_to"], r["linked_to"])
                assert r["served_id"] == earlier or r["served_id"].rsplit("_", 1)[0] == earlier, r

    def test_every_link_is_where_most_known_members_come_from(self):
        wrong = [r["household"] for r in _table() if r["linked_to"] and int(r["from_linked"]) < int(r["from_most"])]
        assert wrong == [KEPT_BY_DECISION, KEPT_FOR_THE_HEAD]

    def test_no_link_rests_on_one_person_who_was_not_the_head(self):
        weak = [r for r in _table() if r["linked_to"] and r["linked_to"] != r["recorded"]
                and int(r["from_linked"]) == 1 and r["former_head"] != "here" and int(r["earlier_people"]) > 2]
        assert weak == []

    def test_the_counts(self):
        gen = _generator()
        got = collections.Counter((r["round"], r["decision"]) for r in _table())
        for wave, expected in gen.EXPECTED.items():
            assert {d: got[wave, d] for d in expected} == expected
        for i, wave in enumerate(("2013-14", "2015-16")):
            assert tuple(got[wave, d] for d in (gen.REPLACED, gen.DROPPED, gen.DROPPED_NOBODY, gen.ADDED)) == (
                REPLACED[i], DROPPED[i], DROPPED_NOBODY[i], ADDED[i])
        assert tuple(got["2018-19", d] for d in (gen.FARM_COVER, gen.FARM_COVER_HEAD, gen.FARM_COVER_AGES)) == (
            SAME_HEAD, OTHER_HEAD, NO_NUMBERS)

    def test_a_dropped_household_keeps_a_number_no_other_household_has(self):
        gen, updated = _generator(), _updated()
        other = {v for w in ("2013-14", "2015-16") for k, v in updated[w].items() if k != v} | set(updated["2013-14"])
        for r in _table():
            if r["decision"] in (gen.DROPPED, gen.DROPPED_NOBODY):
                assert r["served_id"] == r["household"] and not r["linked_to"] and r["served_id"] not in other - {r["household"]}, r

    def test_the_id_moves_to_the_household_holding_the_people(self):
        """Four recorded links into 2015-16 with nobody known, whose former head is in another household."""
        gen, rows = _generator(), {r["household"]: r for r in _table() if r["round"] == "2015-16"}
        assert {h for h, r in rows.items() if r["decision"] == gen.DROPPED_NOBODY} == set(MOVED)
        for loser, winner in MOVED.items():
            if winner:
                r = rows[winner]
                assert (r["decision"], r["linked_to"], r["former_head"]) == (gen.ADDED, rows[loser]["recorded"], "here")
                assert r["from_linked"] == r["earlier_people"], r         # everyone who lived there
            else:
                assert rows[loser]["recorded"] not in {r["linked_to"] for r in rows.values()}
        # A duplicate number, guests and the returning head, respectively.
        for h in ("H3210402", "H1960202", "H2971002"):
            assert rows[h]["linked_to"] == rows[h]["recorded"] == h[:-2] + "-04-" + h[-2:]

    def test_the_split_suffixes_are_counted(self):
        gen, updated = _generator(), _updated()
        assert {w: sum("_" in v for v in ids.values()) for w, ids in updated.items()} == gen.SUFFIXED
        first, second = (pd.DataFrame({"household": [], "i": [], "decision": []}) for _ in range(2))
        gen.check_own_ids(first, second, updated)
        wrong = {w: dict(ids) for w, ids in updated.items()}
        wrong["2015-16"]["H1290502"] = "H12905-04-02"
        with pytest.raises(AssertionError, match="not served under its own id"):
            gen.check_own_ids(first, pd.DataFrame({"i": ["H1290502"], "decision": [gen.DROPPED_NOBODY]}), wrong)
        wrong["2015-16"]["H1290502"] = "H12905-04-02_1"
        with pytest.raises(AssertionError, match="split suffix"):
            gen.check_own_ids(first, second, wrong)

    def test_the_evidence_is_no_build_input(self):
        """Every csv directly in ``_/`` is hashed into every table; a change to the evidence alone must rebuild nothing."""
        from lsms_library.country import _BUILD_INPUT_SUFFIXES
        assert ".csv" in _BUILD_INPUT_SUFFIXES and not list(C_DIR.glob("household_links*"))

    def test_no_recorded_column_is_offered_for_these_two_rounds(self):
        """``uganda.Waves`` used to name ``HHID_old`` and the ``-05-`` to ``-04-`` rewrite."""
        waves = _generator().Waves
        assert waves["2013-14"] == () and waves["2015-16"] == ()
        assert waves["2018-19"] and waves["2019-20"]

    def test_the_rule_is_registered(self):
        from lsms_library.derivations import derivation_records, resolve_callable
        rec = derivation_records("Uganda")["Uganda::panel_ids::links-by-person-number"]
        assert rec.rows == 0 and list(rec.waves) == ["2013-14", "2015-16"]
        assert resolve_callable(rec.function).__name__ == "link" and callable(resolve_callable(rec.inputs))
        rec = derivation_records("Uganda")["Uganda::panel_ids::farm-cover-links"]
        assert rec.rows == 0 and list(rec.waves) == ["2018-19"]
        assert resolve_callable(rec.function).__name__ == "farm_cover_links" and callable(resolve_callable(rec.inputs))


# ---------------------------------------------------------------------------
def _people(rows, wave="before"):
    """``household: 'a* b c- d?'`` with ``*`` the head, ``-`` someone who has left and ``?`` a guest."""
    out = [(wave, h, p.strip("*-?"), "*" in p, "-" not in p, "?" in p, 0) for h, ps in rows.items() for p in ps.split()]
    d = pd.DataFrame(out, columns=["wave", "household", "person", "head", "here", "guest", "order"])
    return d.assign(order=range(len(d)))


def _link(before, recorded, now, kept=()):
    gen = _generator()
    earlier = gen.Earlier(_people(before), "before")
    table = gen.link(list(now), [recorded.get(h, "") for h in now], _people(now, "now"), earlier, kept)
    return gen, table.set_index("household")


class TestTheRule:
    """Two or three made-up households each."""

    def test_the_people_beat_the_recorded_number(self):
        gen, t = _link({"X": "a* b c", "Y": "d* e f"}, {"H": "Y"}, {"H": "a* b c"})
        assert tuple(t.loc["H", ["linked_to", "decision", "former_head"]]) == ("X", gen.REPLACED, "here")

    @pytest.mark.parametrize("now, why", [("a* d", "a tie"), ("new* baby", "nobody known")])
    def test_a_tie_or_nobody_keeps_the_recorded_number(self, now, why):
        _, t = _link({"X": "a* b c", "Y": "d* e f"}, {"H": "Y"}, {"H": now})
        assert t.loc["H", "linked_to"] == "Y", why

    def test_a_household_stays_with_its_former_head_whoever_joined(self):
        gen, t = _link({"X": "a* b c d", "Y": "e*"}, {"H": "Y", "K": "X"}, {"H": "e* b c", "K": "a* d"})
        assert tuple(t.loc["H", ["linked_to", "decision"]]) == ("Y", gen.KEPT_HEAD)
        _, t = _link({"X": "a* b c d", "Y": "e*"}, {"H": "Y", "K": "X"}, {"H": "e b* c", "K": "a* d"})
        assert t.loc["H", "linked_to"] == "X"                           # present but no longer the head

    def test_a_household_last_listed_earlier_does_not_hold_its_head(self):
        """The head of H06104-04-03 appeared under a new number with the other members."""
        gen = _generator()
        earlier = gen.Earlier(pd.concat([_people({"Y": "e*"}, "a round before"), _people({"X": "a* b c d"}, "before")]), "before")
        t = gen.link(["H"], ["Y"], _people({"H": "e* b c"}, "now"), earlier)
        assert tuple(t.loc[0, ["linked_to", "decision"]]) == ("X", gen.REPLACED)

    def test_guests_do_not_count(self):
        gen, t = _link({"X": "a* b c d", "Y": "e* f"}, {"H": "Y", "K": "X"}, {"H": "f* b? c?", "K": "a* d"})
        assert tuple(t.loc["H", ["linked_to", "decision", "known"]]) == ("Y", gen.KEPT, 1)
        _, t = _link({"X": "a* b c d"}, {"H": "X"}, {"H": "new*", "K": "a? new2*"})
        assert t.loc["H", "linked_to"] == "X"                           # the former head only visits K

    def test_nobody_known_loses_the_link_to_the_household_with_the_former_head(self):
        gen, t = _link({"X": "a* b"}, {"H": "X"}, {"H": "new*", "K": "a* b"})
        assert tuple(t.loc["H", ["linked_to", "decision"]]) == ("", gen.DROPPED_NOBODY)
        assert tuple(t.loc["K", ["linked_to", "decision"]]) == ("X", gen.ADDED)
        _, t = _link({"X": "a* b", "Y": "c* d"}, {"H": "X", "K": "Y"}, {"H": "new*", "K": "c* d a"})
        assert t.loc["H", "linked_to"] == "" and t.loc["K", "linked_to"] == "Y"      # K has a link of its own: nobody carries X

    def test_one_person_who_was_not_the_head_makes_no_link(self):
        gen, t = _link({"X": "a* b c", "Y": "d* e f"}, {"H": "Y", "K": "Y"}, {"H": "b*", "K": "a*"})
        assert tuple(t.loc["H", ["linked_to", "decision"]]) == ("", gen.DROPPED)
        assert tuple(t.loc["K", ["linked_to", "decision"]]) == ("X", gen.REPLACED)      # the head alone is enough

    def test_a_kept_decision_overrides_the_people(self):
        _, t = _link({"X": "a* b c", "Y": "d* e f"}, {"H": "Y"}, {"H": "a* b c d"}, kept=("H",))
        assert t.loc["H", "linked_to"] == "Y"

    def test_a_missing_link_needs_the_head_or_half_the_people(self):
        before = {"X": "a* b c d", "Y": "e* f g h"}
        gen, t = _link(before, {}, {"H": "a* new", "K": "f*"})
        assert tuple(t.loc["H", ["linked_to", "decision"]]) == ("X", gen.ADDED)
        assert t.loc["K", "linked_to"] == ""                            # one of four, the head found nowhere
        _, t = _link(before, {}, {"K": "f* g"})
        assert t.loc["K", "linked_to"] == "Y"                           # two of four, the head found nowhere
        _, t = _link(before, {}, {"K": "f* g h", "L": "e*", "M": "a*"})
        assert t.loc["K", "linked_to"] == "" and t.loc["L", "linked_to"] == "Y"        # the head is in another household

    def test_a_missing_link_is_not_made_to_a_household_already_carried(self):
        gen, t = _link({"X": "a* b c d"}, {"H": "X"}, {"H": "b* c d", "K": "a*"})
        assert t.loc["H", "linked_to"] == "X" and t.loc["K", "decision"] == gen.CLAIMED

    def test_someone_who_left_does_not_hold_the_id(self):
        """The head is on K's list but marked as gone: K does not hold the former head."""
        _, t = _link({"X": "a* b c d e f"}, {}, {"K": "a*- b"})
        assert t.loc["K", "former_head"] == "not found" and t.loc["K", "linked_to"] == ""

    def test_the_household_with_the_former_head_takes_the_plain_id(self):
        gen, t = _link({"X": "a* b c d"}, {"H": "X", "K": "Z"}, {"H": "b* c d", "K": "a*"})
        assert list(t["linked_to"]) == ["X", "X"]
        assert list(gen.claim_order(t.reset_index())["household"]) == ["K", "H"]

    def test_without_the_head_the_right_recorded_link_goes_first(self):
        gen, t = _link({"X": "a* b c d e"}, {"H": "Z", "K": "X"}, {"H": "b* c d", "K": "e*"})
        assert list(t["linked_to"]) == ["X", "X"]
        assert list(gen.claim_order(t.reset_index())["household"]) == ["K", "H"]

    def test_age_evidence_requires_residents_and_no_person_numbers(self, monkeypatch):
        gen = _generator()
        # H and K have the same age evidence, but K has an unmatched person
        # number. L has no residents to compare. M has the wrong age gap.
        farm = pd.DataFrame({"household": list("HKLM"), "recorded": list("XYZW"), "named_twice": False})
        old = pd.DataFrame({"i": list("XYW"), "person": list("abc"), "h2q3": 1, "h2q4": 1, "h2q7": 1, "h2q8": 20})
        new = pd.DataFrame({"household": list("HKM"), "person": ["", "unmatched", ""],
                            "h2q3": 1, "h2q4": 1, "h2q7": 1, "h2q8": [23, 23, 25]})
        monkeypatch.setattr(gen, "_farm_cover", lambda: (farm, old, new))
        got = gen.farm_cover_links().set_index("household")
        assert got["decision"].to_dict() == {"H": gen.FARM_COVER_AGES}
        assert got.at["H", "linked_to"] == "X"

    def test_an_id_given_twice_is_refused(self):
        gen = _generator()
        with pytest.raises(AssertionError, match="under one id"):
            gen.check({"2013-14": {"A": "X", "B": "X"}}, {"2013-14": ["A", "B"]})
        with pytest.raises(AssertionError, match="both renamed and a target"):
            gen.check({"2013-14": {"A": "B", "B": "C"}}, {"2013-14": ["A", "B"]})


# ---------------------------------------------------------------------------
def _raw(path):
    return get_dataframe(countries_root() / "Uganda" / path, convert_categoricals=False)


def _s(v):
    if pd.isna(v):
        return ""
    v = str(int(v)) if isinstance(v, float) else str(v).strip()
    return "" if v == "." else v


@pytest.mark.requires_s3
class TestAgainstTheFiles:

    @pytest.fixture(scope="class")
    def homes(self):
        """person -> (household where last listed), 2011-12 first; present, then guest, then left.  Own code."""
        lists = {}
        for wave in ("2005-06", "2009-10", "2010-11", "2011-12"):
            r = _raw(f"{wave}/Data/GSEC2.dta")
            status = r["h2q7"] if wave != "2005-06" else pd.Series(1, index=r.index)
            lists[wave] = [(_s(p), _s(h), 2 if pd.isna(q) or int(q) in GONE else 1 if q == 5 else 0)
                           for p, h, q in zip(r["PID"], r["HHID"], status)]
        home = {}
        for waves in (["2011-12"], ["2010-11", "2009-10", "2005-06"]):
            for want in (0, 1, 2):
                for wave in waves:
                    for p, h, got in lists[wave]:
                        if got == want and p:
                            home.setdefault(p, h)
        return home

    @staticmethod
    def _present(status):
        return not pd.isna(status) and int(status) not in GONE

    @staticmethod
    def _check(links, people, home):
        """The households whose link is not where most of their known members come from."""
        members = collections.defaultdict(collections.Counter)
        for h, p in people:
            if p in home:
                members[h][home[p]] += 1
        return sorted(h for h, old in links.items() if members[h] and members[h][old] < max(members[h].values()))

    def _links(self, wave):
        return {r["household"]: r["linked_to"] for r in _table() if r["round"] == wave and r["linked_to"]}

    def test_no_link_into_2013_14_is_contradicted_by_the_people(self, homes):
        r = _raw("2013-14/Data/GSEC2.dta")
        people = [(_s(h), _s(p)) for h, p in zip(r["HHID"], r["PID_Old"])]
        links = self._links("2013-14")
        assert len(links) == 1848
        assert self._check(links, people, homes) == [KEPT_BY_DECISION]
        # The positive control: the recorded column, through the same lookup.
        cover = _raw("2013-14/Data/GSEC1.dta")
        recorded = {_s(h): _s(o) for h, o in zip(cover["HHID"], cover["HHID_old"]) if _s(o)}
        assert len(recorded) == 1833
        assert len(self._check(recorded, people, homes)) == 215

    def test_no_link_into_2015_16_is_contradicted_by_the_people(self):
        old = _raw("2013-14/Data/GSEC2.dta")
        seen = collections.Counter(_s(p) for p in old["PID"])
        home = {_s(p): _s(h) for p, h in zip(old["PID"], old["HHID"]) if seen[_s(p)] == 1}
        r, cover = _raw("2015-16/Data/gsec2.dta"), _raw("2015-16/Data/gsec1.dta")
        number = {_s(i): _s(h) for i, h in zip(cover["HHID"], cover["hh"])}
        people = [(_s(h), _s(p)) for h, p, q in zip(r["hh"], r["pid"], r["h2q7"]) if q != GUEST]
        links = {number[i]: old_id for i, old_id in self._links("2015-16").items()}
        assert len(links) == 2917
        assert [i for i, h in number.items() if h in self._check(links, people, home)] == [KEPT_FOR_THE_HEAD]
        names = set(home.values())
        recorded = {h: h.replace("-05-", "-04-") for h in number.values() if h.replace("-05-", "-04-") in names}
        assert len(self._check(recorded, people, home)) == 59

    def test_the_farm_cover_links(self):
        """The 2018-19 households on ``AGSEC1`` and not on ``GSEC1``: linked only where the people bear the farm cover out."""
        old, before = _raw("2015-16/Data/gsec2.dta"), _raw("2015-16/Data/gsec1.dta")
        ids = {_s(h): _s(i) for h, i in zip(before["hh"], before["HHID"])}
        at, heads = collections.defaultdict(set), {}
        past, present = collections.defaultdict(list), collections.defaultdict(list)
        for row in old.itertuples():
            if self._present(row.h2q7) and row.h2q7 != GUEST:
                previous = ids[_s(row.hh)]
                past[previous].append((row.h2q3, row.h2q8))
                if _s(row.pid):
                    at[_s(row.pid)].add(previous)
                    if row.h2q4 == 1:
                        heads.setdefault(previous, (_s(row.pid), row.h2q3))
        now = collections.defaultdict(list)
        numbered = set()
        for row in _raw("2018-19/Data/GSEC2.dta").itertuples():
            h, p = _s(row.hhid), _s(row.pid_unps)
            if p:
                numbered.add(h)
            if row.h2q7 != GUEST:
                now[h].append((p, row.h2q3, row.h2q4 == 1 and self._present(row.h2q7)))
                if self._present(row.h2q7):
                    present[h].append((row.h2q3, row.h2q8))
        cover, farm = _raw("2018-19/Data/GSEC1.dta"), _raw("2018-19/Data/AGSEC1.dta")
        on_cover, claimed = {_s(h) for h in cover["hhid"]}, {_s(h) for h in cover["t0_hhid"]}
        only = {_s(h): _s(o) for h, o in zip(farm["hhid"], farm["t0_hhid"]) if _s(h) not in on_cover}
        assert len(only) == 66
        counts = collections.Counter(only.values())
        assert sum(named not in set(ids.values()) for named in only.values()) == 8
        assert set(only.values()) & claimed & set(ids.values()) == {"H2620907"}
        same, other, ages, another_sex = {}, {}, {}, []
        for h, named in only.items():
            if named not in past or named in claimed or counts[named] != 1:
                continue
            known = [at[p] for p, _, _ in now[h] if p in at]
            head = [(p, sex) for p, sex, is_head in now[h] if is_head]
            if known and all(x == {named} for x in known):
                if heads.get(named) in head:
                    same[h] = named
                else:
                    other[h] = named
                    if named in heads and heads[named][0] in {p for p, _ in head}:
                        another_sex.append(named)
            elif h not in numbered:
                a, b = sorted(past[named]), sorted(present[h])
                if a and len(a) == len(b) and all(s == t and 2 <= y - x <= 4 for (s, x), (t, y) in zip(a, b)):
                    ages[h] = named
        assert (len(same), len(other), len(ages)) == (SAME_HEAD, OTHER_HEAD, NO_NUMBERS)
        assert another_sex == ["H2610701"]
        assert set(other.values()) == set("H3530401 H3820801 H3820601 H3030801 H1310802 H2340402 H3770202 "
                                         "H3070304 H3691002 H3040402 H2610701 H0480401".split())
        assert set(ages.values()) == {"H4110101", "H4190102"}
        assert same | other | ages == self._links("2018-19")
        gen = _generator()
        evidence = {r["household"]: r["decision"] for r in _table() if r["round"] == "2018-19"}
        for group, why in ((same, gen.FARM_COVER), (other, gen.FARM_COVER_HEAD), (ages, gen.FARM_COVER_AGES)):
            assert {h for h, reason in evidence.items() if reason == why} == set(group)
        assert set(only) - set(evidence) == set(only) - set(_updated()["2018-19"])

    def test_hhid_old_is_the_position_in_the_familys_list(self):
        """Why the column is no link.  A 2013-14 id is ``H<family>-04-<NN>``; the family's list is every id of 2005-06 to 2011-12 that holds
        the family's ten-digit first id, sorted as text; ``HHID_old`` is its NN-th entry, blank past the end."""
        waves = ("2005-06", "2009-10", "2010-11", "2011-12")
        covers = {_s(x) for w in waves for x in _raw(f"{w}/Data/GSEC1.dta")["HHID"]}
        ids = covers | {_s(x) for w in waves for x in _raw(f"{w}/Data/GSEC2.dta")["HHID"]}
        first = {x for x in covers if len(x) == 10}

        def family(x):
            return next((x[k:k + 10] for k in ((0, 2) if len(x) % 2 == 0 else (1, 3)) if x[k:k + 10] in first),
                        next((x[k:k + 10] for k in range(4) if x[k:k + 10] in first), ""))

        lists = collections.defaultdict(list)
        for x in sorted(ids):
            lists[family(x)].append(x)
        cover = _raw("2013-14/Data/GSEC1.dta")
        rows = [(_s(h), _s(o)) for h, o in zip(cover["HHID"], cover["HHID_old"])]
        of = {h[1:6]: family(o) for h, o in rows if o}
        held = [(lists[of[h[1:6]]] + [""] * 99)[int(h[-2:]) - 1] == o for h, o in rows if h[1:6] in of]
        assert (sum(held), len(held)) == (2074, 2076)

    def test_the_generator_gives_the_committed_files(self):
        gen = _generator()
        first, second, farm = gen.links_2013_14(), gen.links_2015_16(), gen.farm_cover_links()
        panel, updated = gen.crosswalk(first, second, farm)
        assert updated == _updated()
        assert {",".join(k): ",".join(v) for k, v in panel.data.items()} == json.loads((C_DIR / "panel_ids.json").read_text())
        made = gen.evidence(first, second, farm, updated).to_csv(index=False).replace("\r\n", "\n")
        assert made == (C_DIR / "evidence" / "household_links.csv").read_text(encoding="utf-8")

    def test_the_registered_inputs_are_the_changed_links(self):
        C = ll.Country("Uganda")
        for i, wave in enumerate(("2013-14", "2015-16")):
            d = C.derivation_inputs("Uganda::panel_ids::links-by-person-number", wave=wave)
            assert set(d.index.get_level_values("t")) == {wave}
            assert d.index.get_level_values("i").nunique() == REPLACED[i] + DROPPED[i] + DROPPED_NOBODY[i] + ADDED[i]
        d = C.derivation_inputs("Uganda::panel_ids::farm-cover-links").reset_index()
        assert len(d) == 370 and d["i"].nunique() == FARM_COVER
        known = d[d["home"].notna()]
        assert set(d["i"]) == {_updated()["2018-19"][h] for h in self._links("2018-19")}
        assert (known["home"] == known["t0_hhid"]).all() and len(known) == 259
        gen = _generator()
        assert d.groupby("decision")["home"].count().to_dict() == {
            gen.FARM_COVER: 213, gen.FARM_COVER_HEAD: 46, gen.FARM_COVER_AGES: 0}
        unnumbered = d.loc[d.decision == gen.FARM_COVER_AGES]
        assert "h2q8" in d and len(unnumbered) == 9 and unnumbered["pid_unps"].map(_s).eq("").all()


@pytest.mark.requires_s3
class TestServed:

    @pytest.fixture(scope="class")
    def ids(self):
        """{table: {round: served household ids}}.  Two tables the library renames and two whose scripts rename for themselves."""
        C = ll.Country("Uganda")
        out = {}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            for name in ("sample", "household_roster", "shocks", "interview_date"):
                x = getattr(C, name)().reset_index()[["t", "i"]].drop_duplicates()
                out[name] = {w: set(g["i"]) for w, g in x.groupby("t")}
        return out

    def test_every_table_serves_the_renamed_id(self, ids):
        updated = _updated()
        for name, by_round in ids.items():
            for wave in ROUNDS:
                old = {k for k, v in updated[wave].items() if k != v}
                assert not by_round[wave] & old, (name, wave)

    def test_the_tables_agree_on_the_households(self, ids):
        for wave in ROUNDS:
            for name in ("shocks", "interview_date"):
                assert ids[name][wave] <= ids["sample"][wave] | ids["household_roster"][wave], (name, wave)

    def test_a_repaired_household_is_followed(self, ids):
        """4083000206 was cut off after 2013-14: nine of its ten people are H2850602 of 2015-16, which was served as H28506-04-02."""
        row = next(r for r in _table() if r["round"] == "2015-16" and r["household"] == "H2850602")
        assert (row["linked_to"], row["people"], row["from_linked"], row["earlier_people"]) == ("H28506-04-01", "9", "9", "10")
        for table in ("sample", "household_roster"):
            for wave in ("2005-06", "2009-10", "2011-12", "2013-14", "2015-16", "2018-19", "2019-20"):
                assert "4083000206" in ids[table][wave], (table, wave)
                assert "H28506-04-02" not in ids[table][wave], (table, wave)

    def test_the_farm_cover_links_are_served(self, ids):
        """The cover lacks a location and weights. The roster and sample both include all 66 households."""
        rows = [r for r in _table() if r["round"] == "2018-19"]
        assert len(rows) == FARM_COVER
        for table in ("household_roster", "sample"):
            for r in rows:
                assert r["served_id"] in ids[table]["2018-19"] and r["household"] not in ids[table]["2018-19"], r
                assert r["served_id"] in ids[table]["2015-16"], r
        assert len(set.intersection(*ids["household_roster"].values())) == 1223
        cover, farm = _raw("2018-19/Data/GSEC1.dta"), _raw("2018-19/Data/AGSEC1.dta")
        served = _updated()["2018-19"]
        farm_only = {served.get(h, h) for h in set(farm["hhid"]) - set(cover["hhid"])}
        assert len(farm_only) == 66
        assert farm_only <= ids["household_roster"]["2018-19"]
        sample = ll.Country("Uganda").sample().xs("2018-19", level="t").loc[list(farm_only)]
        assert len(sample) == 66 and sample["v"].astype(str).str.startswith("unlocated-").all()
        assert sample[["ea", "weight", "panel_weight"]].isna().all().all()
