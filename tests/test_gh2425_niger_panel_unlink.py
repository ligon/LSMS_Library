"""GH #2425: a Niger 2021-22 household with nobody left from the 2018-19 list has its
own id, and five households go by their people and not by their number.

EHCVM only.  Both waves build ``i`` = ``'E_...'`` from ``(grappe, menage)``, so a recurring
number is one id string.  The 2021-22 cover flags 5,055 households "Ménage panel".
Maintainer, 2026-12-24: a household is linked if the survey marks it as a repeat and at
least one earlier member remains.  The 26 whose whole pre-loaded roster is gone, and the one
without a pre-loaded roster, get an ``E2_`` id in every 2021-22 table.  95-11, 104-2 and
479-11 are linked to the 2018-19 household whose people they have, and 104-10, whose number
that takes, gets an ``E2_`` id too, and so does 100-10, whose two people are not those of
2018-19 though recorded as "still a member".  The other 5,023 are listed in ``panel_ids.json`` under
their own number, the 460 for which the cover records none included.  So are two unflagged
households whose cover records their 2018-19 number; they get that id.  Three more unflagged ones are
linked by their people (``tests/test_gh2425_ehcvm_people_links.py``).  No 2021-22 household
outside ``panel_ids.json`` may share an id with a 2018-19 household.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) re-derives the classes with its own rule, recounts
who matches whom in the raw rosters, and reads the served tables.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
import warnings
from collections import Counter

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import IdWalkError, _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Niger"
OLD, NEW = "2018-19", "2021-22"
PREFIX = "E2_"
RECORDED, SAME_NUMBER, LEFT, BLANK = 4563, 460, 26, 1
#: Linked by their people (maintainer, 2026-12-24); and the one whose number that takes.
PEOPLE = {"E_95011": "E_95004", "E_104002": "E_104010", "E_479011": "E_479006"}
DISPLACED = "E_104010"
#: Not linked by name (maintainer, 2026-12-24): two other people, recorded as still members.
OTHER = "E_100010"
#: Against the flag, under a new number (maintainer, 2026-12-24).
RENUMBERED = {"E_456024": "E_456008", "E_464023": "E_464007"}
#: Marked as new by the survey, linked by their people (maintainer, 2026-12-24).
FOUND = {"E_221018": "E_221009", "E_221019": "E_221003", "E_221020": "E_221012"}
LINKED = RECORDED + SAME_NUMBER + len(RENUMBERED) + len(PEOPLE) + len(FOUND)
OWN = LEFT + BLANK + 2
KEYS = {"all-preloaded-left-not-linked": LEFT, "no-preloaded-roster-not-linked": BLANK,
        "panel-flag-same-number-linked": SAME_NUMBER,
        "recorded-number-against-flag-linked": len(RENUMBERED)}
#: sha256 of updated_ids['2014-15'], items in file order: the ECVMA links did not move.
ECVMA_SHA = "5723e89633ebd5472d5a131936d80c118db24315ed4971d231332f14a9f4ad8e"


def _committed():
    updated = json.loads((C_DIR / "_" / "updated_ids.json").read_text(encoding="utf-8"))
    panel = json.loads((C_DIR / "_" / "panel_ids.json").read_text(encoding="utf-8"))
    links = {k.split(",")[1]: v.split(",")[1] for k, v in panel.items() if k.startswith(NEW)}
    assert {v.split(",")[0] for k, v in panel.items() if k.startswith(NEW)} == {OLD}
    own = {k: v for k, v in updated[NEW].items() if k not in links}
    return updated, panel, links, own


def _people(frame, household, year):
    """``[(sex, birth year)]`` of the people of one household; the age where no year."""
    f = frame[frame["grappe"].eq(household[0]) & frame["menage"].eq(household[1])]
    born = pd.to_numeric(f["s01q03c"], errors="coerce")
    born = born.where(born.between(1900, 2022), year - f["s01q04a"])
    f = f.assign(born=born)[born.notna() & f["s01q01"].notna()]
    return [(int(s), int(b)) for s, b in zip(f["s01q01"], f["born"])]


def _fits(then, now, within=1):
    """How many of ``then`` have a partner of their own in ``now``: same sex, birth year
    within ``within``.  Sorted pairing gives the most."""
    n = 0
    for sex in (1, 2):
        a, b = (sorted(y for s, y in people if s == sex) for people in (then, now))
        while a and b:
            if abs(a[0] - b[0]) <= within:
                n, a, b = n + 1, a[1:], b[1:]
            elif a[0] < b[0]:
                a = a[1:]
            else:
                b = b[1:]
    return n


@pytest.fixture(scope="module")
def gen():
    """``_/panel_ids.py`` as a module: it reads and writes only under ``__main__``."""
    path = C_DIR / "_"
    before = (path / "updated_ids.json").read_bytes()
    saved, modules = list(sys.path), sys.modules.pop("niger", None)
    try:
        spec = importlib.util.spec_from_file_location("niger_panel_ids_for_test", path / "panel_ids.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = saved
        if modules is not None:
            sys.modules["niger"] = modules
    assert (path / "updated_ids.json").read_bytes() == before
    return module


class TestCommitted:

    def test_the_two_files(self):
        updated, panel, links, own = _committed()
        assert set(updated) == {"2011-12", "2014-15", OLD, NEW}
        assert updated["2011-12"] == {} and updated[OLD] == {}
        assert (len(links), len(own)) == (LINKED, OWN) == (5031, 29)
        assert own["E_476008"] == "E2_476008" and own[DISPLACED] == "E2_104010"
        assert own[OTHER] == "E2_100010" and OTHER not in links.values()
        assert {k: v for k, v in links.items() if k != v} == {**RENUMBERED, **PEOPLE, **FOUND}
        assert not (set(PEOPLE) | set(RENUMBERED) | set(FOUND)) & set(links.values())
        assert all(i.startswith("E_") and i[2:].isdecimal() for kv in links.items() for i in kv)
        assert len(set(links.values())) == LINKED
        assert all(updated[NEW][k] == v for k, v in links.items())
        assert all(v == PREFIX + k[2:] and k.startswith("E_") for k, v in own.items())

    def test_the_ecvma_links_did_not_move(self):
        updated, panel, _, _ = _committed()
        blob = json.dumps(list(updated["2014-15"].items())).encode()
        assert hashlib.sha256(blob).hexdigest() == ECVMA_SHA
        assert {k: v for k, v in panel.items() if k.startswith("2014-15")} == {
            f"2014-15,{k}": f"2011-12,{v}" for k, v in updated["2014-15"].items()}

    def test_id_walk_can_always_tell_a_raw_frame_from_a_walked_one(self):
        updated, _, links, own = _committed()
        raw_only, walked_only, chained = _walk_partition(updated[NEW])
        assert raw_only == (set(own) | set(RENUMBERED) | set(PEOPLE) | set(FOUND)) - {DISPLACED}
        assert walked_only == (set(own.values()) | set(RENUMBERED.values())
                               | set(PEOPLE.values()) | set(FOUND.values())) - {DISPLACED}
        assert chained == {DISPLACED}

    def test_a_frame_of_104010_alone_is_refused_unless_said_to_be_raw(self):
        """E_104010 is one household's raw id and another's served one: without another
        renamed household a wave says nothing.  Refused, never guessed;
        ``derivation_inputs`` says raw."""
        updated, _, _, own = _committed()
        frame = lambda ids: pd.DataFrame({"x": 1}, index=pd.MultiIndex.from_tuples(
            [(NEW, k) for k in ids], names=["t", "i"]))
        got = lambda d: list(d.index.get_level_values("i"))
        with pytest.raises(IdWalkError):
            id_walk(frame([DISPLACED]), updated)
        assert got(id_walk(frame([DISPLACED]), updated, state="raw")) == ["E2_104010"]
        once = id_walk(frame(["E_104002", DISPLACED]), updated)
        assert got(once) == [DISPLACED, "E2_104010"]
        once.attrs = {}
        assert got(id_walk(once, updated)) == [DISPLACED, "E2_104010"]

    def test_the_walk_is_exactly_once_and_leaves_2018_19_alone(self):
        updated, _, links, own = _committed()
        a, b, c = sorted(own)[0], sorted(links)[0], "E_456024"
        idx = pd.MultiIndex.from_tuples([(OLD, a), (OLD, b), (OLD, "E_456008"), (NEW, a), (NEW, b),
                                         (NEW, c), (NEW, "E_9999099")], names=["t", "i"])
        once = id_walk(pd.DataFrame({"x": range(7)}, index=idx), updated)
        assert list(once.index.get_level_values("i")) == [
            a, b, "E_456008", own[a], b, "E_456008", "E_9999099"]
        lost = once.copy()
        lost.attrs = {}                       # a derived table has lost the flag
        pd.testing.assert_frame_equal(id_walk(lost, updated), once)

    BASE = [(1, 1), (1, 2), (1, 3), (2, 1), (2, 2), (3, 1)]
    # (1,1) number recorded; (1,2) none recorded; (2,1) recorded, all gone; (2,2) none, all
    # gone; (3,1) flagged, no pre-loaded member; (4,1) not panel, all gone; (1,9) not
    # panel, but recorded as 2018-19's (1,3).
    COVER = pd.DataFrame({"grappe": [1, 1, 2, 2, 3, 4, 1], "menage": [1, 2, 1, 2, 1, 1, 9],
                          "PanelHH": ["Ménage panel"] * 5 + ["Ménage non-panel"] * 2,
                          "s00q07d": ["Oui"] * 5 + ["Non", "Oui"],
                          "s00q07e": ["Oui", "Non", "Oui", None, None, None, "Oui"],
                          "s00q07f1": [1, None, 2, None, None, None, 1],
                          "s00q07f2": [1, None, 1, None, None, None, 3]})
    ROSTER = pd.DataFrame({"grappe": [1, 1, 1, 2, 2, 2, 3, 4, 1], "menage": [1, 2, 2, 1, 1, 2, 1, 1, 9],
                           "s01q00aa": [1, 1, 2, 2, None, 2, None, 2, 1]})

    def test_the_rule_on_invented_covers(self, gen):
        links, own, base, cur, counts = gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER)
        assert links == {"E_1001": "E_1001", "E_1002": "E_1002", "E_1009": "E_1003"}
        assert own == {"E_2001": "E2_2001", "E_2002": "E2_2002", "E_3001": "E2_3001"}
        assert counts == {"by_people": 0, "recorded": 1, "same_number": 1, "against_flag": 1,
                          "all_preloaded_left": 2, "no_preloaded_roster": 1, "displaced": 0,
                          "other_people": 0, "found_by_people": 0, "not_panel": 1, "linked": 3}
        gen.check(links, own, base, cur)
        assert gen.same_number_linked(self.COVER, self.ROSTER) == {(1, 2)}
        assert gen.no_preloaded_roster(self.COVER, self.ROSTER) == {(3, 1)}
        assert gen.recorded_against_flag(self.COVER) == {(1, 9): (1, 3)}
        # The cover's word is not enough: a flagless household needs a 2018-19 member too.
        for status in (2, None):
            roster = self.ROSTER.assign(
                s01q00aa=self.ROSTER["s01q00aa"].where(self.ROSTER["menage"] != 9, status))
            with pytest.raises(AssertionError, match="keeps no member"):
                gen.ehcvm_crosswalk(self.BASE, self.COVER, roster)
        for col in ("s00q07d", "s00q07e"):
            assert not gen.recorded_against_flag(self.COVER.assign(**{col: "Non"}))

    def test_a_household_by_name_goes_to_its_people_and_the_other_gets_its_own_id(
            self, gen, monkeypatch):
        """(1,1)'s people are (1,2)'s, and today's (1,2) makes way."""
        rule = lambda: gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2), (1, 2): None})
        links, own, base, cur, counts = rule()
        assert links == {"E_1001": "E_1002", "E_1009": "E_1003"} and own["E_1002"] == "E2_1002"
        assert (counts["by_people"], counts["displaced"], counts["linked"]) == (1, 1, 2)
        gen.check(links, own, base, cur)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2)})
        with pytest.raises(AssertionError, match="served under one id"):
            gen.check(*rule()[:4])
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(2, 1): (1, 2)})
        with pytest.raises(AssertionError, match="lost its whole"):
            rule()

    def test_a_household_unlinked_by_name_gets_its_own_id(self, gen, monkeypatch):
        rule = lambda: gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER)
        monkeypatch.setattr(gen, "OTHER_PEOPLE", ((1, 1),))
        links, own, base, cur, counts = rule()
        assert own["E_1001"] == "E2_1001" and set(links) == {"E_1002", "E_1009"}
        assert (counts["other_people"], counts["recorded"], counts["linked"]) == (1, 0, 2)
        gen.check(links, own, base, cur)
        for key in ((2, 1), (3, 1), (4, 1)):          # nobody left, no list, not flagged
            monkeypatch.setattr(gen, "OTHER_PEOPLE", (key,))
            with pytest.raises(AssertionError, match="not linked by name"):
                rule()

    def test_the_rule_refuses_a_release_it_was_not_written_for(self, gen):
        with pytest.raises(AssertionError, match="s01q00aa codes"):
            gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER.assign(s01q00aa=3))
        with pytest.raises(AssertionError, match="no 2018-19 household"):
            gen.ehcvm_crosswalk(self.BASE[1:], self.COVER, self.ROSTER)

    @pytest.mark.parametrize("change,message", [
        (lambda l, o, b, c: (l, {k: v for k, v in o.items() if k != "E_2001"}, b, c),
         "outside the crosswalk"),
        (lambda l, o, b, c: ({k: v for k, v in l.items() if k != "E_1002"}, o, b, c),
         "outside the crosswalk"),
        (lambda l, o, b, c: (l, {**o, "E_2001": "E_9_2001"}, b, c), "not the prefixed"),
        (lambda l, o, b, c: ({**l, "E_1002": "E_1001"}, o, b, c), "a link to another number"),
        (lambda l, o, b, c: (l, o, b + ["E_1009"], c), "a link to another number"),
        (lambda l, o, b, c: (l, o, b, c + ["E_1003"]), "a link to another number"),
        (lambda l, o, b, c: ({**l, "E_4001": "E_4001"}, o, b, c), "not a 2018-19 household"),
        (lambda l, o, b, c: ({**l, "E_2001": "E_2001"}, o, b, c), "both linked and unlinked"),
        (lambda l, o, b, c: (l, o, b, c + ["E2_2001"]), "not E_ and digits"),
    ])
    def test_the_generator_refuses_each_fault(self, gen, change, message):
        good = gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER)[:4]
        with pytest.raises(AssertionError, match=message):
            gen.check(*change(*good))

    def test_the_generator_refuses_a_household_not_linked_to_its_people(self, gen, monkeypatch):
        good = gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER)[:4]
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2)})
        with pytest.raises(AssertionError, match="the one its people are"):
            gen.check(*good)

    def test_the_generator_refuses_a_link_into_another_grappe(self, gen, monkeypatch):
        good = gen.ehcvm_crosswalk(self.BASE, self.COVER, self.ROSTER)[:4]
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(95, 11): (479, 6)})
        with pytest.raises(AssertionError, match="another grappe"):
            gen.check(*good)

    def test_the_grounds_are_registered(self, gen):
        from lsms_library.derivations import derivation_records, resolve_callable
        records = derivation_records("Niger")
        for name in [*KEYS, "linked-by-people-not-number", "other-people-not-linked"]:
            rec = records[f"Niger::panel_ids::{name}"]
            assert rec.rows == 0 and list(rec.waves) == [NEW]
            assert callable(resolve_callable(rec.function)) and callable(resolve_callable(rec.inputs))
        assert gen.EXPECTED == {"by_people": len(PEOPLE), "recorded": RECORDED,
                                "same_number": SAME_NUMBER, "against_flag": len(RENUMBERED),
                                "all_preloaded_left": LEFT, "no_preloaded_roster": BLANK,
                                "displaced": 1, "other_people": 1, "found_by_people": len(FOUND),
                                "not_panel": 1562, "linked": LINKED}


def _ids(frame):
    return pd.Series([f"E_{int(g)}0{int(m):02d}" for g, m in zip(frame["grappe"], frame["menage"])],
                     index=frame.index)


@pytest.mark.requires_s3
class TestAgainstTheFiles:

    @pytest.fixture(scope="class")
    def files(self):
        old = get_dataframe(C_DIR / OLD / "Data" / "s00_me_ner2018.dta")
        new = get_dataframe(C_DIR / NEW / "Data" / "s00_me_ner2021.dta")
        roster = get_dataframe(C_DIR / NEW / "Data" / "s01_me_ner2021.dta", convert_categoricals=False)
        return old, new, roster

    def test_the_committed_crosswalk_is_the_rule_on_the_files(self, files):
        old, new, roster = files
        base, ids, status, by = set(_ids(old)), _ids(new), roster["s01q00aa"], _ids(roster)
        panel = new["PanelHH"].astype(str).str.strip() == "Ménage panel"
        assert (int(panel.sum()), len(new)) == (5055, 6622)
        flagged = set(ids[panel])
        assert base & set(ids) == flagged             # a shared number is flagged, and only then
        answered, stays = set(by[status.notna()]), set(by[status == 1])
        left = (flagged & answered) - stays
        recorded = new["s00q07f1"].notna() & panel
        assert (new.loc[recorded, "s00q07f1"] == new.loc[recorded, "grappe"]).all()
        assert (new.loc[recorded, "s00q07f2"] == new.loc[recorded, "menage"]).all()
        assert (len(left), flagged - stays - left) == (LEFT, {"E_476008"})
        assert flagged & stays - set(ids[recorded]) >= {"E_95011"}
        assert len(flagged & stays - set(ids[recorded])) == SAME_NUMBER + 1
        _, _, links, own = _committed()
        # A repeat, and a member remains; 104-10 makes way for 104-2, and 100-10 is others.
        assert set(links) == flagged & stays - {DISPLACED, OTHER} | set(RENUMBERED) | set(FOUND)
        assert set(own) == flagged - stays | {DISPLACED, OTHER} and OTHER in stays

    def test_the_people_of_the_four(self, files):
        """The registered evidence: (matched within one year, exactly, people then)."""
        old = get_dataframe(C_DIR / OLD / "Data" / "s01_me_ner2018.dta", convert_categoricals=False)
        new = files[2][files[2]["s01q00aa"].ne(2)]

        def score(now, then):
            a, b = _people(old, then, 2018), _people(new, now, 2021)
            return _fits(a, b), _fits(a, b, 0), len(a)

        assert score((95, 11), (95, 4)) == (5, 3, 6) and score((104, 2), (104, 10)) == (3, 2, 4)
        assert score((479, 11), (479, 6)) == (3, 2, 4)
        for own in ((95, 11), (104, 2), (479, 11), (104, 10)):
            assert score(own, own)[0] == 0, own
        # The other candidates, as the entry states them.
        assert score((95, 11), (95, 3)) == (5, 0, 8) and score((95, 11), (95, 2)) == (4, 3, 6)
        assert score((104, 2), (104, 11)) == (3, 0, 9)
        rest = lambda now, but: max(score(now, (now[0], m))[0] for m in
                                    old.loc[old["grappe"].eq(now[0]), "menage"].astype(int).unique()
                                    if m not in but)
        assert (rest((95, 11), {4, 3}), rest((104, 2), {10, 11}), rest((479, 11), {6}),
                rest((104, 10), set())) == (4, 2, 2, 1)
        # 95-3's people are still there under their own number; 95-4 and 479-6 are not found.
        assert _fits(_people(old, (95, 3), 2018), _people(new, (95, 3), 2021)) == 7
        assert not {"E_95004", "E_479006"} & set(_ids(files[1]))
        rows = new[_ids(new).isin(PEOPLE) & new["s01q00aa"].isna()]
        assert Counter(rows["s01q00d"]) == {2: 13, 1: 2}
        assert set(rows.loc[rows["s01q00d"].eq(1), "s01q03c"].astype(int)) == {2019}

    def test_the_people_of_100_10_are_others(self, files):
        """The registered evidence, against the survey's own word that both are still there."""
        old = get_dataframe(C_DIR / OLD / "Data" / "s01_me_ner2018.dta", convert_categoricals=False)
        new, own = files[2], (100, 10)
        then, now = _people(old, own, 2018), _people(new, own, 2021)
        assert then == [(1, 1988), (2, 1998)] and now == [(2, 1965), (2, 2004)]
        assert _fits(then, now, 5) == 0
        others = set(old.loc[old["grappe"].eq(100), "menage"].astype(int)) - {10}
        assert max(_fits(_people(old, (100, m), 2018), now) for m in others) == 1
        rows = lambda f: f[f["grappe"].eq(100) & f["menage"].eq(10)]
        assert rows(new)["s01q00aa"].eq(1).all()                     # "still a member", both
        assert rows(old)["s01q02"].tolist() == [1, 2] and rows(new)["s01q02"].tolist() == [1, 3]
        cover = rows(files[1]).iloc[0]
        assert (cover["s00q07d"], cover["s00q07e"], cover["s00q07f1"], cover["s00q07f2"]) == (
            "Oui", "Oui", 100, 10)

    def test_who_is_there_now_is_mostly_coded_forgotten_in_2018_19(self, files):
        """The files do not show that another family moved in: s01q00d, 1 new, 2 forgotten."""
        roster, (_, _, links, own) = files[2], _committed()
        by, here = _ids(roster), roster["s01q00aa"].ne(2)
        left = by.isin(set(own) - {DISPLACED, OTHER, "E_476008"})
        head, code = here & roster["s01q02"].eq(1), roster["s01q00d"].fillna(0).astype(int)
        assert Counter(code[head & left]) == {2: 16, 1: 8, 0: 2}
        assert Counter(code[head & by.eq("E_476008")]) == {0: 1}
        assert code[head & by.isin(set(links))].eq(2).sum() == 89
        assert (here & left).sum() == 92 and code[here & left].eq(2).sum() == 47
        assert code[here & left].eq(2).groupby(by[here & left]).all().sum() == 8
        # As many people gone as the 2018-19 roster had; in 23 with the same member numbers.
        old = get_dataframe(C_DIR / OLD / "Data" / "s01_me_ner2018.dta", convert_categoricals=False)
        numbers = lambda f, c: f.groupby(_ids(f))[c].agg(lambda s: set(s.astype(int)))
        then, gone = numbers(old, "s01q00a"), numbers(roster[left & ~here], "membres__id")
        assert len(gone) == LEFT and all(len(gone[k]) == len(then[k]) for k in gone.index)
        assert sum(gone[k] == then[k] for k in gone.index) == 23

    def test_the_household_without_a_preloaded_roster_is_another_one(self, files):
        old = get_dataframe(C_DIR / OLD / "Data" / "s01_me_ner2018.dta", convert_categoricals=False)

        def people(frame, year):
            f = frame[_ids(frame) == "E_476008"]
            born = pd.to_numeric(f["s01q03c"], errors="coerce").fillna(year - f["s01q04a"])
            return sorted(zip(f["s01q01"].astype(int), born.astype(int)))

        then, now = people(old, 2018), people(files[2], 2021)        # one girl by her age
        assert then == [(2, 1949), (2, 1980), (2, 1990)]
        assert now == [(1, 1959), (2, 1968), (2, 1999), (2, 2005), (2, 2006), (2, 2010), (2, 2014)]
        assert not any(s == t and abs(y - z) <= 1 for s, y in then for t, z in now)

    def test_the_two_linked_against_the_flag(self, files):
        """4,591 covers record a number that exists in 2018-19; the flag denies two of them."""
        old, new, roster = files
        recorded = new[new["s00q07f1"].notna() & new["s00q07f2"].notna()]
        named = _ids(recorded.assign(grappe=recorded["s00q07f1"], menage=recorded["s00q07f2"]))
        assert len(recorded) == 4591 and set(named) <= set(_ids(old))
        flag = new["PanelHH"].astype(str).str.strip()
        other = flag[recorded.index] != "Ménage panel"
        assert dict(zip(_ids(recorded)[other], named[other])) == RENUMBERED
        denied = new[(flag != "Ménage panel") & (new["s00q07d"].astype(str) == "Oui")]
        assert set(_ids(denied)) == set(RENUMBERED) and set(denied["s00q07e"].astype(str)) == {"Oui"}
        # Neither number is in use in the other round.
        assert not set(RENUMBERED) & set(_ids(old)) and not set(RENUMBERED.values()) & set(_ids(new))
        # Every member matches, and is recorded as still a member.
        then = get_dataframe(C_DIR / OLD / "Data" / "s01_me_ner2018.dta", convert_categoricals=False)

        def people(frame, i):
            f = frame[_ids(frame) == i]
            return sorted(zip(f["s01q01"].astype(int), pd.to_numeric(f["s01q03c"]).astype(int)))

        for now, before in RENUMBERED.items():
            assert people(roster, now) == people(then, before)
            assert roster.loc[_ids(roster) == now, "s01q00aa"].eq(1).all()
        assert [len(people(roster, i)) for i in RENUMBERED] == [1, 4]

    def test_the_generator_on_the_files_is_the_committed_crosswalk(self, gen, monkeypatch, tmp_path):
        links, own, base, cur, counts = gen.ehcvm_crosswalk(*gen._sources())
        gen.check(links, own, base, cur)
        assert counts == gen.EXPECTED
        assert {gen._id(k) for k in (*gen.LINKED_BY_PEOPLE, *gen.OTHER_PEOPLE)} <= set(cur)
        assert (links, own) == _committed()[2:]
        assert gen.ecvma_links() == _committed()[0]["2014-15"]
        older = gen.ecvma_links()
        monkeypatch.setattr(gen, "_HERE", tmp_path)      # only write() may use it from here on
        gen.write(older, links, own)
        for name in ("panel_ids.json", "updated_ids.json"):
            assert (tmp_path / name).read_bytes() == (C_DIR / "_" / name).read_bytes()

    @staticmethod
    def _has_raw_variables(name, frame):
        from lsms_library.derivations import derivation_records
        record = derivation_records("Niger")[f"Niger::panel_ids::{name}"]
        assert set(record.raw_variables) <= set(frame.columns)

    def test_derivation_inputs_of_the_four_hold_both_rounds(self):
        name = "linked-by-people-not-number"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Niger").derivation_inputs(f"Niger::panel_ids::{name}")
        self._has_raw_variables(name, got)
        ids = got.reset_index().groupby("t")["i"].agg(set)
        assert ids[NEW] == set(PEOPLE.values()) | {"E2_104010"}
        assert ids[OLD] == set(PEOPLE) | set(PEOPLE.values())

    def test_derivation_inputs_of_100_10_hold_both_rounds(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Niger").derivation_inputs("Niger::panel_ids::other-people-not-linked")
        self._has_raw_variables("other-people-not-linked", got)
        assert Counter(got.index) == {(OLD, OTHER): 2, (NEW, "E2_100010"): 2}

    @pytest.mark.parametrize("name", sorted(KEYS))
    def test_derivation_inputs_carry_the_served_ids(self, name):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Niger").derivation_inputs(f"Niger::panel_ids::{name}")
        _, _, links, own = _committed()
        ids = set(got.index.get_level_values("i"))
        self._has_raw_variables(name, got)
        assert got["head_s01q00d"].groupby(level="i").nunique(dropna=False).eq(1).all()
        head = got[got["s01q02"].eq(1) & got["s01q00aa"].ne(2)]      # the present head's own code
        assert head["head_s01q00d"].equals(head["s01q00d"].rename("head_s01q00d"))
        against = name == "recorded-number-against-flag-linked"
        assert len(ids) == KEYS[name]
        assert (got["PanelHH"].astype(str) == ("Ménage non-panel" if against else "Ménage panel")).all()
        if name == "all-preloaded-left-not-linked":
            assert ids == set(own.values()) - {"E2_476008", "E2_104010", "E2_100010"} and set(got["s01q00aa"].dropna()) == {2}
        elif name == "no-preloaded-roster-not-linked":
            assert ids == {"E2_476008"} and len(got) == 7 and got["s01q00aa"].isna().all()
        elif against:
            assert ids == set(RENUMBERED.values()) and len(got) == 5 and got["s01q00aa"].eq(1).all()
        else:
            assert ids <= set(links) and got["s00q07f1"].isna().all()

    def test_no_served_id_outside_the_crosswalk_is_a_2018_19_id(self):
        """`sample`, a YAML table, and the two 2021-22 script tables."""
        _, _, links, own = _committed()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country("Niger")
            tables = {t: getattr(c, t)() for t in ("sample", "housing", "crop_production", "livestock")}
        ids = {t: {w: set(d.index.get_level_values("i")[d.index.get_level_values("t") == w])
                   for w in ("2011-12", "2014-15", OLD, NEW)} for t, d in tables.items()}
        s = ids["sample"]
        assert len(s[NEW]) == 6622
        assert s[OLD] & s[NEW] == set(links.values())         # the shared ids ARE the crosswalk
        assert set(own.values()) <= s[NEW]
        assert not (set(own) | set(RENUMBERED) | set(PEOPLE) | set(FOUND)) - {DISPLACED} & s[NEW]
        assert not s[NEW] & (s["2011-12"] | s["2014-15"])
        for t in ids:
            assert ids[t][NEW] <= s[NEW] and ids[t][OLD] <= s[OLD], t
            assert ids[t][NEW] & set(own.values()), t         # each table holds some of the 29
        assert set(RENUMBERED.values()) | set(PEOPLE.values()) | set(FOUND.values()) <= ids["housing"][NEW]
        flat = tables["sample"].reset_index()
        later = flat.loc[flat["t"] == NEW]
        assert later["panel_weight"].notna().equals(later["i"].isin(links.values()))

    def test_empty_forms_do_not_stop_a_table(self):
        """s20a has blank rows for 347 numbers that are not on the cover, 95-4 and 479-6 among
        them, which are now other households' ids (IdWalkError unless they are dropped)."""
        data = C_DIR / NEW / "Data"
        key = lambda d: "E_" + (d["grappe"].astype(int) * 1000 + d["menage"].astype(int)).astype(str)
        form = get_dataframe(data / "s20a_me_ner2021.dta", convert_categoricals=False)
        empty = ~key(form).isin(set(key(get_dataframe(data / "s00_me_ner2021.dta"))))
        assert empty.sum() == 347 and {"E_95004", "E_479006"} <= set(key(form)[empty])
        assert form.loc[empty].iloc[:, 3:].replace("", pd.NA).isna().all(axis=None)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = ll.Country("Niger").subjective_well_being()
        assert len(served.xs(NEW, level="t")) == form["s20aq05"].isin([1, 2, 3, 4]).sum() == 6545

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Niger"))
        assert report.ok, report
