"""GH #2425: a Burkina Faso 2021-22 household with nobody left from the 2018-19 list has
its own id, and six households are linked by their people and not by the cover's number.

The 2021-22 panel component names each household's 2018-19 number; households were
renumbered in between (GH #1245).  Maintainer, 2026-12-24: the 14 of 3,227 whose whole
pre-loaded roster is gone get an ``E2_`` id in every 2021-22 table and leave
``panel_ids.json``; so does 457-42, whose number belongs to 457-40's people, and 166-41 is
linked to the household its people are, as are 575-101, 118-111 and 71-91 (whose people
``tests/test_gh2425_ehcvm_people_links.py`` counts).  No 2021-22 household outside ``panel_ids.json`` may share an id with a
2018-19 household.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) re-derives the 14 with its own rule, recounts who
matches whom in the raw rosters, and reads the served tables.  The formats of the ids are ``tests/test_burkina_faso_panel_ids.py``'s.
"""
from __future__ import annotations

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

C_DIR = countries_root() / "Burkina_Faso"
OLD, NEW = "2018-19", "2021-22"
PREFIX = "E2_"
PANEL, LEFT, CROSS_SECTION = 3227, 14, 7176
KEY = "Burkina_Faso::panel_ids::all-preloaded-left-not-linked"
PEOPLE = "Burkina_Faso::panel_ids::linked-by-people-not-number"
#: Linked by their people; and the household whose number went to 457-40.
RELINKED = {"457040": "457096", "166041": "166096", "71091": "710141", "118111": "118049",
            "575101": "575031"}
DISPLACED = "457042"
OWN = LEFT + 1
LINKED = PANEL - OWN
#: Raw numbers of unlinked households that are ANOTHER household's 2018-19 id, and the one
#: that is the 2018-19 id of the household it is unlinked from.
TAKEN, KEPT = {"467019", DISPLACED}, "562078"


def _committed():
    updated = json.loads((C_DIR / "_" / "updated_ids.json").read_text(encoding="utf-8"))
    panel = json.loads((C_DIR / "_" / "panel_ids.json").read_text(encoding="utf-8"))
    links = {k.split(",")[1]: v.split(",")[1] for k, v in panel.items()}
    assert {k.split(",")[0] for k in panel} == {NEW} and {v.split(",")[0] for v in panel.values()} == {OLD}
    own = {k: v for k, v in updated[NEW].items() if k not in links}
    return updated, links, own


def _people(frame, household, year):
    """``[(sex, birth year)]`` of the people now in one household; the age where no year."""
    rows = frame[frame["grappe"].eq(household[0]) & frame["menage"].eq(household[1])]
    rows = rows[rows["s01q01"].notna()]
    born = rows["s01q03c"].where(rows["s01q03c"].between(1900, 2022), year - rows["s01q04a"])
    return list(zip(rows["s01q01"].astype(int), born.astype(int)))


def _fits(then, now, within=1):
    """How many people of ``then`` have a partner of their own in ``now``: same sex, birth
    year within ``within``."""
    n = 0
    for sex in (1, 2):
        a = sorted(b for s, b in then if s == sex)
        b = sorted(b for s, b in now if s == sex)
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
    saved, module_ = list(sys.path), sys.modules.pop("burkina_faso", None)
    try:
        spec = importlib.util.spec_from_file_location("burkina_panel_ids_for_test", path / "panel_ids.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = saved
        if module_ is not None:
            sys.modules["burkina_faso"] = module_
    assert (path / "updated_ids.json").read_bytes() == before
    return module


class TestCommitted:

    def test_the_two_files(self):
        updated, links, own = _committed()
        assert set(updated) == {OLD, NEW} and updated[OLD] == {}
        assert (len(links), len(own)) == (LINKED, OWN) == (3212, 15)
        assert all(updated[NEW][k] == v for k, v in links.items())
        assert all(v == PREFIX + k and k.isdecimal() for k, v in own.items())

    def test_an_unlinked_raw_number_can_be_another_households_2018_19_id(self):
        """Why they are renamed and not merely left out: on its raw number each of these
        would be served under the id of a household that is still in the panel."""
        updated, links, own = _committed()
        assert set(own) & set(links.values()) == TAKEN
        served = list(updated[NEW].values())
        assert len(served) == len(set(served)) == PANEL

    def test_the_six_by_name(self):
        _, links, own = _committed()
        assert {k: links[k] for k in RELINKED} == RELINKED and DISPLACED in own
        nobodys = {"457085", "166019", "575029", "118050", "710140"}
        assert not nobodys & {*links.values(), *own.values()}

    def test_id_walk_can_always_tell_a_raw_frame_from_a_walked_one(self):
        updated, links, own = _committed()
        raw_only, walked_only, chained = _walk_partition(updated[NEW])
        assert set(own) - TAKEN <= raw_only and TAKEN <= chained and set(RELINKED) <= raw_only
        assert set(own.values()) <= walked_only and raw_only and walked_only

    def test_a_frame_of_the_taken_numbers_alone_is_refused_unless_said_to_be_raw(self):
        """467019 and 457042 are a raw number and another household's served id: alone in a
        wave they say nothing.  Refused, never guessed; ``derivation_inputs`` says raw."""
        updated, _, _ = _committed()
        index = pd.MultiIndex.from_tuples([(NEW, k) for k in sorted(TAKEN)], names=["t", "i"])
        alone = pd.DataFrame({"x": 1}, index=index)
        with pytest.raises(IdWalkError):
            id_walk(alone, updated)
        got = id_walk(alone, updated, state="raw").index.get_level_values("i")
        assert list(got) == [PREFIX + k for k in sorted(TAKEN)]

    def test_the_walk_is_exactly_once_and_leaves_2018_19_alone(self):
        updated, links, own = _committed()
        whole = pd.MultiIndex.from_tuples(
            [(OLD, k) for k in own] + [(NEW, k) for k in updated[NEW]] + [(NEW, "CS_586001")],
            names=["t", "i"])
        once = id_walk(pd.DataFrame({"x": range(len(whole))}, index=whole), updated)
        assert list(once.index.get_level_values("i")) == [*own, *updated[NEW].values(), "CS_586001"]
        lost = once.copy()
        lost.attrs = {}                       # a derived table has lost the flag
        pd.testing.assert_frame_equal(id_walk(lost, updated), once)

    C18 = pd.DataFrame({"grappe": [1, 1, 1, 2], "menage": [1, 2, 3, 1]})
    C21 = pd.DataFrame({"hhid": [1002, 1001, 1005, 2001], "grappe": [1, 1, 1, 2],
                        "menage": [2, 1, 5, 1], "grappe_EHCVM1": [1, 1, 1, 2],
                        "menage_EHCVM1": [1, 3, 2, 1]})
    # (1,2) was (1,1), one of two remains; (1,1) was (1,3), all gone; (1,5) was (1,2);
    # (2,1) no pre-loaded member.
    ROSTER = pd.DataFrame({"grappe": [1, 1, 1, 1, 1, 2], "menage": [2, 2, 1, 1, 5, 1],
                           "s01q00aa": [1, 2, 2, None, 1, None]})

    def test_the_rule_on_invented_covers(self, gen):
        links, own, base, cur, counts = gen.crosswalk(self.C18, self.C21, self.ROSTER)
        assert links == {"1002": "1001", "1005": "1002", "2001": "2001"}
        assert own == {"1001": "E2_1001"}     # 1001 is also the target of 1002
        assert counts == {"panel": 4, "all_preloaded_left": 1, "no_preloaded_roster": 1,
                          "relinked": 0, "displaced": 0, "linked": 3, "chained": 2}
        gen.check(links, own, base, cur)

    def test_a_household_by_name_goes_to_its_people_and_the_other_gets_its_own_id(
            self, gen, monkeypatch):
        """(1,5), whose cover says (1,2), is (1,1); (1,2), whose cover says (1,1), makes way."""
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 5): (1, 1), (1, 2): None})
        links, own, base, cur, counts = gen.crosswalk(self.C18, self.C21, self.ROSTER)
        assert links == {"1005": "1001", "2001": "2001"}
        assert own == {"1001": "E2_1001", "1002": "E2_1002"}
        assert (counts["relinked"], counts["displaced"], counts["linked"]) == (1, 1, 2)
        gen.check(links, own, base, cur)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 5): (1, 1)})
        with pytest.raises(AssertionError, match="served under one id"):
            gen.check(*gen.crosswalk(self.C18, self.C21, self.ROSTER)[:4])
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 5): (2, 1)})
        with pytest.raises(AssertionError, match="another grappe"):
            gen.crosswalk(self.C18, self.C21, self.ROSTER)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 1)})
        with pytest.raises(AssertionError, match="lost its whole"):
            gen.crosswalk(self.C18, self.C21, self.ROSTER)

    def test_the_rule_refuses_a_release_it_was_not_written_for(self, gen):
        with pytest.raises(AssertionError, match="s01q00aa codes"):
            gen.crosswalk(self.C18, self.C21, self.ROSTER.assign(s01q00aa=3))
        with pytest.raises(AssertionError, match="no longer equals hhid"):
            gen.crosswalk(self.C18, self.C21.assign(hhid=[1, 2, 3, 4]), self.ROSTER)

    @pytest.mark.parametrize("change,message", [
        (lambda l, o, b, c: (l, {}, b, c), "neither linked nor unlinked"),
        (lambda l, o, b, c: ({**l, "1001": "1001"}, {}, b, c), "keeps its id"),
        (lambda l, o, b, c: (l, {"1001": "9_1001"}, b, c), "not the prefixed"),
        (lambda l, o, b, c: ({**l, "2001": "2009"}, o, b, c), "not a 2018-19 household"),
        (lambda l, o, b, c: ({**l, "1005": "1001"}, o, b, c), "served under one id"),
        (lambda l, o, b, c: ({**l, "1001": "1003"}, o, b, c), "neither linked nor unlinked"),
        (lambda l, o, b, c: (l, o, b, c + ["E2_1001"]), "not digits"),
    ])
    def test_the_generator_refuses_each_fault(self, gen, change, message):
        good = gen.crosswalk(self.C18, self.C21, self.ROSTER)[:4]
        with pytest.raises(AssertionError, match=message):
            gen.check(*change(*good))

    def test_the_rules_are_registered(self, gen):
        from lsms_library.derivations import derivation_records, resolve_callable
        for key in (KEY, PEOPLE):
            rec = derivation_records("Burkina_Faso")[key]
            assert rec.rows == 0 and list(rec.waves) == [NEW]
            assert callable(resolve_callable(rec.function)) and callable(resolve_callable(rec.inputs))
        assert (gen.EXPECTED["panel"], gen.EXPECTED["all_preloaded_left"],
                gen.EXPECTED["linked"]) == (PANEL, LEFT, LINKED)


@pytest.mark.requires_s3
class TestAgainstTheFiles:

    def test_the_committed_crosswalk_is_the_rule_on_the_files(self):
        data = C_DIR / NEW / "Data" / "Panel"
        cover = get_dataframe(data / "s00_me_bfa2021.dta")
        roster = get_dataframe(data / "s01_me_bfa2021.dta", convert_categoricals=False)
        number = lambda d: (d["grappe"].astype(int) * 1000 + d["menage"].astype(int)).astype(str)
        by, status = number(roster), roster["s01q00aa"]
        assert (number(cover) == cover["hhid"].astype(int).astype(str)).all() and len(cover) == PANEL
        left = set(by[status.notna()]) - set(by[status == 1])
        assert len(left) == LEFT and len(set(number(cover)) - set(by[status.notna()])) == 8
        _, links, own = _committed()
        assert set(own) == left | {DISPLACED}
        assert set(links) == set(number(cover)) - left - {DISPLACED}
        # Everyone but the six by name has the 2018-19 number the cover gives.
        ids = {f"{g}0{m:02d}": (g, m) for g, m in
               get_dataframe(C_DIR / OLD / "Data" / "s00_me_bfa2018.dta")[["grappe", "menage"]]
               .astype(int).itertuples(index=False)}
        named = dict(zip(number(cover), zip(cover["grappe_EHCVM1"].astype(int),
                                            cover["menage_EHCVM1"].astype(int))))
        assert {k for k, v in links.items() if ids[v] != named[k]} == set(RELINKED)

    def test_the_generator_on_the_files_is_the_committed_crosswalk(self, gen):
        links, own, base, cur, counts = gen.crosswalk(*gen._sources())
        gen.check(links, own, base, cur)
        assert counts == gen.EXPECTED
        assert (links, own) == _committed()[1:]

    def test_the_people_of_the_first_three_by_name(self):
        """The evidence in the registry, recounted: (people then, matched within one year)."""
        then = get_dataframe(C_DIR / OLD / "Data" / "s01_me_bfa2018.dta", convert_categoricals=False)
        now = get_dataframe(C_DIR / NEW / "Data" / "Panel" / "s01_me_bfa2021.dta",
                            convert_categoricals=False)
        now = now[now["s01q00aa"].ne(2)]
        count = lambda a, b, **k: (len(_people(then, a, 2018)),
                                   _fits(_people(then, a, 2018), _people(now, b, 2021), **k))
        assert count((457, 96), (457, 40), within=0) == (4, 4)
        assert count((457, 85), (457, 40)) == (6, 1)
        assert count((166, 96), (166, 41)) == (5, 3) and count((166, 19), (166, 41)) == (2, 0)
        assert count((166, 96), (166, 41), within=2) == (5, 4)
        assert count((457, 96), (457, 42)) == (4, 0) and count((457, 85), (457, 42)) == (6, 2)
        assert count((457, 85), (457, 42), within=4) == (6, 4)
        # Each of the two is, alone, the best fit of its grappe's whole 2018-19 list.
        for now_, then_ in ((457, 40), (457, 96)), ((166, 41), (166, 96)):
            menages = then.loc[then["grappe"].eq(now_[0]), "menage"].astype(int).unique()
            score = {m: count((now_[0], m), now_)[1] for m in menages}
            assert [m for m in score if score[m] == max(score.values())] == [then_[1]]

    def test_who_is_there_now_is_mostly_coded_forgotten_in_2018_19(self):
        """The files do not show that another family moved in: s01q00d, 1 new, 2 forgotten."""
        roster = get_dataframe(C_DIR / NEW / "Data" / "Panel" / "s01_me_bfa2021.dta",
                               convert_categoricals=False)
        by = (roster["grappe"].astype(int) * 1000 + roster["menage"].astype(int)).astype(str)
        listed = by.isin(set(by[roster["s01q00aa"].notna()]))
        left = by.isin(set(_committed()[2]) - {DISPLACED})
        here = roster["s01q00aa"].ne(2)
        head = here & roster["s01q02"].eq(1)
        code = roster["s01q00d"]
        assert Counter(code[head & left]) == {2: 13, 1: 1}
        assert code[head & listed & by.isin(set(_committed()[1]))].eq(2).sum() == 57
        assert (here & left).sum() == 81 and code[here & left].eq(2).sum() == 75
        assert code[here & left].eq(2).groupby(by[here & left]).all().sum() == 10
        # The list was the household's own, and all of it is gone, the head included.
        then = get_dataframe(C_DIR / OLD / "Data" / "s01_me_bfa2018.dta", convert_categoricals=False)
        cover = get_dataframe(C_DIR / NEW / "Data" / "Panel" / "s00_me_bfa2021.dta")
        members = then.groupby([then["grappe"].astype(int), then["menage"].astype(int)])["s01q00a"]
        members = {k: set(v.astype(int)) for k, v in members}
        for r in cover[["hhid", "grappe_EHCVM1", "menage_EHCVM1"]].astype(int).itertuples(index=False):
            if str(r.hhid) in set(by[left]):
                gone = set(roster["pid"][by.eq(str(r.hhid)) & ~here].astype(int))
                assert gone == members[r.grappe_EHCVM1, r.menage_EHCVM1] and 1 in gone, r

    def test_derivation_inputs_carry_the_served_ids(self):
        from lsms_library.derivations import derivation_records
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = {k: ll.Country("Burkina_Faso").derivation_inputs(k) for k in (KEY, PEOPLE)}
        for key, frame in got.items():
            assert set(derivation_records("Burkina_Faso")[key].raw_variables) <= set(frame.columns)
        own = _committed()[2]
        left = got[KEY]
        assert set(left.index.get_level_values("i")) == set(own.values()) - {own[DISPLACED]}
        assert set(left["s01q00aa"].dropna()) == {2}
        heads = left["head_s01q00d"].groupby(level="i").agg(["nunique", "first"])
        assert heads["nunique"].eq(1).all() and Counter(heads["first"]) == {2: 13, 1: 1}
        ids = got[PEOPLE].reset_index()[["t", "i"]].groupby("t")["i"].agg(set)
        assert ids[NEW] == {*RELINKED.values(), "E2_457042"}
        assert ids[OLD] == {*RELINKED.values(), "457085", "166019", "575029", "118050", "710140"}
        # The head's own code, not another member's: four heads are on the list, so blank.
        heads = got[PEOPLE].xs(NEW, level="t")["head_s01q00d"].fillna(0).groupby(level="i").agg(set)
        assert heads.to_dict() == {"457096": {0}, "166096": {0}, "710141": {0}, "575031": {0},
                                   "118049": {2}, "E2_457042": {2}}

    def test_no_served_id_outside_the_crosswalk_is_a_2018_19_id(self):
        """`sample`, a YAML table, and two 2021-22 script tables."""
        _, links, own = _committed()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country("Burkina_Faso")
            tables = {t: getattr(c, t)() for t in ("sample", "housing", "crop_production", "plot_inputs")}
        ids = {t: {w: set(d.index.get_level_values("i")[d.index.get_level_values("t") == w])
                   for w in (OLD, NEW)} for t, d in tables.items()}
        base, now = ids["sample"][OLD], ids["sample"][NEW]
        assert len(now) == PANEL + CROSS_SECTION
        assert base & now == set(links.values())              # the shared ids ARE the crosswalk
        assert set(own) & base == TAKEN | {KEPT} and KEPT not in now
        assert {i for i in now if i.startswith(PREFIX)} == set(own.values())
        for t in ids:
            assert ids[t][NEW] <= now and ids[t][OLD] <= base, t
            assert ids[t][NEW] & set(own.values()), t         # each table holds some of the 15
        flat = tables["sample"].reset_index()
        mine = flat[(flat["t"] == NEW) & flat["i"].isin(own.values())]
        assert len(mine) == OWN and mine["panel_weight"].notna().all()   # no ruling: unchanged

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Burkina_Faso"))
        assert report.ok, report
