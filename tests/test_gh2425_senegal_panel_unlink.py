"""GH #2425: a Senegal 2021-22 household with nobody left from the 2018-19 list has its own id.

Both waves build ``i`` from ``(grappe, menage)``, so a recurring number is one id string.
305 households the 2021-22 cover flags "Nouveau Ménage" sit on a 2018-19 number.
Maintainer, 2026-12-24: the 69 whose whole pre-loaded roster is gone and 6 of the 10 with no
pre-loaded roster get an ``E2_`` id in every 2021-22 table; the other 4 are linked by name,
the 225 with somebody left stay linked, and three households are linked to the 2018-19
household whose people they have: 585003 and 585010 crosswise, 404003 to 404012.  Ten with a
number 2018-19 does not use are linked by their people, and 276005, whose people are others, has
an id of its own (``tests/test_gh2425_ehcvm_people_links.py`` has their evidence).  All links
are listed in ``panel_ids.json``.  No 2021-22 household outside ``panel_ids.json`` may share
an id with a 2018-19 household.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) re-derives the classes with its own rule, recounts
who matches whom in the raw rosters, and reads the served tables.
"""
from __future__ import annotations

import importlib.util
import json
import warnings
from collections import Counter

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import IdWalkError, _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root
from tests._held_checks import private_held_check

C_DIR = countries_root() / "Senegal"
OLD, NEW = "2018-19", "2021-22"
PREFIX = "E2_"
#: Linked by their people: 2021-22 number -> 2018-19 id.  Two of the three are flagged panel.
PEOPLE = {"404003": "404012", "585003": "585010", "585010": "585003"}
SWAPPED = {"585003", "585010"}
NAMES = {"368003", "368006", "495005", "539008"}
#: Ten with a new number: 2021-22 number -> 2018-19 id.  And one that has other people.
FOUND = {"84013": "84002", "105014": "105005", "115013": "115008", "316013": "316011",
         "421013": "421010", "446013": "446010", "446014": "446008", "456014": "456009",
         "571014": "571005", "577013": "577009"}
OTHERS = "276005"
FLAGGED, REMAIN, LEFT, NO_ROSTER = 6124, 225, 69, 6
LINKED = FLAGGED + REMAIN + len(NAMES) + len(PEOPLE) + len(FOUND)
OWN = LEFT + NO_ROSTER + 1
KEYS = {"all-preloaded-left-not-linked": LEFT,
        "no-preloaded-roster-not-linked": NO_ROSTER,
        "no-preloaded-roster-linked-by-name": len(NAMES),
        "nouveau-menage-members-remain-linked": REMAIN}
#: Relationship codes 1-7 mean the same in both rounds; these are 2021-22's 9-11.
KIN = {9: 8, 10: 9, 11: 10}


def _committed():
    updated = json.loads((C_DIR / "_" / "updated_ids.json").read_text(encoding="utf-8"))
    panel = json.loads((C_DIR / "_" / "panel_ids.json").read_text(encoding="utf-8"))
    links = {k.split(",")[1]: v.split(",")[1] for k, v in panel.items()}
    assert {k.split(",")[0] for k in panel} == {NEW} and {v.split(",")[0] for v in panel.values()} == {OLD}
    own = {k: v for k, v in updated[NEW].items() if k not in links}
    return updated, links, own


def _people(frame, household, year, kin=False):
    """``[((sex, relationship or 0), birth year)]`` of the people of one household; the age
    where no birth year was recorded."""
    f = frame[frame["grappe"].eq(household[0]) & frame["menage"].eq(household[1])]
    born = f["s01q03c"].where(f["s01q03c"].between(1900, 2022), year - f["s01q04a"])
    f = f.assign(born=born)[born.notna() & f["s01q01"].notna()]
    code = f["s01q02"].replace(KIN if year == 2021 else {}) * kin
    return [((int(s), int(k)), int(b)) for s, k, b in zip(f["s01q01"], code, f["born"])]


def _fits(then, now, within=1):
    """How many of ``then`` have a partner of their own in ``now``: same sex (and
    relationship), birth year within ``within``.  Sorted pairing gives the most."""
    n = 0
    for cell in {c for c, _ in then}:
        a, b = (sorted(y for c, y in people if c == cell) for people in (then, now))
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
    before = (C_DIR / "_" / "updated_ids.json").read_bytes()
    spec = importlib.util.spec_from_file_location("senegal_panel_ids_for_test",
                                                  C_DIR / "_" / "panel_ids.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert (C_DIR / "_" / "updated_ids.json").read_bytes() == before
    return module


class TestCommitted:

    def test_the_two_files(self):
        updated, links, own = _committed()
        assert set(updated) == {OLD, NEW} and updated[OLD] == {}
        assert (len(links), len(own)) == (LINKED, OWN) == (6366, 76)
        assert {"29003", "539010", "400012"} <= set(own) and all(links[k] == k for k in NAMES)
        assert {k: v for k, v in links.items() if k != v} == PEOPLE | FOUND and OTHERS in own
        assert "404003" not in links.values() and all(k.isdecimal() for k in links)
        assert all(updated[NEW][k] == v for k, v in links.items())
        assert all(v == PREFIX + k and k.isdecimal() for k, v in own.items())

    def test_id_walk_can_always_tell_a_raw_frame_from_a_walked_one(self):
        updated, links, own = _committed()
        raw_only, walked_only, chained = _walk_partition(updated[NEW])
        assert raw_only == frozenset(own) | {"404003"} | frozenset(FOUND)
        assert walked_only == frozenset(own.values()) | {"404012"} | frozenset(FOUND.values())
        assert chained == SWAPPED

    def test_a_frame_of_the_swapped_two_alone_is_refused_unless_said_to_be_raw(self):
        """585003 and 585010 are each a raw number and the other's served id: without
        another renamed household a wave says nothing.  Refused, never guessed;
        ``derivation_inputs`` says raw."""
        updated, _, own = _committed()
        frame = lambda ids: pd.DataFrame({"x": 1}, index=pd.MultiIndex.from_tuples(
            [(NEW, k) for k in ids], names=["t", "i"]))
        got = lambda d: list(d.index.get_level_values("i"))
        alone = frame(["585003", "585010", "1001"])        # 1001 is linked to itself
        with pytest.raises(IdWalkError):
            id_walk(alone, updated)
        assert got(id_walk(alone, updated, state="raw")) == ["585010", "585003", "1001"]
        # One other renamed household decides it, raw or walked.
        k = sorted(own)[0]
        once = id_walk(frame(["585003", k]), updated)
        assert got(once) == ["585010", own[k]]
        once.attrs = {}
        assert got(id_walk(once, updated)) == ["585010", own[k]]

    def test_the_walk_is_exactly_once_and_leaves_2018_19_alone(self):
        updated, links, own = _committed()
        a, b = sorted(own)[0], sorted(links)[0]
        idx = pd.MultiIndex.from_tuples([(OLD, a), (OLD, b), (NEW, a), (NEW, b), (NEW, "999999")],
                                        names=["t", "i"])
        once = id_walk(pd.DataFrame({"x": range(5)}, index=idx), updated)
        assert list(once.index.get_level_values("i")) == [a, b, own[a], b, "999999"]
        lost = once.copy()
        lost.attrs = {}                       # a derived table has lost the flag
        pd.testing.assert_frame_equal(id_walk(lost, updated), once)

    COVER_18 = pd.DataFrame({"grappe": [1, 1, 2, 3, 4], "menage": [1, 2, 1, 1, 1]})
    COVER_21 = pd.DataFrame({"grappe": [1, 1, 2, 3, 4, 5], "menage": [1, 2, 1, 1, 1, 1],
                             "PanelHH": ["Menage Panel"] + ["Nouveau Ménage"] * 3
                             + ["Menage Panel", "Nouveau Ménage"]})
    # (1,1) panel; (1,2) one of two remains; (2,1) all gone, one newcomer; (3,1) no
    # pre-load; (4,1) flagged panel and all gone; (5,1) new number, all gone.
    ROSTER = pd.DataFrame({"grappe": [1, 1, 1, 2, 2, 3, 4, 5], "menage": [1, 2, 2, 1, 1, 1, 1, 1],
                           "s01q00aa": [1, 1, 2, 2, None, None, 2, 2]})

    def test_the_rule_on_invented_covers(self, gen):
        links, own, base, cur, counts = gen.crosswalk(self.COVER_18, self.COVER_21, self.ROSTER)
        assert links == {"1001": "1001", "1002": "1002"}
        assert own == {k: PREFIX + k for k in ("2001", "3001", "4001")}
        assert counts == {"linked_by_people": 0, "other_people": 0, "panel": 1,
                          "members_remain": 1, "all_preloaded_left": 2, "no_preloaded_roster": 1,
                          "linked_by_name": 0, "found_by_people": 0, "new_key": 1, "linked": 2}
        gen.check(links, own, base, cur)

    def test_the_name_links_only_a_household_without_a_preloaded_roster(self, gen):
        """A pre-loaded roster in 495005 would bring the ordinary rule back."""
        cover = pd.DataFrame({"grappe": [495] * 3, "menage": [1, 5, 6],
                              "PanelHH": ["Menage Panel"] + ["Nouveau Ménage"] * 2})
        roster = cover.assign(s01q00aa=[1, None, None])
        links, own, *_, counts = gen.crosswalk(cover, cover, roster)
        assert set(links) == {"495001", "495005"} and own == {"495006": "E2_495006"}
        assert counts["linked_by_name"] == counts["no_preloaded_roster"] == 1
        assert gen.linked_by_name(cover, roster) == {(495, 5)}
        links, own, *_ = gen.crosswalk(cover, cover, roster.assign(s01q00aa=[1, 2, None]))
        assert set(links) == {"495001"} and set(own) == {"495005", "495006"}

    def test_a_household_linked_by_people_leaves_the_ordinary_rule(self, gen, monkeypatch):
        """(1,1), flagged panel, and (1,2), here all gone, changed places."""
        roster = self.ROSTER.assign(s01q00aa=[1, 2, 2, 2, None, None, 2, 2])
        assert "1002" in gen.crosswalk(self.COVER_18, self.COVER_21, roster)[1]
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2), (1, 2): (1, 1)})
        links, own, base, cur, counts = gen.crosswalk(self.COVER_18, self.COVER_21, roster)
        assert links == {"1001": "1002", "1002": "1001"}
        assert set(own) == {"2001", "3001", "4001"} and counts["linked_by_people"] == 2
        gen.check(links, own, base, cur)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2)})
        with pytest.raises(AssertionError, match="served under one id"):
            gen.check(*gen.crosswalk(self.COVER_18, self.COVER_21, self.ROSTER)[:4])

    def test_the_rule_refuses_a_release_it_was_not_written_for(self, gen):
        with pytest.raises(AssertionError, match="s01q00aa codes"):
            gen.crosswalk(self.COVER_18, self.COVER_21, self.ROSTER.assign(s01q00aa=3))
        with pytest.raises(AssertionError, match="PanelHH vocabulary"):
            gen.crosswalk(self.COVER_18, self.COVER_21.assign(PanelHH="Oui"), self.ROSTER)

    @pytest.mark.parametrize("change,message", [
        (lambda l, o, b, c: (l, {k: v for k, v in o.items() if k != "2001"}, b, c),
         "outside the crosswalk"),
        (lambda l, o, b, c: ({"1001": "1001"}, o, b, c), "outside the crosswalk"),
        (lambda l, o, b, c: (l, {**o, "2001": "9_2001"}, b, c), "not the prefixed"),
        (lambda l, o, b, c: ({**l, "1002": "1001"}, o, b, c), "not the same .*nor one of"),
        (lambda l, o, b, c: ({**l, "5001": "5001"}, o, b, c), "not a 2018-19 household"),
        (lambda l, o, b, c: ({**l, "2001": "2001"}, o, b, c), "both linked and unlinked"),
        (lambda l, o, b, c: (l, o, b, c + ["E2_2001"]), "not digits"),
    ])
    def test_the_generator_refuses_each_fault(self, gen, change, message):
        good = gen.crosswalk(self.COVER_18, self.COVER_21, self.ROSTER)[:4]
        with pytest.raises(AssertionError, match=message):
            gen.check(*change(*good))

    def test_write_gives_the_committed_files(self, gen, monkeypatch, tmp_path):
        _, links, own = _committed()
        monkeypatch.setattr(gen, "_HERE", tmp_path)
        gen.write(links, own)
        for name in ("panel_ids.json", "updated_ids.json"):
            assert (tmp_path / name).read_bytes() == (C_DIR / "_" / name).read_bytes(), name

    def test_the_five_grounds_are_registered(self, gen):
        from lsms_library.derivations import derivation_records, resolve_callable
        records = derivation_records("Senegal")
        for name in [*KEYS, "linked-by-people-not-number"]:
            rec = records[f"Senegal::panel_ids::{name}"]
            assert rec.rows == 0 and list(rec.waves) == [NEW]
            assert callable(resolve_callable(rec.function)) and callable(resolve_callable(rec.inputs))
        assert (gen.EXPECTED["all_preloaded_left"], gen.EXPECTED["no_preloaded_roster"],
                gen.EXPECTED["members_remain"], gen.EXPECTED["linked"]) == (LEFT, NO_ROSTER, REMAIN, LINKED)


def _ids(frame):
    return pd.Series([f"{int(g)}{int(m):03d}" for g, m in zip(frame["grappe"], frame["menage"])],
                     index=frame.index)


@pytest.mark.requires_s3
class TestAgainstTheFiles:

    @pytest.fixture(scope="class")
    def files(self):
        old = get_dataframe(C_DIR / OLD / "Data" / "s00_me_sen2018.dta")
        new = get_dataframe(C_DIR / NEW / "Data" / "s00_me_sen2021.dta", convert_categoricals=True)
        roster = get_dataframe(C_DIR / NEW / "Data" / "s01_me_sen2021.dta", convert_categoricals=False)
        return old, new, roster

    def test_the_committed_crosswalk_is_the_rule_on_the_files(self, files):
        old, new, roster = files
        base, status = set(_ids(old)), roster["s01q00aa"]
        by = _ids(roster)
        answered, stays = set(by[status.notna()]), set(by[status == 1])
        flag = new["PanelHH"].astype(str).str.strip()
        assert flag.value_counts().to_dict() == {"Menage Panel": 6127, "Nouveau Ménage": 993}
        panel, nouveau = set(_ids(new)[flag == "Menage Panel"]), set(_ids(new)[flag != "Menage Panel"])
        assert panel <= base and panel <= stays          # no flagged household has lost everybody
        shared = nouveau & base
        remain, left, none = shared & stays, (shared & answered) - stays, shared - answered
        assert (len(remain), len(left), len(none)) == (REMAIN, LEFT + 1, NO_ROSTER + len(NAMES))
        _, links, own = _committed()
        assert none & set(links) == NAMES and left & set(links) == {"585003"}
        assert set(links) == (panel - {OTHERS}) | remain | NAMES | set(PEOPLE) | set(FOUND)
        assert set(FOUND) <= nouveau - base and OTHERS in panel
        assert set(own) == ((left | none) - NAMES - set(PEOPLE)) | {OTHERS}

    @pytest.fixture(scope="class")
    def rosters(self, files):
        return (get_dataframe(C_DIR / OLD / "Data" / "s01_me_sen2018.dta", convert_categoricals=False),
                files[2][files[2]["s01q00aa"].ne(2)])

    @staticmethod
    def _scores(rosters, now, **how):
        """``{2018-19 menage: people matched}`` over the whole grappe of one household."""
        kin = {"kin": how.pop("kin", False)}
        old, new = rosters
        menages = old.loc[old["grappe"].eq(now[0]), "menage"].astype(int).unique()
        return {m: _fits(_people(old, (now[0], m), 2018, **kin), _people(new, now, 2021, **kin), **how)
                for m in menages}

    def test_the_people_of_the_three(self, rosters):
        """The registered evidence: matched one to one on sex and birth year.  Each target
        is, alone, the best fit of its grappe's whole 2018-19 list."""
        size = lambda k: len(_people(rosters[0], k, 2018))
        for now, then, exact, near, own in (((585, 3), (585, 10), 4, 4, 0),
                                            ((585, 10), (585, 3), 6, 6, 1),
                                            ((404, 3), (404, 12), 7, 7, 0)):
            score = self._scores(rosters, now)
            assert (score[then[1]], score[now[1]]) == (near, own), now
            assert [m for m in score if score[m] == max(score.values())] == [then[1]]
            assert self._scores(rosters, now, within=0)[then[1]] == exact
        assert [size(k) for k in ((585, 10), (585, 3), (404, 12), (404, 3))] == [5, 7, 12, 2]
        assert self._scores(rosters, (404, 3), within=0, kin=True)[12] == 7

    def test_the_people_of_the_four_linked_by_name(self, rosters):
        """Matched on relationship to the head as well: (own number, best other)."""
        def own_and_best_other(now, **how):
            score = self._scores(rosters, now, kin=True, **how)
            return score.pop(now[1]), max(score.values())
        assert own_and_best_other((495, 5)) == (9, 3)
        assert own_and_best_other((368, 3), within=5) == (7, 3)
        assert own_and_best_other((368, 6), within=5) == (2, 3)
        assert own_and_best_other((539, 8), within=5) == (2, 2)
        assert [len(_people(rosters[0], k, 2018)) for k in ((368, 3), (368, 6), (539, 8))] == [9, 3, 2]
        score = self._scores(rosters, (495, 5))                # sex and birth year alone
        assert (score.pop(5), max(score.values())) == (11, 7)
        assert ((1, 1), 1971) in _people(rosters[0], (495, 5), 2018, kin=True)
        assert ((1, 1), 1971) in _people(rosters[1], (495, 5), 2021, kin=True)

    def test_who_is_there_now_is_often_coded_forgotten_in_2018_19(self, files, rosters):
        """The files do not show that another family moved in: s01q00d, 1 new, 2 forgotten."""
        roster = files[2]
        by, (_, links, own) = _ids(roster), _committed()
        del own[OTHERS]                                       # its head is on the list
        listed = set(by[roster["s01q00aa"].notna()])
        left, here = by.isin(set(own) & listed), roster["s01q00aa"].ne(2)
        head = here & roster["s01q02"].eq(1)
        code = roster["s01q00d"].fillna(0).astype(int)
        assert Counter(code[head & left]) == {2: 14, 1: 16, 0: 39}
        assert Counter(code[head & by.isin(set(own) - listed)]) == {2: 3, 1: 1, 0: 2}
        assert code[head & by.isin(set(links))].eq(2).sum() == 93
        every = code[here & by.isin(set(own))].eq(2).groupby(by[here & by.isin(set(own))]).all()
        assert every.sum() == 10
        # Asked only where the cover says the household was interviewed in 2018-19.
        said = _ids(files[1])[files[1]["s00q07d"].astype(str).eq("Oui")]
        assert set(by[head & by.isin(set(own)) & code.gt(0)]) == set(said) & set(own)
        # The list was the whole 2018-19 roster, head included, but for two.
        then = rosters[0].groupby(_ids(rosters[0]))["s01q00a"].agg(lambda s: set(s.astype(int)))
        gone = roster[left & ~here].groupby(by[left & ~here])["membres__id"].agg(
            lambda s: set(s.astype(int)))
        part = {k: (len(gone[k]), len(then[k])) for k in gone.index if gone[k] != then[k]}
        assert part == {"421006": (1, 8), "41001": (2, 4)}
        heads = rosters[0][rosters[0]["s01q02"].eq(1)]
        heads = dict(zip(_ids(heads), heads["s01q00a"].astype(int)))
        assert {k for k in gone.index if heads[k] not in gone[k]} == set(part)

    def test_the_generator_on_the_files_is_the_committed_crosswalk(self, files, gen):
        links, own, base, cur, counts = gen.crosswalk(*files)
        gen.check(links, own, base, cur)
        assert counts == gen.EXPECTED
        assert (links, own) == _committed()[1:]

    @staticmethod
    def _has_raw_variables(name, frame):
        from lsms_library.derivations import derivation_records
        record = derivation_records("Senegal")[f"Senegal::panel_ids::{name}"]
        assert set(record.raw_variables) <= set(frame.columns)

    def test_derivation_inputs_of_the_three_hold_both_rounds(self):
        name = "linked-by-people-not-number"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Senegal").derivation_inputs(f"Senegal::panel_ids::{name}")
        self._has_raw_variables(name, got)
        got = got.reset_index()
        assert got.groupby("t")["i"].agg(set).to_dict() == {
            OLD: {"404003", "404012", "585003", "585010"}, NEW: set(PEOPLE.values())}
        now = got[got["t"].eq(NEW)]
        assert (now["menage"].astype(int).astype(str) + ">" + now["i"]).unique().tolist() == [
            "3>404012", "3>585010", "10>585003"]

    @pytest.mark.parametrize("name", sorted(KEYS))
    def test_derivation_inputs_carry_the_served_ids(self, name):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Senegal").derivation_inputs(f"Senegal::panel_ids::{name}")
        _, links, own = _committed()
        ids = set(got.index.get_level_values("i"))
        self._has_raw_variables(name, got)
        assert len(ids) == KEYS[name]
        assert got["head_s01q00d"].groupby(level="i").nunique(dropna=False).eq(1).all()
        head = got[got["s01q02"].eq(1) & got["s01q00aa"].ne(2)]      # the present head's own code
        assert head["head_s01q00d"].equals(head["s01q00d"].rename("head_s01q00d"))
        assert ids <= set(own.values() if name.endswith("not-linked") else links)
        assert (got["PanelHH"].astype(str) == "Nouveau Ménage").all()
        assert {"all-preloaded-left-not-linked": lambda s: set(s.dropna()) == {2},
                "no-preloaded-roster-not-linked": lambda s: s.isna().all(),
                "no-preloaded-roster-linked-by-name": lambda s: s.isna().all(),
                "nouveau-menage-members-remain-linked":
                    lambda s: s.eq(1).groupby(level="i").any().all()}[name](got["s01q00aa"])

    @private_held_check
    def test_no_served_id_outside_the_crosswalk_is_a_2018_19_id(self):
        """`sample`, a YAML table, and the two 2021-22 script tables."""
        _, links, own = _committed()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country("Senegal")
            tables = {t: getattr(c, t)() for t in ("sample", "housing", "plot_features", "plot_inputs")}
        ids = {t: {w: set(d.index.get_level_values("i")[d.index.get_level_values("t") == w])
                   for w in (OLD, NEW)} for t, d in tables.items()}
        base, now = ids["sample"][OLD], ids["sample"][NEW]
        assert (len(base), len(now)) == (7156, 7120)
        assert base & now == set(links.values())              # the shared ids ARE the crosswalk
        assert set(own.values()) <= now and not set(own) & now
        s = tables["sample"].reset_index()
        later = s.loc[s["t"] == NEW]
        assert later["panel_weight"].notna().equals(later["i"].isin(links.values()))
        for t in ids:
            assert ids[t][NEW] <= now and ids[t][OLD] <= base, t
            assert ids[t][NEW] & set(own.values()), t         # each table holds some of the 75
        assert SWAPPED <= now & ids["housing"][NEW]           # (neither has a plot)

    @private_held_check
    def test_swapped_households_keep_their_current_member_counts(self):
        roster = ll.Country("Senegal").household_roster(waves=[NEW])
        assert roster["Departed"].notna().all()
        size = roster[~roster["Departed"]].groupby(level=["t", "i"]).size()
        assert (size[NEW, "585003"], size[NEW, "585010"]) == (9, 5)

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Senegal"))
        assert report.ok, report
