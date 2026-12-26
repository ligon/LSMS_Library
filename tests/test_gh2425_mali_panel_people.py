"""GH #2425: 44 Mali 2021-22 households whose 2018-19 household is decided by name.

Maintainer, 2026-12-24: 21 have the people of another number's household, nine flagged "Non" have
those of their own number, and fourteen flagged "Oui" are linked to nobody, twelve of them because
other people live there.  The guard of GH #536
(no link to a number in use) gave way to what must hold: no two households linked to one.

Six more, flagged "Non", are linked by their people: ``tests/test_gh2425_ehcvm_people_links.py``.

``TestCommitted`` reads the committed files and invented frames; ``TestAgainstTheFiles``
(``requires_s3``) recounts who matches whom in the raw rosters and reads the served tables.
"""
import importlib.util
import json
import warnings
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = Path(countries_root()) / "Mali"
OLD, NEW = "2018-19", "2021-22"
RAW = "EHCVM21_"
PEOPLE_KEY = "Mali::panel_ids::linked-by-people-not-number"
FLAG_KEY = "Mali::panel_ids::own-number-against-flag-linked"
OTHER_KEY = "Mali::panel_ids::other-people-not-linked"
STILL_KEY = "Mali::panel_ids::other-people-against-roster-not-linked"
LINKED = 5029

# (grappe, number now): (number then, people of 2018-19 found again within one year of birth,
# in the same year, people then, of today's pre-loaded list how many are that household's, list).
PEOPLE = {
    (25, 6): (8, 2, 2, 6, 3, 6), (39, 5): (6, 5, 3, 6, 5, 5), (105, 9): (12, 4, 4, 4, 4, 4),
    (105, 12): (11, 4, 2, 10, 4, 6), (112, 1): (9, 5, 3, 8, 5, 7), (112, 9): (10, 4, 2, 9, 4, 8),
    (150, 10): (12, 23, 13, 43, 24, 36), (164, 8): (12, 6, 3, 11, 6, 6),
    (244, 9): (10, 4, 4, 5, 4, 5), (249, 5): (12, 3, 3, 3, 3, 3), (309, 8): (9, 4, 3, 5, 4, 5),
    (309, 9): (10, 5, 3, 11, 6, 10), (488, 3): (4, 10, 4, 16, 10, 12), (505, 8): (10, 3, 3, 5, 4, 4),
    (660, 7): (8, 3, 1, 5, 4, 5), (705, 5): (7, 2, 1, 5, 3, 4), (740, 9): (10, 4, 3, 5, 1, 1),
    (740, 10): (9, 3, 1, 5, 1, 1), (910, 5): (6, 3, 3, 3, 3, 3), (1084, 10): (12, 2, 2, 4, 2, 2),
    (1145, 10): (12, 4, 4, 4, 2, 4)}
AGAINST_FLAG = {
    (99, 2): (2, 5, 2, 9, 5, 6), (144, 6): (6, 6, 4, 13, 5, 9), (270, 6): (6, 4, 3, 5, 2, 4),
    (271, 8): (8, 3, 3, 6, 3, 4), (1225, 4): (4, 4, 4, 4, 4, 4), (1225, 6): (6, 3, 0, 4, 3, 3),
    (1226, 5): (5, 4, 2, 4, 4, 4), (1229, 4): (4, 6, 2, 11, 6, 6), (1229, 6): (6, 7, 2, 15, 6, 7)}
NOT_LINKED = {(684, 1), (1084, 12)}
#: now: number then.  Flagged "Non", found by comparing the people.
FOUND = {(144, 5): 1, (196, 10): 10, (461, 7): 11, (781, 2): 4, (461, 2): 7, (1059, 1): 1}
# {(grappe, number): (people then, people now, of today's how many are coded forgotten, how many
# new; matches within one, five and ten years of birth)}.  Nobody is recorded as still a member.
OTHER = {
    (27, 10): (4, 3, 3, 0, 0, 0, 1), (95, 4): (5, 5, 2, 3, 0, 1, 3), (423, 11): (1, 3, 0, 0, 0, 0, 0),
    (630, 12): (8, 4, 0, 0, 0, 2, 2), (668, 9): (3, 7, 0, 0, 0, 0, 0), (688, 5): (8, 3, 0, 0, 0, 0, 1),
    (810, 6): (7, 3, 2, 1, 0, 1, 2), (810, 9): (3, 5, 5, 0, 0, 0, 2), (932, 2): (1, 4, 3, 1, 0, 0, 0),
    (1129, 6): (2, 8, 8, 0, 0, 1, 2), (1129, 11): (3, 9, 9, 0, 0, 0, 3)}
STILL = {(45, 2): (6, 3, 1, 0, 0, 0, 3)}         # two of the three are recorded as still members


def _id(grappe, number, prefix=""):
    return f"{prefix}{grappe}{number:03d}"


MOVED = {_id(*k, RAW): _id(k[0], v[0]) for k, v in PEOPLE.items()} | {
    _id(*k, RAW): _id(k[0], v) for k, v in FOUND.items() if k[1] != v}


def _committed():
    read = lambda name: json.loads((C_DIR / "_" / f"{name}_ids.json").read_text())
    links = {k.split(",")[1]: v.split(",")[1] for k, v in read("panel").items()}
    return read("updated"), links


@pytest.fixture(scope="module")
def gen():
    spec = importlib.util.spec_from_file_location("_gh2425_mali_panel_ids", C_DIR / "_/panel_ids.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _people(frame, household, year):
    """``[(sex, birth year)]`` of the people of one household; the age where no year."""
    f = frame[frame["grappe"].eq(household[0]) & frame["menage"].eq(household[1])]
    born = pd.to_numeric(f["s01q03c"], errors="coerce")
    born = born.where(born.between(1900, 2022), year - f["s01q04a"])
    return [(int(s), int(b)) for s, b in zip(f["s01q01"], born) if s == s and b == b]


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


class TestCommitted:
    def test_the_two_files(self):
        updated, links = _committed()
        assert updated[NEW] == links and len(links) == LINKED
        assert {k: v for k, v in links.items() if k != RAW + v} == MOVED
        assert {_id(*k, RAW) for k in set(AGAINST_FLAG) | set(FOUND)} <= set(links)
        assert not {_id(*k, RAW) for k in NOT_LINKED | set(OTHER) | set(STILL) | {(1145, 12), (244, 8), (705, 2), (515, 12)}} & set(links)
        assert all(not updated[w] for w in ("2014-15", "2017-18", OLD))
        assert all(k.startswith(RAW) and not v.startswith(RAW) for k, v in links.items())

    def test_no_two_households_are_linked_to_one(self):
        _, links = _committed()
        assert len(set(links.values())) == len(links)

    def test_the_walk_is_exact_once_and_twice_whatever_the_frame_holds(self):
        """Chains and the swap: 105-9 is 105-12, whose number's household today is 105-11."""
        updated, _ = _committed()
        assert not _walk_partition(updated[NEW])[2]           # no raw id is anybody's target
        frame = lambda ids: pd.DataFrame({"x": 1}, index=pd.MultiIndex.from_tuples(
            [(NEW, k) for k in ids], names=["t", "i"]))
        got = lambda d: list(d.index.get_level_values("i"))
        raw = lambda *ks: [_id(*k, RAW) for k in ks]
        for ids in (raw((740, 9)), raw((740, 10)), raw((740, 9), (740, 10)), raw((105, 9)),
                    raw((105, 9), (105, 12)), raw((112, 1), (112, 9)), raw((309, 8), (309, 9)),
                    raw((1145, 10), (1145, 12)), raw((1084, 10), (1084, 12)), raw((461, 2), (461, 7)),
                    raw((461, 7), (461, 11)), sorted(MOVED)):
            want = [MOVED.get(k, k) for k in ids]
            once = id_walk(frame(ids), updated)
            assert got(once) == want
            once.attrs = {}
            assert got(id_walk(once, updated)) == want

    def _covers(self, **flags):
        base = pd.DataFrame({"grappe": [1] * 5, "menage": [1, 2, 3, 4, 9]})
        cover = pd.DataFrame({"grappe": [1] * 6, "menage": [1, 2, 3, 4, 5, 6],
                              "PanelHH": ["Oui", "Oui", "Oui", "Non", "Oui", "Oui"],
                              "s00q07f1": [1, 1, None, None, None, 1],
                              "s00q07f2": [2, 2, 4, 4, None, 9]})
        return base, cover

    def test_the_rule_on_invented_covers(self, gen, monkeypatch):
        base, cover = self._covers()
        # 1 states number and grappe of 2, and 6 those of 9: neither is confirmed.  3 states a
        # number only and goes by its own; 4 is not flagged; 5 has no 2018-19 household.
        assert gen.crosswalk(base, cover) == ({"1002": "1002", "1003": "1003"}, 2)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2), (1, 2): (1, 9), (1, 3): None})
        monkeypatch.setattr(gen, "OWN_AGAINST_FLAG", frozenset({(1, 4)}))
        assert gen.linked_by_people(cover) == {"1001": "1002", "1002": "1009", "1003": None}
        assert gen.crosswalk(base, cover) == ({"1001": "1002", "1002": "1009", "1004": "1004"}, 1)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {})
        monkeypatch.setattr(gen, "OTHER_PEOPLE", frozenset({(1, 2)}))
        monkeypatch.setattr(gen, "OTHER_PEOPLE_STILL_THERE", frozenset({(1, 3)}))
        assert (gen.other_people(cover), gen.other_people_still_there(cover)) == ({"1002": None}, {"1003": None})
        assert gen.crosswalk(base, cover) == ({"1004": "1004"}, 2)

    @pytest.mark.parametrize("people, against, message", [
        ({(1, 1): (1, 2)}, set(), "linked to one 2018-19 household"),
        ({(1, 1): (1, 4)}, {(1, 4)}, "linked to one 2018-19 household"),
        ({(1, 5): (1, 8)}, set(), "does not exist"),
        ({}, {(1, 5)}, "flagged Oui"),
    ])
    def test_the_generator_refuses(self, gen, monkeypatch, people, against, message):
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", people)
        monkeypatch.setattr(gen, "OWN_AGAINST_FLAG", frozenset(against))
        with pytest.raises(AssertionError, match=message):
            gen.crosswalk(*self._covers())

    @pytest.mark.parametrize("name", ["OTHER_PEOPLE", "OTHER_PEOPLE_STILL_THERE"])
    def test_only_a_flagged_household_can_be_other_people(self, gen, monkeypatch, name):
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {})
        monkeypatch.setattr(gen, "OWN_AGAINST_FLAG", frozenset())
        monkeypatch.setattr(gen, name, frozenset({(1, 4)}))
        with pytest.raises(AssertionError, match="flagged Non"):
            gen.crosswalk(*self._covers())

    def test_write_gives_the_committed_files(self, gen, monkeypatch, tmp_path):
        monkeypatch.setattr(gen, "_HERE", tmp_path)
        gen.write({k.removeprefix(RAW): v for k, v in _committed()[1].items()})
        for name in ("panel_ids.json", "updated_ids.json"):
            assert (tmp_path / name).read_bytes() == (C_DIR / "_" / name).read_bytes(), name

    def test_the_names_are_the_ruled_ones(self, gen):
        assert gen.LINKED_BY_PEOPLE == {**{k: (k[0], v[0]) for k, v in PEOPLE.items()},
                                        **dict.fromkeys(NOT_LINKED)}
        assert gen.OWN_AGAINST_FLAG == set(AGAINST_FLAG)
        assert gen.OTHER_PEOPLE == set(OTHER) and gen.OTHER_PEOPLE_STILL_THERE == set(STILL)
        assert gen.EXPECTED == {"linked": LINKED, "by_people": 21, "against_flag": 9, "found_by_people": 6,
                                "other_people": 12, "not_confirmed": 2}

    def test_the_registry(self):
        from lsms_library.derivations import derivation_records
        contents = (C_DIR / "_/CONTENTS.org").read_text()
        for key, name in ((PEOPLE_KEY, "linked_by_people"), (FLAG_KEY, "own_number_against_flag"),
                          (OTHER_KEY, "other_people"), (STILL_KEY, "other_people_still_there")):
            record = derivation_records("Mali")[key]
            assert record.rows == 0 and record.resolve().__name__ == name
            assert '* ' + record.contents.split('"')[1] in contents


@pytest.mark.requires_s3
class TestAgainstTheFiles:
    @pytest.fixture(scope="class")
    def covers(self, gen):
        return gen._sources()

    @pytest.fixture(scope="class")
    def rosters(self):
        return [get_dataframe(C_DIR / w / "Data" / f"s01_me_mli{w[:4]}.dta", convert_categoricals=False)
                for w in (OLD, NEW)]

    def test_the_committed_files_are_the_rules_output(self, gen, covers):
        links, not_confirmed = gen.crosswalk(*covers)
        assert {RAW + k: v for k, v in links.items()} == _committed()[1] and not_confirmed == 2
        flag = covers[1].set_index([covers[1]["grappe"].astype(int), covers[1]["menage"].astype(int)])["PanelHH"]
        assert Counter(flag[k] for k in PEOPLE) == {"Oui": 13, "Non": 8}
        assert {flag[k] for k in AGAINST_FLAG} == {"Non"} == {flag[k] for k in FOUND}
        assert {flag[k] for k in NOT_LINKED | set(OTHER) | set(STILL)} == {"Oui"}

    def test_what_the_cover_states(self, covers):
        """The counts in the generator's header."""
        c = covers[1]
        panel, number, grappe = c["PanelHH"].eq("Oui"), c["s00q07f2"].notna(), c["s00q07f1"].notna()
        other = number & c["s00q07f2"].ne(c["menage"])
        assert (len(c), panel.sum(), number.sum(), (number & grappe).sum()) == (6143, 5023, 5392, 3042)
        assert number.equals(c["s00q08"].astype(str).eq("Rempli, ménage sélectionné"))
        assert ((number & panel).sum(), (number & ~panel).sum()) == (5007, 385)
        assert (other.sum(), (other & panel).sum(), (other & ~panel).sum()) == (248, 100, 148)
        cell = lambda m: int((panel & m).sum())
        assert [cell(number & grappe & ~other), cell(number & grappe & other),
                cell(number & ~grappe & ~other), cell(number & ~grappe & other),
                cell(~number)] == [2986, 11, 1921, 89, 16]

    def test_the_people(self, rosters):
        """The registered evidence of all 30, and that more of each list belongs to the household
        named than to any other of the grappe."""
        old, new = rosters
        born = lambda f, year: (lambda b: b.where(b.between(1900, 2022), year - f["s01q04a"]))(
            pd.to_numeric(f["s01q03c"], errors="coerce"))
        then = {(int(g), int(m), int(n)): (s, b) for g, m, n, s, b in zip(
            old["grappe"], old["menage"], old["s01q00a"], old["s01q01"], born(old, 2018))}
        on_list = new[new["s01q00aa"].eq(1) & new["membres__id"].notna()].assign(b=born(new, 2021))

        def of_the_list(now, number):
            f = on_list[on_list["grappe"].eq(now[0]) & on_list["menage"].eq(now[1])]
            was = [then.get((now[0], number, int(m)), (0, 0)) for m in f["membres__id"]]
            return sum(s == x and abs(b - y) <= 2 for s, b, (x, y) in zip(f["s01q01"], f["b"], was)), len(f)

        for now, (number, *want) in {**PEOPLE, **AGAINST_FLAG}.items():
            a, b = _people(old, (now[0], number), 2018), _people(new, now, 2021)
            hits, size = of_the_list(now, number)
            assert [_fits(a, b), _fits(a, b, 0), len(a), hits, size] == want, now
            others = set(old.loc[old["grappe"].eq(now[0]), "menage"].astype(int)) - {number}
            assert max(of_the_list(now, m)[0] for m in others) < hits, now
        for k in NOT_LINKED:
            assert _fits(_people(old, k, 2018), _people(new, k, 2021)) == 0, k

    def test_the_other_people(self, rosters, covers):
        """The registered evidence of the twelve."""
        old, new = rosters
        cover = covers[1].set_index(["grappe", "menage"])["s00q08"].astype(str)
        for k, want in {**OTHER, **STILL}.items():
            a, b = _people(old, k, 2018), _people(new, k, 2021)
            now = new[new["grappe"].eq(k[0]) & new["menage"].eq(k[1])]
            assert (len(a), len(b), now["s01q00d"].eq(2).sum(), now["s01q00d"].eq(1).sum(),
                    *(_fits(a, b, w) for w in (1, 5, 10))) == want, k
            assert now["s01q00aa"].eq(1).sum() == (2 if k in STILL else 0), k
        assert {k for k in OTHER if "remplacement" in cover[k]} == {(423, 11), (630, 12), (688, 5)}
        # 45-2: the two recorded as still members, by number, then and now (sex, birth year).
        was = old[old["grappe"].eq(45) & old["menage"].eq(2)].set_index("s01q00a")
        now = new[new["grappe"].eq(45) & new["menage"].eq(2) & new["s01q00aa"].eq(1)].set_index("membres__id")
        pair = lambda f, n: (int(f.loc[n, "s01q01"]), int(f.loc[n, "s01q03c"]))
        assert {int(n): (pair(was, n), pair(now, n)) for n in now.index} == {
            1: ((1, 1977), (2, 1974)), 6: ((1, 2000), (1, 2006))}

    def test_who_is_still_a_member_of_the_linked(self, rosters):
        """146 linked households have nobody recorded as still a member (142 before the six of FOUND);
        in ten of them, and in 388 of all linked ones, nobody matches."""
        _, links = _committed()
        old, new = rosters
        bare = {_id(int(g), int(m)): (int(g), int(m)) for f in rosters
                for g, m in zip(f["grappe"], f["menage"])}
        then, now = ({(int(g), int(m)): f for (g, m), f in frame.groupby(["grappe", "menage"])}
                     for frame in rosters)
        silent = {k for k in links if not now[bare[k.removeprefix(RAW)]]["s01q00aa"].eq(1).any()}
        nobody = {k for k, v in links.items() if not _fits(
            _people(then[bare[v]], bare[v], 2018),
            _people(now[bare[k.removeprefix(RAW)]], bare[k.removeprefix(RAW)], 2021))}
        assert (len(silent), len(nobody), len(silent & nobody)) == (146, 388, 10)

    def test_the_248_that_state_another_number(self, rosters, covers):
        """The rule of ``CONTENTS.org`` ("Clear, by one of two tests"), on both numbers of each."""
        old, new = rosters
        keys = lambda f: zip(f["grappe"].astype(int), f["menage"].astype(int))
        then, now = ({k: _people(f, k, year) for k, f in frame.groupby(["grappe", "menage"])}
                     for frame, year in ((old, 2018), (new, 2021)))
        born = lambda f, year: pd.to_numeric(f["s01q03c"], errors="coerce").where(
            lambda b: b.between(1900, 2022), year - f["s01q04a"])
        was = {(*k, n): v for k, n, *v in zip(keys(old), old["s01q00a"], old["s01q01"], born(old, 2018))}
        listed = {k: [] for k in now}
        on = new[new["s01q00aa"].eq(1)]
        for k, *v in zip(keys(on), on["membres__id"], on["s01q01"], born(on, 2021)):
            listed[k].append(v)

        def of_the_list(k, target):
            pairs = [(was.get((*target, n), (0, 0)), (sex, year)) for n, sex, year in listed[k]]
            return sum(a[0] == b[0] and abs(a[1] - b[1]) <= 2 for a, b in pairs)

        def clear(k, target):
            if target not in then:
                return False
            others = [m for m in then if m[0] == target[0] and m != target]
            people, on_list = _fits(then[target], now[k]), of_the_list(k, target)
            return (((people >= 3 and people >= .6 * len(then[target])) or people == len(then[target]))
                    and all(_fits(then[m], now[k]) < people for m in others)) or (
                on_list >= 2 and 2 * on_list >= len(listed[k])
                and all(of_the_list(k, m) < on_list for m in others))
        c, got = covers[1], {True: Counter(), False: Counter()}
        for k, flag, grappe, number in zip(keys(c), c["PanelHH"], c["s00q07f1"], c["s00q07f2"]):
            if number != number or number == k[1]:
                continue
            stated = (k[0] if grappe != grappe else int(grappe), int(number))
            # Linked before GH #2425: flagged, no grappe beside the other number, own number in 2018-19.
            held = flag == "Oui" and grappe != grappe and k in then
            found = [name for name, m in (("own", k), ("stated", stated)) if clear(k, m)]
            most = max(_fits(then.get(m, []), now[k]) for m in (k, stated))
            got[held][found[0] if found else "unclear" if most > 1 else "neither"] += 1
            assert len(found) < 2, k
        assert got == {True: {"own": 28, "stated": 3, "unclear": 40, "neither": 17},
                       False: {"own": 5, "stated": 18, "unclear": 68, "neither": 69}}

    @pytest.mark.parametrize("key, names", [
        (PEOPLE_KEY, set(PEOPLE) | NOT_LINKED), (FLAG_KEY, set(AGAINST_FLAG)), (OTHER_KEY, set(OTHER)),
        (STILL_KEY, set(STILL))])
    def test_derivation_inputs_hold_both_rounds(self, key, names):
        from lsms_library.derivations import derivation_records
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Mali").derivation_inputs(key)
        assert set(derivation_records("Mali")[key].raw_variables) <= set(got.columns)
        ids, links = got.reset_index().groupby("t")["i"].agg(set), _committed()[1]
        assert ids[NEW] == {links.get(_id(*k, RAW), _id(*k, RAW)) for k in names}
        targets = {_id(k[0], PEOPLE[k][0]) for k in names if k in PEOPLE}
        assert ids[OLD] == {_id(*k) for k in names} | targets

    def test_the_served_tables(self):
        """The ids shared with 2018-19 ARE the crosswalk, in every table; an unlinked household
        keeps its raw id beside the one that has its number's 2018-19 id."""
        country, links = ll.Country("Mali"), _committed()[1]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            tables = {t: getattr(country, t)() for t in
                      ("sample", "household_roster", "food_acquired", "housing", "plot_features")}
        ids = {t: {w: set(d.index.get_level_values("i")[d.index.get_level_values("t") == w])
                   for w in (OLD, NEW)} for t, d in tables.items()}
        now, then = ids["sample"][NEW], ids["sample"][OLD]
        assert ids["food_acquired"][OLD] - then == {"1000", "2000", "5000"}      # household number 0
        ids["food_acquired"][OLD] &= then
        assert (len(now), len(then)) == (6143, 6602) and now & then == set(links.values())
        assert {_id(*k, RAW) for k in NOT_LINKED | set(OTHER) | set(STILL) | {(1145, 12)}} | {"1084012", "1145012"} <= now
        for t in tables:
            assert ids[t][NEW] <= now and ids[t][OLD] <= then and not ids[t][NEW] & set(links), t
        size = tables["household_roster"].groupby(level=["t", "i"]).size()
        for household, people in {"740010": 7, "740009": 5, "1145012": 12, RAW + "1145012": 6,
                                  "105012": 5, "105011": 6}.items():
            assert size[NEW, household] == people, household
        strata = tables["sample"].reset_index().drop_duplicates(["t", "i"]).set_index(["t", "i"])["strata"]
        assert sum(strata[OLD, i] != strata[NEW, i] for i in links.values()) == 420    # sampling.yml

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Mali"))
        assert report.ok, report
