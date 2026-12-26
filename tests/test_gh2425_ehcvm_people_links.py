"""GH #2425: EHCVM households of 2021-22 that are linked to 2018-19 by their people, by name.

Maintainer, 2026-12-24.  Senegal: ten households with a number 2018-19 does not use, found by
comparing the people of every household without a link with every 2018-19 list of its grappe
(``bench/ehcvm_people_search.py``: the rule, and how often it is wrong), and 276005, which has
other people and gets an id of its own.  Burkina Faso: three whose people are not those of the
number on the cover.  Niger and Mali: nine that the survey marks as new.  The maintainer linked them
knowing that; four more are only listed.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) recounts the evidence from the raw rosters with
functions of its own, and compares the search with it.
"""
from __future__ import annotations

import ast
import importlib.util
import itertools
import json
import sys
import warnings
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

OLD, NEW = "2018-19", "2021-22"
#: country: {group: {now: (then, people then, people now born by 2018, within a year, exact, exact
#: in the best other 2018-19 household of the grappe)}}
EVIDENCE = {
    "Senegal": {
        "passes_rule": {(84, 13): (2, 9, 7, 7, 7, 1), (105, 14): (5, 10, 11, 10, 8, 2),
                        (115, 13): (8, 16, 14, 10, 9, 3), (456, 14): (9, 8, 4, 4, 4, 1),
                        (571, 14): (5, 9, 14, 7, 5, 2), (577, 13): (9, 18, 6, 6, 5, 1)},
        "read_unseen": {(316, 13): (11, 15, 16, 9, 7, 6), (421, 13): (10, 6, 4, 3, 3, 1)},
        "read_openly": {(446, 13): (10, 5, 7, 4, 2, 3), (446, 14): (8, 9, 7, 4, 2, 2)}},
    "Niger": {"passes_rule": {(221, 18): (9, 9, 9, 7, 5, 3)},
              "read_unseen": {(221, 19): (3, 14, 12, 10, 9, 4), (221, 20): (12, 12, 11, 8, 7, 3)}},
    "Mali": {"passes_rule": {(144, 5): (1, 14, 12, 9, 6, 2), (196, 10): (10, 11, 11, 8, 7, 3),
                             (461, 7): (11, 8, 8, 5, 4, 1), (781, 2): (4, 5, 5, 4, 4, 1)},
             "read_unseen": {(461, 2): (7, 7, 3, 3, 3, 1), (1059, 1): (1, 6, 6, 4, 4, 2)}},
}
#: Listed in the notes and not linked: the same figures.
LISTED = {"Niger": {(221, 17): (6, 9, 11, 5, 5, 4)},
          "Mali": {(469, 11): (11, 8, 7, 5, 3, 3), (536, 8): (6, 7, 9, 4, 4, 1), (780, 6): (10, 8, 7, 5, 2, 2)}}
#: The named whose head is more than one year off: by how many years.
HEAD_OFF = {(221, 19): 2, (221, 20): 7, (1059, 1): 2}
#: The search on the links before it: cover speaks for a repeat -> (pairs with a number nobody
#: held, how many pass, pairs with a number that is held, how many pass).
RATES = {"Senegal": {True: (382, 6, 1291, 0), False: (1965, 2, 5466, 1)},
         "Burkina_Faso": {True: (110, 0, 70, 0)},
         "Niger": {True: (117, 1, 434, 1), False: (2285, 1, 4953, 3)},
         "Mali": {True: (1877, 5, 2346, 1), False: (4324, 3, 4832, 0)}}
#: Every other household that passes, whether its number is held or not.
PASSES_BUT = {"Senegal": {(311, 14): 3, (443, 14): 11, (597, 13): 9}, "Burkina_Faso": {},
              "Niger": {(164, 23): 3, (241, 23): 7, (294, 28): 1, (327, 18): 7, (409, 19): 4},
              "Mali": {(155, 7): 7, (419, 2): 10, (498, 4): 6, (1015, 4): 8, (1032, 9): 4}}
SUFFIX = {"Senegal": "sen", "Burkina_Faso": "bfa", "Niger": "ner", "Mali": "mli"}
#: What a country's ids begin with in 2018-19, and its raw ones in 2021-22.
PREFIX = {"Senegal": ("", ""), "Niger": ("E_", "E_"), "Mali": ("", "EHCVM21_")}
#: Burkina Faso: now -> (the cover's number, the one it is linked to).
BURKINA = {(71, 91): (140, 141), (118, 111): (50, 49), (575, 101): (29, 31)}


def _load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    saved = list(sys.path), sys.modules.pop("burkina_faso", None)
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = saved[0]
        sys.modules.pop("burkina_faso", None)
        if saved[1] is not None:
            sys.modules["burkina_faso"] = saved[1]
    return module


@pytest.fixture(scope="module")
def search():
    return _load(Path(__file__).parents[1] / "bench" / "ehcvm_people_search.py", "ehcvm_people_search")


def _gen(country):
    return _load(countries_root() / country / "_" / "panel_ids.py", f"{country}_people_links_for_test")


def _links(country):
    panel = json.loads((countries_root() / country / "_" / "panel_ids.json").read_text(encoding="utf-8"))
    return {k.split(",")[1]: v.split(",")[1] for k, v in panel.items()}


def _named(country):
    return {k: v[0] for group in EVIDENCE[country].values() for k, v in group.items()}


def _raw(country, k):
    return f"{PREFIX[country][1]}{k[0]}{k[1]:03d}"


def _served(country):
    """``{raw 2021-22 id: 2018-19 id}`` of the named."""
    return {_raw(country, k): f"{PREFIX[country][0]}{k[0]}{v:03d}" for k, v in _named(country).items()}


class TestCommitted:

    @pytest.mark.parametrize("country", sorted(EVIDENCE))
    def test_the_generator_the_search_and_this_file_name_the_same(self, country, search):
        gen = _gen(country)
        assert {g: {k: v[0] for k, v in pairs.items()} for g, pairs in EVIDENCE[country].items()} == {
            g: {k: v[1] for k, v in pairs.items()} for g, pairs in gen.FOUND_BY_PEOPLE.items()}
        assert search.FOUND[country] == _named(country)
        assert all(k[0] == v[0] for pairs in gen.FOUND_BY_PEOPLE.values() for k, v in pairs.items())

    def test_the_ids(self):
        for country in EVIDENCE:
            links, named = _links(country), _served(country)
            assert {k: links[k] for k in named} == named and len(set(links.values())) == len(links)
            assert not {_raw(country, k) for k in LISTED.get(country, {})} & set(links)
        links = _links("Senegal")
        assert "276005" not in {*links, *links.values()} and links["276002"] == "276002"
        links = _links("Burkina_Faso")
        assert {k: links[f"{k[0]}{k[1]:03d}"] for k in BURKINA} == {
            k: f"{k[0]}0{v[1]:02d}" for k, v in BURKINA.items()}
        # The two others with the people of two households keep the number on the cover.
        assert (links["161128"], links["396080"]) == ("1610118", "3960103")

    def test_every_name_is_in_the_registry_and_the_notes(self):
        from lsms_library.derivations import derivation_records, resolve_callable
        for country, key, names in (
                *((c, "found-by-people-linked", [(k, (k[0], v)) for k, v in _named(c).items()])
                  for c in EVIDENCE),
                *((c, "found-by-people-linked", [(k, None) for k in names]) for c, names in LISTED.items()),
                ("Senegal", "other-people-not-linked", [((276, 5), (276, 2))]),
                ("Burkina_Faso", "linked-by-people-not-number", [((71, 91), None), ((118, 111), None),
                                                                ((575, 101), None)])):
            record = derivation_records(country)[f"{country}::panel_ids::{key}"]
            assert record.rows == 0 and list(record.waves) == [NEW]
            assert callable(resolve_callable(record.function)) and callable(resolve_callable(record.inputs))
            notes = (countries_root() / country / "_" / "CONTENTS.org").read_text(encoding="utf-8")
            assert record.contents.split('"')[1] in notes
            for pair in names:
                for k in filter(None, pair):
                    assert f"{k[0]}-{k[1]}" in record.rule + str(record.assumptions), (country, k)
                    assert f"{k[0]}-{k[1]}" in notes or f"{k[0]}{k[1]:03d}" in notes, (country, k)

    # Senegal's generator on invented covers.  (84,13) and (276,5) are its real names.
    COVER_18 = pd.DataFrame({"grappe": [84, 84, 276], "menage": [1, 2, 5]})
    COVER_21 = pd.DataFrame({"grappe": [84, 84, 84, 276], "menage": [1, 13, 14, 5],
                             "PanelHH": ["Menage Panel", "Nouveau Ménage", "Nouveau Ménage", "Menage Panel"],
                             "s00q07d": "Oui"})
    ROSTER = pd.DataFrame({"grappe": [84, 84, 84, 276], "menage": [1, 13, 14, 5], "s01q00aa": 1})

    def test_the_names_on_invented_covers(self):
        gen = _gen("Senegal")
        links, own, base, cur, counts = gen.crosswalk(self.COVER_18, self.COVER_21, self.ROSTER)
        assert links == {"84001": "84001", "84013": "84002"} and own == {"276005": "E2_276005"}
        assert (counts["found_by_people"], counts["other_people"], counts["new_key"]) == (1, 1, 1)
        gen.check(links, own, base, cur)
        assert gen.found_by_people(self.COVER_21) == {(84, 13): (84, 2)}
        assert gen.other_people(self.COVER_21) == {(276, 5)}

    def test_senegal_refuses_a_name_that_does_not_fit_the_files(self, monkeypatch):
        gen = _gen("Senegal")
        run = lambda a=self.COVER_18, b=self.COVER_21, c=self.ROSTER: gen.crosswalk(a, b, c)
        with pytest.raises(AssertionError, match=r"interviewed in 2018-19.*\(84, 13\)"):
            run(b=self.COVER_21.assign(s00q07d=["Oui", "Non", "Oui", "Oui"]))
        with pytest.raises(AssertionError, match=r"its number is a 2018-19 one.*\(84, 13\)"):
            run(a=pd.concat([self.COVER_18, pd.DataFrame({"grappe": [84], "menage": [13]})]))
        with pytest.raises(AssertionError, match=r'nobody is "still a member".*\(84, 13\)'):
            run(c=self.ROSTER.assign(s01q00aa=[1, 2, 1, 1]))
        with pytest.raises(AssertionError, match="nobody still there anyway"):
            run(c=self.ROSTER.assign(s01q00aa=[1, 1, 1, 2]))
        with pytest.raises(AssertionError, match="not a 2018-19 household"):
            gen.check(*run(a=self.COVER_18[self.COVER_18["menage"].ne(2)])[:4])
        # Two on one id: today's 84-2 is there too.
        again = {"grappe": [84], "menage": [2]}
        with pytest.raises(AssertionError, match="served under one id"):
            gen.check(*run(b=pd.concat([self.COVER_21, pd.DataFrame(
                {**again, "PanelHH": "Menage Panel", "s00q07d": "Oui"})]),
                c=pd.concat([self.ROSTER, pd.DataFrame({**again, "s01q00aa": 1})]))[:4])
        good = run()[:4]
        monkeypatch.setattr(gen, "FOUND_BY_PEOPLE", {"passes_rule": {(84, 13): (276, 5)}})
        with pytest.raises(AssertionError, match="another grappe"):
            gen.check(*good)

    # Niger's and Mali's: (221,18) and (144,5) are real names.
    def niger(self, gen, base=((221, 1), (221, 9)), rows=((221, 18), (221, 1)),
              panel=("Ménage non-panel", "Ménage panel"), dwelling=("Oui", "Oui"), list_=(None, 1)):
        key = {"grappe": [r[0] for r in rows], "menage": [r[1] for r in rows]}
        cover = pd.DataFrame({**key, "PanelHH": panel, "s00q07d": ["Non", *["Oui"] * (len(rows) - 1)],
                              "s00q07e": dwelling, "s00q07f1": None, "s00q07f2": None})
        out = gen.ehcvm_crosswalk(list(base), cover, pd.DataFrame({**key, "s01q00aa": list_}))
        gen.check(*out[:4])
        return out

    def test_niger_links_a_name_against_the_cover_only_if_it_fits_the_files(self, monkeypatch):
        gen = _gen("Niger")
        links, own, _, _, counts = self.niger(gen)
        assert links == {"E_221018": "E_221009", "E_221001": "E_221001"} and own == {}
        assert (counts["found_by_people"], counts["not_panel"], counts["linked"]) == (1, 0, 2)
        flagged, said, two = ("Ménage panel",) * 2, r"\(221, 18\), linked by name", ((221, 18), (221, 9))
        for change in (dict(panel=flagged), dict(dwelling=("Non", "Oui")), dict(dwelling=(None, "Oui")),
                       dict(list_=(1, 1)), dict(base=((221, 1), (221, 9), (221, 18)))):
            with pytest.raises(AssertionError, match=said):
                self.niger(gen, **change)
        with pytest.raises(AssertionError, match="served under one id"):       # today's 221-9 is there too
            self.niger(gen, rows=two)
        with pytest.raises(AssertionError, match="not a 2018-19 household"):
            self.niger(gen, base=((221, 1),))
        monkeypatch.setattr(gen, "FOUND_BY_PEOPLE", {"passes_rule": {(221, 18): (222, 9)}})
        with pytest.raises(AssertionError, match="another grappe"):
            self.niger(gen, base=((221, 1), (222, 9)))

    def test_mali_links_a_name_against_the_cover_only_if_it_fits_the_files(self, monkeypatch):
        gen = _gen("Mali")

        def run(base=((144, 1), (144, 2)), rows=((144, 5), (144, 2)), panel=("Non", "Oui"), dwelling="Oui"):
            frame = lambda keys: pd.DataFrame(keys, columns=["grappe", "menage"])
            return gen.crosswalk(frame(base), frame(rows).assign(
                PanelHH=panel, s00q07e=[dwelling, "Oui"], s00q07f1=None, s00q07f2=[9, 2]))
        assert run() == ({"144005": "144001", "144002": "144002"}, 0)
        for change in (dict(panel=("Oui", "Oui")), dict(dwelling="Non"), dict(dwelling=None)):
            with pytest.raises(AssertionError, match="144005 is named as flagged Non in the same dwelling"):
                run(**change)
        with pytest.raises(AssertionError, match="does not exist"):
            run(base=((144, 2),))
        with pytest.raises(AssertionError, match="linked to one 2018-19 household"):
            run(rows=((144, 5), (144, 1)))
        monkeypatch.setattr(gen, "FOUND_BY_PEOPLE", {"passes_rule": {(144, 5): (145, 1)}})
        with pytest.raises(AssertionError, match="another grappe"):
            run(base=((145, 1), (144, 2)))

    def test_mali_refuses_a_name_that_is_in_no_file(self, monkeypatch):
        gen = _gen("Mali")
        names = {*gen.LINKED_BY_PEOPLE, *gen.OWN_AGAINST_FLAG, *gen.OTHER_PEOPLE, *gen.OTHER_PEOPLE_STILL_THERE,
                 *_named("Mali")}
        cover = pd.DataFrame(sorted(names), columns=["grappe", "menage"])
        gen.check_names(cover)
        for i, k in enumerate(sorted(names)):
            if k in _named("Mali"):
                with pytest.raises(AssertionError, match=f"no 2021-22 household.*{k[0]}{k[1]:03d}"):
                    gen.check_names(cover.drop(index=i))

    @pytest.mark.parametrize("country,names,name", [
        ("Niger", "FOUND_BY_PEOPLE", {"passes_rule": {(221, 99): (221, 9)}}),
        ("Niger", "OTHER_PEOPLE", ((100, 99),)),
        ("Senegal", "OTHER_PEOPLE", ((276, 99),)),
        ("Senegal", "FOUND_BY_PEOPLE", {"passes_rule": {(84, 99): (84, 2)}}),
        ("Burkina_Faso", "LINKED_BY_PEOPLE", {(71, 999): (71, 141)}),
    ])
    def test_a_name_that_is_in_no_file_is_refused(self, country, names, name, monkeypatch):
        gen = _gen(country)
        current = list(json.loads((countries_root() / country / "_" / "updated_ids.json").read_text())[NEW])
        gen.check_names(current)
        monkeypatch.setattr(gen, names, name)
        with pytest.raises(AssertionError, match="no 2021-22 household.*99"):
            gen.check_names(current)

    @pytest.mark.parametrize("country", sorted(SUFFIX))
    def test_the_script_writes_only_what_it_was_ruled_on(self, country, monkeypatch):
        """The ``__main__`` block itself: with other counts, or when a check fails, nothing is written."""
        gen, written = _gen(country), []
        blocks = [n.body for n in ast.parse(Path(gen.__file__).read_text(encoding="utf-8")).body
                  if isinstance(n, ast.If) and ast.unparse(n.test) == "__name__ == '__main__'"]
        assert len(blocks) == 1
        run = lambda: exec(compile(ast.Module(blocks[0], []), gen.__file__, "exec"), vars(gen))

        def refuse(*_):
            raise AssertionError("refused")

        def patch(counts):
            sized = lambda name: lambda *_: dict.fromkeys(range(counts[name]), "")
            stubs = {"_sources": lambda: (None,) * 3, "ecvma_links": dict, "check": lambda *_: None,
                     "check_names": lambda *_: None, "write": lambda *a: written.append(a)}
            crosswalk = lambda *_: ({}, {}, [], [], counts)
            if country == "Mali":                   # counts the named itself
                stubs |= {"_sources": lambda: (None,) * 2, "linked_by_people": sized("by_people"),
                          "own_number_against_flag": sized("against_flag"), "found_by_people": sized("found_by_people"),
                          "other_people": sized("other_people"), "other_people_still_there": lambda *_: {}}
                crosswalk = lambda *_: (sized("linked")(), counts["not_confirmed"])
            stubs["ehcvm_crosswalk" if country == "Niger" else "crosswalk"] = crosswalk
            for name, stub in stubs.items():
                if hasattr(gen, name):
                    monkeypatch.setattr(gen, name, stub)
        patch(dict(gen.EXPECTED))
        run()
        assert len(written) == 1
        for name in gen.EXPECTED:
            patch({**gen.EXPECTED, name: gen.EXPECTED[name] + 1})
            with pytest.raises(AssertionError, match="no longer gives the counts"):
                run()
        for name in ("check", "check_names"):
            if hasattr(gen, name):
                patch(dict(gen.EXPECTED))
                monkeypatch.setattr(gen, name, refuse)
                with pytest.raises(AssertionError, match="refused"):
                    run()
        assert len(written) == 1


class TestTheRule:
    """``bench/ehcvm_people_search.py`` on invented households: (sex, birth year, relationship)."""

    THEN = [(1, 1960, 1), (2, 1970, 2), (1, 1995, 3), (2, 2000, 3), (2, 2005, 3), (1, 2010, 3)]

    def row(self, search, now, margin=2, then=None):
        return {**search.compare(then or self.THEN, now), "margin": margin}

    @pytest.mark.parametrize("dtype", ["Int64", "float64"])
    def test_blank_relationship_and_uncoded_presence(self, search, monkeypatch, dtype):
        records = pd.DataFrame({
            "grappe": [1] * 4, "menage": [4] * 4, "s01q01": [1, 2, 1, 2],
            "s01q03c": [1971, 1981, 1991, 2019], "s01q04a": [50, 40, 30, 2],
            "s01q00aa": pd.Series([1, None, 2, 1], dtype=dtype),
            "s01q02": pd.Series([None, 2, 3, 3], dtype=dtype),
        })
        monkeypatch.setattr(search, "_file", lambda *a, **kw: records)
        assert search.people("Senegal", NEW) == {(1, 4): [(1, 1971, 0), (2, 1981, 2)]}

    def test_occupied_number_must_be_in_the_same_grappe(self, search, monkeypatch, tmp_path):
        monkeypatch.setattr(search, "countries_root", lambda: tmp_path)
        monkeypatch.setattr(search, "_households", lambda c, w: [(1, 1), (2, 1)])
        panel = tmp_path / "Senegal" / "_" / "panel_ids.json"
        panel.parent.mkdir(parents=True)
        key = f"{NEW},1001"
        panel.write_text(json.dumps({key: f"{OLD},1001"}), encoding="utf-8")
        assert search.links("Senegal", after=True) == {(1, 1): 1}
        panel.write_text(json.dumps({key: f"{OLD},2001"}), encoding="utf-8")
        with pytest.raises(ValueError, match="cross-grappe"):
            search.links("Senegal", after=True)

    def test_each_condition_is_needed(self, search):
        now = [(1, 1961, 1), (2, 1970, 2), (1, 1995, 3), (2, 2000, 3)]
        ok = self.row(search, now)
        assert (ok["within_1"], ok["exact"], ok["head"], ok["spouses"], ok["children"]) == (4, 3, 1, 1, 2)
        assert search.passes(ok) and not search.passes(self.row(search, now, margin=1))
        change = lambda i, person: [*now[:i], person, *now[i + 1:]]
        assert not search.passes(self.row(search, change(0, (1, 1962, 1))))       # the head, two years off
        assert not search.passes(self.row(search, change(0, (2, 1960, 1))))       # a woman
        assert not search.passes(self.row(search, change(2, (1, 1996, 3))))       # two exact
        # Without the spouse: two children who are half of the shorter list of children.
        alone = [(1, 1960, 1), (1, 1995, 3), (2, 2000, 3)]
        assert search.passes(self.row(search, alone))
        assert not search.passes(self.row(search, [(1, 1960, 1), (1, 1995, 3), (2, 2000, 8)]))
        others = [(2, y, 3) for y in (1980, 1984, 1988)]
        assert not search.passes(self.row(search, alone + others, then=self.THEN + [(1, 1985, 3)]))
        # Half of the smaller household: 4 of 9 are not.
        crowd = [(1, y, 8) for y in range(1930, 1955, 5)]
        assert not search.passes(self.row(search, now + crowd, then=self.THEN + [(2, 1920, 8)] * 6))

    def test_the_pairing_finds_the_most(self, search):
        a, b = [(1, 2000, 0), (1, 2001, 0)], [(1, 2001, 0), (1, 2002, 0)]
        assert (search.pairs(a, b, 1), search.pairs(a, b, 0)) == (2, 1)
        assert search.pairs(a, [(2, 2000, 0)], 1) == 0

    def test_a_person_cannot_match_two_members_of_the_other_roster(self, search):
        one = [(1, 2001, 3)]
        either_side = [(1, 2000, 3), (1, 2002, 3)]
        for then, now in ((one, either_side), (either_side, one)):
            assert search.pairs(then, now, 1) == 1
            assert search.pairs(then, now, 0) == 0
        assert search.pairs(one * 2, one, 0) == 1
        assert search.pairs(one * 2, one * 2, 0) == 2


def _most(then, now, within):
    """The most people that can be paired, by augmenting paths: not the search's method."""
    fits = [[j for j, (s, b) in enumerate(now) if s == sex and abs(b - born) <= within] for sex, born in then]
    taken = {}

    def place(i, seen):
        for j in fits[i]:
            if j not in seen:
                seen.add(j)
                if j not in taken or place(taken[j], seen):
                    taken[j] = i
                    return True
        return False
    return sum(place(i, set()) for i in range(len(then)))


@pytest.mark.requires_s3
class TestAgainstTheFiles:

    @staticmethod
    def _rosters(country):
        """``{wave: {(grappe, menage): [(sex, birth year)]}}``, read here and not by the search."""
        out = {}
        for wave, year in ((OLD, 2018), (NEW, 2021)):
            sub = "Data/Panel" if (country, wave) == ("Burkina_Faso", NEW) else "Data"
            d = get_dataframe(countries_root() / country / wave / sub / f"s01_me_{SUFFIX[country]}{year}.dta",
                              convert_categoricals=False)
            if wave == NEW:
                d = d[d["s01q00aa"].ne(2)]
            born = pd.to_numeric(d["s01q03c"], errors="coerce")               # text in Niger 2021-22
            born = born.where(born.between(1900, 2022))
            born = born.fillna(year - d["s01q04a"].where(d["s01q04a"].lt(120)))
            d = d.assign(born=born)[born.notna() & d["s01q01"].notna() & (born.le(2018) | (wave == OLD))]
            out[wave] = {tuple(map(int, k)): list(zip(g["s01q01"].astype(int), g["born"].astype(int)))
                         for k, g in d.groupby(["grappe", "menage"])}
        return out

    @pytest.mark.parametrize("country", sorted(EVIDENCE))
    def test_the_evidence(self, country):
        rosters = self._rosters(country)
        then, now = rosters[OLD], rosters[NEW]
        for key, (target, *counts) in itertools.chain(*(g.items() for g in EVIDENCE[country].values()),
                                                      LISTED.get(country, {}).items()):
            exact = {m: _most(then[g, m], now[key], 0) for g, m in then if g == key[0]}
            got = [len(then[key[0], target]), len(now[key]), _most(then[key[0], target], now[key], 1),
                   exact.pop(target), max(exact.values())]
            assert got == counts, key

    def test_the_people_of_276005_and_the_three_in_burkina_faso(self):
        rosters = self._rosters("Senegal")
        count = lambda r, a, b, within=1: _most(r[OLD][a], r[NEW][b], within)
        assert (len(rosters[OLD][276, 5]), len(rosters[NEW][276, 5])) == (1, 15)
        assert [count(rosters, (276, 5), (276, 5)), count(rosters, (276, 2), (276, 5)),
                count(rosters, (276, 2), (276, 5), 0)] == [0, 10, 8]
        rosters = self._rosters("Burkina_Faso")
        got = {k: [(len(rosters[OLD][k[0], m]), count(rosters, (k[0], m), k), count(rosters, (k[0], m), k, 0))
                   for m in pair] for k, pair in BURKINA.items()}
        assert got == {(71, 91): [(4, 2, 0), (8, 5, 3)], (118, 111): [(2, 2, 2), (5, 5, 3)],
                       (575, 101): [(6, 2, 2), (6, 5, 4)]}

    @pytest.mark.parametrize("country", sorted(RATES))
    def test_the_search(self, country, search):
        """The rule finds the first group, and its rates are those in the registry."""
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            found = search.search(country)
        got = {bool(r.cover_speaks_for_it): (r.free, r.free_pass, r.occupied, r.occupied_pass)
               for r in search.rates(found).itertuples()}
        assert got == RATES[country]
        passed = {(r.grappe, r.menage): r.number for r in found[found["passes"]].itertuples()}
        group = EVIDENCE.get(country, {}).get("passes_rule", {})
        assert passed == {k: v[0] for k, v in group.items()} | PASSES_BUT[country]
        # The search's own counts of the named are those recounted above.
        rows = found.set_index(["grappe", "menage", "number"])
        for key, (number, *counts) in itertools.chain(*(g.items() for g in EVIDENCE.get(country, {}).values()),
                                                      LISTED.get(country, {}).items()):
            r = rows.loc[(*key, number)]
            assert [r["then"], r["now"], r["within_1"], r["exact"], r["exact"] - r["margin"]] == counts
            assert r["free"] and r["cover_speaks_for_it"]
            assert r["head"] == (key not in {*HEAD_OFF, (536, 8)})

    def test_the_heads_that_are_years_off(self):
        for key, off in HEAD_OFF.items():
            country = "Niger" if key[0] == 221 else "Mali"
            born, sexes = [], []
            for wave, year, menage in ((OLD, 2018, _named(country)[key]), (NEW, 2021, key[1])):
                d = get_dataframe(countries_root() / country / wave / "Data" / f"s01_me_{SUFFIX[country]}{year}.dta",
                                  convert_categoricals=False)
                head = d[d["grappe"].eq(key[0]) & d["menage"].eq(menage) & d["s01q02"].eq(1)].iloc[0]
                sexes.append(head["s01q01"])
                stated = pd.to_numeric(head["s01q03c"], errors="coerce")
                born.append(stated if 1900 < stated < 2022 else year - head["s01q04a"])
            assert sexes[0] in (1, 2) and sexes[1] == sexes[0]
            assert abs(born[1] - born[0]) == off, key

    def test_the_covers_of_niger_and_mali_say_new(self):
        """The survey marks the nine, and the four listed, as new households."""
        def cover(country, *columns):
            d = get_dataframe(countries_root() / country / NEW / "Data" / f"s00_me_{SUFFIX[country]}2021.dta")
            d = d.set_index([d["grappe"].astype(int), d["menage"].astype(int)])
            return d.loc[[*_named(country), *LISTED[country]], list(columns)]
        niger = cover("Niger", "PanelHH", "s00q07d", "s00q07e", "s00q08", "s00q07f1", "s00q07f2")
        assert set(map(tuple, niger.iloc[:, :4].astype(str).values)) == {
            ("Ménage non-panel", "Non", "Oui", "Rempli, ménage de remplacement")}
        assert niger.iloc[:, 4:].isna().all(axis=None)
        mali = cover("Mali", "PanelHH", "s00q07e", "s00q07f1", "s00q07f2")
        assert set(map(tuple, mali.iloc[:, :2].astype(str).values)) == {("Non", "Oui")}
        assert mali["s00q07f1"].isna().all()
        assert dict(zip(mali.index, mali["s00q07f2"].astype(int))) == {
            (144, 5): 9, (196, 10): 10, (461, 7): 8, (781, 2): 3, (461, 2): 6, (1059, 1): 8,
            (469, 11): 10, (536, 8): 8, (780, 6): 7}

    def test_the_covers(self):
        d = get_dataframe(countries_root() / "Senegal" / NEW / "Data" / "s00_me_sen2021.dta")
        d = d.set_index([d["grappe"].astype(int), d["menage"].astype(int)])
        ten = d.loc[list(_named("Senegal")), ["PanelHH", "s00q07d", "s00q07e"]].astype(str)
        assert set(map(tuple, ten.values)) == {("Nouveau Ménage", "Oui", "Oui")}
        d = get_dataframe(countries_root() / "Burkina_Faso" / NEW / "Data" / "Panel" / "s00_me_bfa2021.dta")
        d = d.set_index([d["grappe"].astype(int), d["menage"].astype(int)]).loc[list(BURKINA)]
        assert d["menage_EHCVM1"].astype(int).tolist() == [v[0] for v in BURKINA.values()]
        assert d["s00q07d"].astype(str).str.startswith("Panel").all()
        assert d["s00q07e"].astype(str).tolist() == ["Non", "Oui", "Oui"]
        assert d["s00q08"].astype(str).str.contains("remplacement").tolist() == [True, False, False]

    @pytest.mark.parametrize("country", sorted(EVIDENCE))
    def test_derivation_inputs_hold_both_rounds(self, country):
        from lsms_library.derivations import derivation_records
        key = f"{country}::panel_ids::found-by-people-linked"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            found = ll.Country(country).derivation_inputs(key)
        assert set(derivation_records(country)[key].raw_variables) <= set(found.columns)
        for wave in (OLD, NEW):
            assert set(found.xs(wave, level="t").index.get_level_values("i")) == set(_served(country).values())
        groups = found.groupby("evidence").apply(lambda d: d.index.get_level_values("i").nunique())
        assert groups.to_dict() == {g: len(v) for g, v in EVIDENCE[country].items()}

    @pytest.mark.parametrize("country", sorted(SUFFIX))
    def test_the_cover_answers_beside_the_roster_are_the_households_own(self, country):
        """In every ``panel_ids`` entry of the country, row by row against the raw cover."""
        from lsms_library.derivations import derivation_records
        sub = "Data/Panel" if country == "Burkina_Faso" else "Data"
        cover = get_dataframe(countries_root() / country / NEW / sub / f"s00_me_{SUFFIX[country]}2021.dta")
        text = lambda column: column.astype("string").str.removesuffix(".0").fillna("").tolist()
        cover.index = pd.MultiIndex.from_arrays([cover["grappe"].astype(int), cover["menage"].astype(int)])
        answers = {"s00q07d", "s00q07e", "PanelHH", "s00q07f1", "s00q07f2", "s00q08", "grappe_EHCVM1",
                   "menage_EHCVM1", "hhid_EHCVM1"} & set(cover)
        entries = [k for k in derivation_records(country) if "::panel_ids::" in k]
        for key in entries:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                found = ll.Country(country).derivation_inputs(key)
            if NEW not in found.index.get_level_values("t"):
                continue                                                      # Niger's earlier panel
            found = found.xs(NEW, level="t")
            own = cover.loc[list(zip(found["grappe"].astype(int), found["menage"].astype(int)))]
            beside = answers & set(found)
            assert len(beside) >= 3, key
            for name in beside:
                assert text(found[name]) == text(own[name]), (key, name)

    def test_derivation_inputs_of_276005(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            other = ll.Country("Senegal").derivation_inputs("Senegal::panel_ids::other-people-not-linked")
        assert set(other.index) == {(OLD, "276002"), (OLD, "276005"), (NEW, "E2_276005")}
