"""GH #2425: three Mali 2021-22 households are linked by their people, not by their number.

Maintainer, 2026-12-24: today's 740-9 and 740-10 have each other's 2018-19 people, and today's
1145-10 has those of 2018-19's 1145-12.  Today's 1145-12 is another household and keeps its own
``EHCVM21_`` id.  Every other link is as it was.

``TestCommitted`` reads the committed files and invented frames; ``TestAgainstTheFiles``
(``requires_s3``) recounts who matches whom in the raw rosters and reads the served tables.
"""
import importlib.util
import json
import warnings
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = Path(countries_root()) / "Mali"
OLD, NEW = "2018-19", "2021-22"
KEY = "Mali::panel_ids::linked-by-people-not-number"
PEOPLE = {"EHCVM21_740009": "740010", "EHCVM21_740010": "740009", "EHCVM21_1145010": "1145012"}
LINKED = 5011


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
    def test_three_links_go_to_another_number_and_the_rest_to_their_own(self):
        updated, links = _committed()
        assert updated[NEW] == links and len(links) == LINKED
        assert {k: v for k, v in links.items() if k != f"EHCVM21_{v}"} == PEOPLE
        assert len(set(links.values())) == LINKED
        assert "EHCVM21_1145012" not in links and "1145010" not in links.values()
        assert all(not updated[w] for w in ("2014-15", "2017-18", OLD))

    def test_the_walk_is_exact_once_and_twice_whatever_the_frame_holds(self):
        """The prefix keeps every raw id apart from every served one, the swap included."""
        updated, _ = _committed()
        chained = _walk_partition(updated[NEW])[2]
        assert not chained
        frame = lambda ids: pd.DataFrame({"x": 1}, index=pd.MultiIndex.from_tuples(
            [(NEW, k) for k in ids], names=["t", "i"]))
        got = lambda d: list(d.index.get_level_values("i"))
        for ids in (["EHCVM21_740009"], ["EHCVM21_740010"], ["EHCVM21_740009", "EHCVM21_740010"],
                    ["EHCVM21_1145010", "EHCVM21_1145012"]):
            want = [PEOPLE.get(k, k) for k in ids]
            once = id_walk(frame(ids), updated)
            assert got(once) == want
            once.attrs = {}
            assert got(id_walk(once, updated)) == want

    def test_the_rule_on_invented_covers(self, gen, monkeypatch):
        base = pd.DataFrame({"grappe": [1] * 4, "menage": [1, 2, 3, 4]})
        cover = pd.DataFrame({"grappe": [1] * 5, "menage": [1, 2, 3, 4, 5],
                              "PanelHH": ["Oui", "Oui", "Oui", "Non", "Oui"],
                              "s00q07f1": [1, None, None, None, None],
                              "s00q07f2": [2, None, 4, None, None]})
        # (1,1) states 1-2, which is in use; (1,3) states a number without its grappe.
        assert gen.crosswalk(base, cover) == ({"1002": "1002", "1003": "1003"}, 1)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2), (1, 2): (1, 1), (1, 3): (1, 4)})
        assert gen.linked_by_people(cover) == {"1001": "1002", "1002": "1001", "1003": "1004"}
        assert gen.crosswalk(base, cover) == ({"1001": "1002", "1002": "1001", "1003": "1004"}, 0)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 1): (1, 2)})
        with pytest.raises(AssertionError, match="linked to one 2018-19 household"):
            gen.crosswalk(base, cover)
        monkeypatch.setattr(gen, "LINKED_BY_PEOPLE", {(1, 4): (1, 1)})
        with pytest.raises(AssertionError, match="not flagged panel"):
            gen.crosswalk(base, cover)

    def test_the_registry_entry(self, gen):
        from lsms_library.derivations import derivation_records
        record = derivation_records("Mali")[KEY]
        assert record.rows == 0 and record.resolve().__name__ == "linked_by_people"
        assert gen.EXPECTED == {"linked": LINKED, "by_people": 3, "number_in_use": 11}
        assert '* ' + record.contents.split('"')[1] in (C_DIR / "_/CONTENTS.org").read_text()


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
        links, skipped = gen.crosswalk(*covers)
        assert {f"EHCVM21_{k}": v for k, v in links.items()} == _committed()[1]
        assert skipped == 11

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
        """The registered evidence: (matched within one year, exactly, people then)."""
        old, new = rosters

        def score(now, then):
            a, b = _people(old, then, 2018), _people(new, now, 2021)
            return _fits(a, b), _fits(a, b, 0), len(a)

        assert score((740, 9), (740, 10)) == (4, 3, 5) and score((740, 9), (740, 9))[::2] == (1, 5)
        assert score((740, 10), (740, 9)) == (3, 1, 5) and score((740, 10), (740, 10))[::2] == (0, 5)
        assert score((1145, 10), (1145, 12)) == (4, 4, 4)
        assert score((1145, 10), (1145, 10))[::2] == (1, 3)
        assert score((1145, 12), (1145, 12))[::2] == (0, 4)
        for now, then in (((740, 9), 10), ((740, 10), 9), ((1145, 10), 12)):
            rest = [m for m in old.loc[old["grappe"].eq(now[0]), "menage"].astype(int).unique()
                    if m != then]
            assert max(score(now, (now[0], m))[0] for m in rest) == 2, now

    def test_derivation_inputs_hold_both_rounds(self):
        from lsms_library.derivations import derivation_records
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Mali").derivation_inputs(KEY)
        assert set(derivation_records("Mali")[KEY].raw_variables) <= set(got.columns)
        ids = got.reset_index().groupby("t")["i"].agg(set)
        assert ids[NEW] == set(PEOPLE.values())
        assert ids[OLD] == {"740009", "740010", "1145010", "1145012"}

    def test_the_served_tables(self):
        country, seen = ll.Country("Mali"), {}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            for table in ("sample", "household_roster", "food_acquired", "housing"):
                frame = getattr(country, table)().reset_index()
                seen[table] = set(frame.loc[frame["t"].astype(str).eq(NEW), "i"].astype(str))
                assert not seen[table] & (set(PEOPLE) | {"1145010"}), table
            # Two households under two ids, the linked one and today's 1145-12.
            assert {"740009", "740010", "1145012", "EHCVM21_1145012"} <= seen["sample"]
            roster = country.household_roster().reset_index()
        now = roster[roster["t"].astype(str).eq(NEW)]
        assert now["i"].astype(str).eq("1145012").sum() == 12
        assert now["i"].astype(str).eq("EHCVM21_1145012").sum() == 6
