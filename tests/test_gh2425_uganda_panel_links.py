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
#: Households with a recorded link that the person numbers contradict, and links added: 2013-14, then 2015-16.
REPLACED, DROPPED, ADDED = (197, 54), (17, 6), (32, 52)
GONE = {6, 7, 10}          # h2q7: left more than six months ago, left permanently, deceased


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
    with open(C_DIR / "household_links.csv", encoding="utf-8", newline="") as fh:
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
        assert len({(r["round"], r["household"]) for r in rows}) == len(rows)
        for r in rows:
            assert updated[r["round"]].get(r["household"], r["household"]) == r["served_id"], r
        for r in rows:
            if r["linked_to"]:      # the earlier household's own served id, or that id with a split suffix
                earlier = r["linked_to"] if r["round"] == "2013-14" else updated["2013-14"].get(r["linked_to"], r["linked_to"])
                assert r["served_id"] == earlier or r["served_id"].rsplit("_", 1)[0] == earlier, r

    def test_every_link_is_where_most_known_members_come_from(self):
        wrong = [r["household"] for r in _table() if r["linked_to"] and int(r["from_linked"]) < int(r["from_most"])]
        assert wrong == [KEPT_BY_DECISION]

    def test_no_link_rests_on_one_person_who_was_not_the_head(self):
        weak = [r for r in _table() if r["linked_to"] and r["linked_to"] != r["recorded"]
                and int(r["from_linked"]) == 1 and r["former_head"] != "here" and int(r["earlier_people"]) > 2]
        assert weak == []

    def test_the_counts(self):
        gen = _generator()
        got = collections.Counter((r["round"], r["decision"]) for r in _table())
        for i, wave in enumerate(("2013-14", "2015-16")):
            assert {d: got[wave, d] for d in gen.EXPECTED[wave]} == gen.EXPECTED[wave]
            assert (got[wave, gen.REPLACED], got[wave, gen.DROPPED], got[wave, gen.ADDED]) == (REPLACED[i], DROPPED[i], ADDED[i])

    def test_a_dropped_household_keeps_a_number_no_other_household_has(self):
        gen = _generator()
        for r in _table():
            if r["decision"] == gen.DROPPED:
                assert r["served_id"] == r["household"] and not r["linked_to"], r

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


# ---------------------------------------------------------------------------
def _people(rows, wave="before"):
    """``household: 'a* b c-'`` with ``*`` the head and ``-`` someone who has left."""
    out = [(wave, h, p.strip("*-"), "*" in p, "-" not in p, False, 0) for h, ps in rows.items() for p in ps.split()]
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
        people = [(_s(h), _s(p)) for h, p in zip(r["hh"], r["pid"])]
        links = {number[i]: old_id for i, old_id in self._links("2015-16").items()}
        assert len(links) == 2918
        assert self._check(links, people, home) == []
        names = set(home.values())
        recorded = {h: h.replace("-05-", "-04-") for h in number.values() if h.replace("-05-", "-04-") in names}
        assert len(self._check(recorded, people, home)) == 60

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
        first, second = gen.links_2013_14(), gen.links_2015_16()
        panel, updated = gen.crosswalk(first, second)
        assert updated == _updated()
        assert {",".join(k): ",".join(v) for k, v in panel.data.items()} == json.loads((C_DIR / "panel_ids.json").read_text())
        made = gen.evidence(first, second, updated).to_csv(index=False).replace("\r\n", "\n")
        assert made == (C_DIR / "household_links.csv").read_text(encoding="utf-8")

    def test_the_registered_inputs_are_the_changed_links(self):
        C = ll.Country("Uganda")
        for i, wave in enumerate(("2013-14", "2015-16")):
            d = C.derivation_inputs("Uganda::panel_ids::links-by-person-number", wave=wave)
            assert set(d.index.get_level_values("t")) == {wave}
            assert d.index.get_level_values("i").nunique() == REPLACED[i] + DROPPED[i] + ADDED[i]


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
