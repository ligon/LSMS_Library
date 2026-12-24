"""GH #2425: a Niger 2021-22 household with nobody left from 2018-19 has its own id.

EHCVM only.  Both waves build ``i`` = ``'E_...'`` from ``(grappe, menage)``, so a recurring
number is one id string.  The 2021-22 cover flags 5,055 households "Ménage panel".
Maintainer, 2026-12-24: a household is linked if the survey marks it as a repeat and at
least one earlier member remains.  The 26 whose whole pre-loaded roster is gone, and the one
without a pre-loaded roster, get an ``E2_`` id in every 2021-22 table; the other 5,028 are
listed in ``panel_ids.json``, the 461 for which the cover records no 2018-19 number included.
So are two unflagged households whose cover records their 2018-19 number; they get that id.
No 2021-22 household outside ``panel_ids.json`` may share an id with a 2018-19 household.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) re-derives the classes with its own rule and
reads the served tables.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Niger"
OLD, NEW = "2018-19", "2021-22"
PREFIX = "E2_"
RECORDED, SAME_NUMBER, LEFT, BLANK = 4567, 461, 26, 1
#: Against the flag, under a new number (maintainer, 2026-12-24).
RENUMBERED = {"E_456024": "E_456008", "E_464023": "E_464007"}
LINKED = RECORDED + SAME_NUMBER + len(RENUMBERED)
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
        assert len(links) == LINKED and len(own) == LEFT + BLANK
        assert own["E_476008"] == "E2_476008"
        assert {k: v for k, v in links.items() if k != v} == RENUMBERED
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
        assert raw_only == frozenset(own) | frozenset(RENUMBERED)
        assert walked_only == frozenset(own.values()) | frozenset(RENUMBERED.values())
        assert not chained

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
        assert counts == {"recorded": 1, "same_number": 1, "all_preloaded_left": 2,
                          "no_preloaded_roster": 1, "against_flag": 1, "not_panel": 1, "linked": 3}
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

    def test_the_grounds_are_registered(self, gen):
        from lsms_library.derivations import derivation_records, resolve_callable
        records = derivation_records("Niger")
        for name in KEYS:
            rec = records[f"Niger::panel_ids::{name}"]
            assert rec.rows == 0 and list(rec.waves) == [NEW]
            assert callable(resolve_callable(rec.function)) and callable(resolve_callable(rec.inputs))
        assert gen.EXPECTED == {"recorded": RECORDED, "same_number": SAME_NUMBER,
                                "all_preloaded_left": LEFT, "no_preloaded_roster": BLANK,
                                "against_flag": len(RENUMBERED), "not_panel": 1565, "linked": LINKED}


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
        assert len(flagged & stays - set(ids[recorded])) == SAME_NUMBER
        _, _, links, own = _committed()
        assert set(links) == flagged & stays | set(RENUMBERED)     # a repeat, and a member remains
        assert set(own) == flagged - stays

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

    def test_the_generator_on_the_files_is_the_committed_crosswalk(self, gen):
        links, own, base, cur, counts = gen.ehcvm_crosswalk(*gen._sources())
        gen.check(links, own, base, cur)
        assert counts == gen.EXPECTED
        assert (links, own) == _committed()[2:]
        assert gen.ecvma_links() == _committed()[0]["2014-15"]

    @pytest.mark.parametrize("name", sorted(KEYS))
    def test_derivation_inputs_carry_the_served_ids(self, name):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Niger").derivation_inputs(f"Niger::panel_ids::{name}")
        _, _, links, own = _committed()
        ids = set(got.index.get_level_values("i"))
        against = name == "recorded-number-against-flag-linked"
        assert len(ids) == KEYS[name]
        assert (got["PanelHH"].astype(str) == ("Ménage non-panel" if against else "Ménage panel")).all()
        if name == "all-preloaded-left-not-linked":
            assert ids == set(own.values()) - {"E2_476008"} and set(got["s01q00aa"].dropna()) == {2}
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
        assert set(own.values()) <= s[NEW] and not (set(own) | set(RENUMBERED)) & s[NEW]
        assert not s[NEW] & (s["2011-12"] | s["2014-15"])
        for t in ids:
            assert ids[t][NEW] <= s[NEW] and ids[t][OLD] <= s[OLD], t
            assert ids[t][NEW] & set(own.values()), t         # each table holds some of the 27
        assert set(RENUMBERED.values()) <= ids["housing"][NEW]
        flat = tables["sample"].reset_index()
        assert flat.loc[flat["t"] == NEW, "panel_weight"].notna().all()   # no ruling: unchanged

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Niger"))
        assert report.ok, report
