"""GH #2425: a Burkina Faso 2021-22 household with nobody left from 2018-19 has its own id.

The 2021-22 panel component names each household's 2018-19 number; households were
renumbered in between (GH #1245).  Maintainer, 2026-12-24: the 14 of 3,227 whose whole
pre-loaded roster is gone get an ``E2_`` id in every 2021-22 table and leave
``panel_ids.json``.  No 2021-22 household outside ``panel_ids.json`` may share an id with a
2018-19 household.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) re-derives the 14 with its own rule and reads the
served tables.  The formats of the ids are ``tests/test_burkina_faso_panel_ids.py``'s.
"""
from __future__ import annotations

import importlib.util
import json
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Burkina_Faso"
OLD, NEW = "2018-19", "2021-22"
PREFIX = "E2_"
PANEL, LEFT, CROSS_SECTION = 3227, 14, 7176
LINKED = PANEL - LEFT
KEY = "Burkina_Faso::panel_ids::all-preloaded-left-not-linked"
#: Raw number of an unlinked household that is ANOTHER household's 2018-19 id.
TAKEN = "467019"


def _committed():
    updated = json.loads((C_DIR / "_" / "updated_ids.json").read_text(encoding="utf-8"))
    panel = json.loads((C_DIR / "_" / "panel_ids.json").read_text(encoding="utf-8"))
    links = {k.split(",")[1]: v.split(",")[1] for k, v in panel.items()}
    assert {k.split(",")[0] for k in panel} == {NEW} and {v.split(",")[0] for v in panel.values()} == {OLD}
    own = {k: v for k, v in updated[NEW].items() if k not in links}
    return updated, links, own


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
        assert len(links) == LINKED and len(own) == LEFT
        assert all(updated[NEW][k] == v for k, v in links.items())
        assert all(v == PREFIX + k and k.isdecimal() for k, v in own.items())

    def test_an_unlinked_raw_number_can_be_another_households_2018_19_id(self):
        """Why the 14 are renamed and not merely left out: on its raw number this one
        would be served under the id of a household that is still in the panel."""
        updated, links, own = _committed()
        assert set(own) & set(links.values()) == {TAKEN}
        served = list(updated[NEW].values())
        assert len(served) == len(set(served)) == PANEL

    def test_id_walk_can_always_tell_a_raw_frame_from_a_walked_one(self):
        updated, links, own = _committed()
        raw_only, walked_only, chained = _walk_partition(updated[NEW])
        assert set(own) - {TAKEN} <= raw_only and TAKEN in chained
        assert set(own.values()) <= walked_only and raw_only and walked_only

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
                          "linked": 3, "chained": 2}
        gen.check(links, own, base, cur)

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

    def test_the_rule_is_registered(self, gen):
        from lsms_library.derivations import derivation_records, resolve_callable
        rec = derivation_records("Burkina_Faso")[KEY]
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
        assert set(own) == left and set(links) == set(number(cover)) - left
        # 457085, a probable swap, has no ruling: still linked.
        assert "457085" in links.values()

    def test_the_generator_on_the_files_is_the_committed_crosswalk(self, gen):
        links, own, base, cur, counts = gen.crosswalk(*gen._sources())
        gen.check(links, own, base, cur)
        assert counts == gen.EXPECTED
        assert (links, own) == _committed()[1:]

    def test_derivation_inputs_carry_the_served_ids(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Burkina_Faso").derivation_inputs(KEY)
        assert set(got.index.get_level_values("i")) == set(_committed()[2].values())
        assert set(got["s01q00aa"].dropna()) == {2}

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
        assert {i for i in now if i.startswith(PREFIX)} == set(own.values())
        for t in ids:
            assert ids[t][NEW] <= now and ids[t][OLD] <= base, t
            assert ids[t][NEW] & set(own.values()), t         # each table holds some of the 14
        flat = tables["sample"].reset_index()
        mine = flat[(flat["t"] == NEW) & flat["i"].isin(own.values())]
        assert len(mine) == LEFT and mine["panel_weight"].notna().all()   # no ruling: unchanged

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Burkina_Faso"))
        assert report.ok, report
