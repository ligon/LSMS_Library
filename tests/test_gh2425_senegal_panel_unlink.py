"""GH #2425: a Senegal 2021-22 household with nobody left from 2018-19 has its own id.

Both waves build ``i`` from ``(grappe, menage)``, so a recurring number is one id string.
305 households the 2021-22 cover flags "Nouveau Ménage" sit on a 2018-19 number.
Maintainer, 2026-12-24: the 70 whose whole pre-loaded roster is gone and 9 of the 10 with no
pre-loaded roster get an ``E2_`` id in every 2021-22 table; the tenth, 495005, is linked by
name; the other 225 stay linked.  All links are listed in ``panel_ids.json``.  No 2021-22
household outside ``panel_ids.json`` may share an id with a 2018-19 household.

``TestCommitted`` reads the committed files and invented covers, no microdata.
``TestAgainstTheFiles`` (``requires_s3``) re-derives the classes with its own rule and
reads the served tables.
"""
from __future__ import annotations

import importlib.util
import json
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import _walk_partition, get_dataframe, id_walk
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Senegal"
OLD, NEW = "2018-19", "2021-22"
PREFIX = "E2_"
FLAGGED, REMAIN, LEFT, NO_ROSTER, NAMED = 6127, 225, 70, 9, 1
LINKED, OWN = FLAGGED + REMAIN + NAMED, LEFT + NO_ROSTER
KEYS = {"all-preloaded-left-not-linked": LEFT,
        "no-preloaded-roster-not-linked": NO_ROSTER,
        "no-preloaded-roster-495005-linked": NAMED,
        "nouveau-menage-members-remain-linked": REMAIN}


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
        assert len(links) == LINKED and len(own) == OWN
        assert links["495005"] == "495005" and {"29003", "539010", "400012"} <= set(own)
        assert all(k == v and k.isdecimal() for k, v in links.items())
        assert all(updated[NEW][k] == v for k, v in links.items())
        assert all(v == PREFIX + k and k.isdecimal() for k, v in own.items())

    def test_id_walk_can_always_tell_a_raw_frame_from_a_walked_one(self):
        updated, links, own = _committed()
        raw_only, walked_only, chained = _walk_partition(updated[NEW])
        assert raw_only == frozenset(own) and walked_only == frozenset(own.values())
        assert not chained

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
        assert counts == {"panel": 1, "members_remain": 1, "all_preloaded_left": 2,
                          "no_preloaded_roster": 1, "linked_by_name": 0, "new_key": 1, "linked": 2}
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
        (lambda l, o, b, c: ({**l, "1002": "1001"}, o, b, c), "not the same"),
        (lambda l, o, b, c: ({**l, "5001": "5001"}, o, b, c), "not a 2018-19 household"),
        (lambda l, o, b, c: ({**l, "2001": "2001"}, o, b, c), "both linked and unlinked"),
        (lambda l, o, b, c: (l, o, b, c + ["E2_2001"]), "not digits"),
    ])
    def test_the_generator_refuses_each_fault(self, gen, change, message):
        good = gen.crosswalk(self.COVER_18, self.COVER_21, self.ROSTER)[:4]
        with pytest.raises(AssertionError, match=message):
            gen.check(*change(*good))

    def test_the_four_grounds_are_registered(self, gen):
        from lsms_library.derivations import derivation_records, resolve_callable
        records = derivation_records("Senegal")
        for name in KEYS:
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
        assert (len(remain), len(left), len(none)) == (REMAIN, LEFT, NO_ROSTER + NAMED)
        _, links, own = _committed()
        assert none & set(links) == {"495005"}
        assert set(links) == panel | remain | {"495005"} and set(own) == (left | none) - {"495005"}

    def test_495005_is_the_2018_19_household(self, files):
        """The registered evidence: current members with a birth year, matched one to one to
        each 2018-19 household of grappe 495 on sex and birth year within one year.  Pairing
        in sorted order gives the most matches; file order would give 9, not 10."""
        old = get_dataframe(C_DIR / OLD / "Data" / "s01_me_sen2018.dta", convert_categoricals=False)

        def people(frame, menage, codes):
            f = frame[(frame["grappe"] == 495) & (frame["menage"] == menage)]
            f = f.assign(born=pd.to_numeric(f["s01q03c"], errors="coerce")).dropna(subset=["born"])
            # Relationship codes 1-7 mean the same in both rounds; 8 and up do not.
            f = f[f["s01q02"].le(7) | (codes is None)]
            kin = f["s01q02"] if codes else [0] * len(f)
            return sorted((int(k), int(s), int(b)) for k, s, b in zip(kin, f["s01q01"], f["born"])
                          if 1900 <= b <= 2022)

        def matched(codes):
            out = {}
            for m in sorted(old.loc[old["grappe"] == 495, "menage"].astype(int).unique()):
                then, n = people(old, m, codes), 0
                for k, s, b in people(files[2], 5, codes):
                    hit = next((t for t in then if t[:2] == (k, s) and abs(t[2] - b) <= 1), None)
                    if hit:
                        then.remove(hit)
                        n += 1
                out[m] = n
            return out.pop(5), max(out.values())

        assert len(people(files[2], 5, None)) == 17
        assert matched(None) == (10, 7)           # sex and birth year
        assert matched(True) == (9, 3)            # and relationship to the head
        assert (1, 1, 1971) in people(old, 5, True) and (1, 1, 1971) in people(files[2], 5, True)

    def test_the_generator_on_the_files_is_the_committed_crosswalk(self, files, gen):
        links, own, base, cur, counts = gen.crosswalk(*files)
        gen.check(links, own, base, cur)
        assert counts == gen.EXPECTED
        assert (links, own) == _committed()[1:]

    @pytest.mark.parametrize("name", sorted(KEYS))
    def test_derivation_inputs_carry_the_served_ids(self, name):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = ll.Country("Senegal").derivation_inputs(f"Senegal::panel_ids::{name}")
        _, links, own = _committed()
        ids = set(got.index.get_level_values("i"))
        assert len(ids) == KEYS[name]
        assert ids <= set(own.values() if name.endswith("not-linked") else links)
        assert (got["PanelHH"].astype(str) == "Nouveau Ménage").all()
        assert {"all-preloaded-left-not-linked": lambda s: set(s.dropna()) == {2},
                "no-preloaded-roster-not-linked": lambda s: s.isna().all(),
                "no-preloaded-roster-495005-linked": lambda s: s.isna().all(),
                "nouveau-menage-members-remain-linked":
                    lambda s: s.eq(1).groupby(level="i").any().all()}[name](got["s01q00aa"])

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
        assert base & now == set(links)                       # the shared ids ARE the crosswalk
        assert set(own.values()) <= now and not set(own) & now
        for t in ids:
            assert ids[t][NEW] <= now and ids[t][OLD] <= base, t
            assert ids[t][NEW] & set(own.values()), t         # each table holds some of the 79
        s = tables["sample"].reset_index()
        assert s.loc[s["t"] == NEW, "panel_weight"].notna().all()     # no ruling: unchanged

    def test_check_panel_consistency(self):
        from lsms_library.diagnostics import check_panel_consistency
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            report = check_panel_consistency(ll.Country("Senegal"))
        assert report.ok, report
