"""GH #1497: a 2019-20 fallback family's canonical id goes to its ORIGINAL household.

Ruling (@ligon, 2026-12-01): when a split family's former head is absent, or
present but no longer head, the canonical id goes to the ORIGINAL (``hh_a10``)
household, not the first cover row.  Second ruling, same day ("Former head's
household; keep 0218"): a fallback family with no ORIGINAL household links the
household holding the former head where one is observed, and otherwise the
first cover row.  ``tanzania._map_with_head_tracking`` is pinned by the #905
digest, so ``Tanzania/_/panel_ids.py`` overrides its fallback
(``original_household_fallback``) and the committed JSON follows.

The invented-frame tests need no data.  ``TestAgainstTheCover`` (``requires_s3``)
reads the 2019-20 cover, roster and individual panel key.  Its oracle imports
nothing from ``Tanzania/_/``, so a mistake in the generator cannot agree with
itself.  Released counts, measured on 2026-12-01: 206 split families and 25
fallback families.  19 have one ORIGINAL household.  6 have none: 3 with the
former head observed (always in the first cover row, so nothing moves) and 3
without.  Of the 238 split-off/frame pairs, the 20 in fallback families (17
families) moved from frame 10 / split 7 / neither 3 to frame 20.
"""
from __future__ import annotations

import importlib.util
import json
import warnings

import pandas as pd
import pytest

from lsms_library.local_tools import _walk_partition, format_id, get_dataframe
from lsms_library.paths import countries_root

C_DIR = countries_root() / "Tanzania" / "_"
ORIGINAL, SPLIT_OFF = "ORIGINAL HOUSEHOLD", "SPLIT-OFF HOUSEHOLD"


@pytest.fixture(scope="module")
def gen():
    """``_/panel_ids.py`` as a module; its reads and writes sit under ``__main__``."""
    spec = importlib.util.spec_from_file_location("tanzania_panel_ids_1497", C_DIR / "panel_ids.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def cover(rows):
    return pd.DataFrame(rows, columns=["sdd_hhid", "y4_hhid", "hh_a10"])


def roster(rows):
    """Rows are ``(household, role, previous member[, previous household])``; the
    person's own previous household defaults to ``P``."""
    rows = [tuple(r) + ("P",) * (4 - len(r)) for r in rows]
    return pd.DataFrame(rows, columns=["sdd_hhid", "hh_b05", "hh_b06", "y4_hhid"])


def select(gen, c, r):
    linkage = gen._map_with_head_tracking(c, r, "sdd_hhid", "y4_hhid")
    return gen.original_household_fallback(linkage, c, r, "sdd_hhid", "y4_hhid")


def linked(out):
    return dict(zip(out[0]["i"], out[0]["previous_i"]))


# ---------------------------------------------------------------------------
# Invented frames (no data)
# ---------------------------------------------------------------------------

class TestRule:

    def test_absent_former_head_links_the_original_not_the_first_row(self, gen):
        c = cover([("s", "P", SPLIT_OFF), ("o", "P", ORIGINAL)])
        r = roster([("s", "HEAD", 3), ("o", "HEAD", "NOT PREVIOUSLY PRESENT")])
        assert gen._map_with_head_tracking(c, r, "sdd_hhid", "y4_hhid").i.tolist() == ["s"]
        out = select(gen, c, r)
        assert linked(out) == {"o": "P"}
        assert out[1].to_dict("records") == [{"previous_i": "P", "first": "s", "original": "o",
                                              "former_head": None, "selected": "o",
                                              "rule": "original_household"}]

    def test_former_head_present_as_non_head_still_links_the_original(self, gen):
        # The former head (member 1) lives in the split-off, now under another head.
        c = cover([("s", "P", SPLIT_OFF), ("o", "P", ORIGINAL)])
        r = roster([("s", "HEAD", 2), ("s", "SPOUSE", 1), ("o", "HEAD", 4)])
        assert linked(select(gen, c, r)) == {"o": "P"}

    def test_cover_order_no_longer_decides_the_fallback(self, gen):
        rows = [("s1", "P", SPLIT_OFF), ("o", "P", ORIGINAL), ("s2", "P", SPLIT_OFF)]
        r = roster([("s1", "HEAD", 5), ("o", "HEAD", 2), ("s2", "HEAD", 6)])
        for order in (rows, rows[::-1], rows[1:] + rows[:1]):
            assert linked(select(gen, cover(order), r)) == {"o": "P"}

    def test_a_head_tracked_family_keeps_the_helpers_choice(self, gen):
        c = cover([("o", "P", ORIGINAL), ("s", "P", SPLIT_OFF)])
        r = roster([("o", "HEAD", 2), ("s", "HEAD", 1)])
        out = select(gen, c, r)
        assert linked(out) == {"s": "P"} and out[1].empty

    def test_no_original_and_no_former_head_keeps_the_first_row(self, gen):
        c = cover([("s1", "P", SPLIT_OFF), ("s2", "P", SPLIT_OFF)])
        r = roster([("s1", "HEAD", 2), ("s2", "HEAD", 3)])
        out = select(gen, c, r)
        assert linked(out) == {"s1": "P"}
        assert out[1].rule.tolist() == ["first_cover_row_no_former_head"]

    def test_no_original_links_the_former_heads_household(self, gen):
        # Second ruling: the former head (member 1) is a non-head in s2.
        rows = [("s1", "P", SPLIT_OFF), ("s2", "P", SPLIT_OFF), ("s3", "P", SPLIT_OFF)]
        r = roster([("s1", "HEAD", 2), ("s2", "HEAD", 3), ("s2", "SPOUSE", 1), ("s3", "HEAD", 4)])
        for order in (rows, rows[::-1], rows[2:] + rows[:2]):
            out = select(gen, cover(order), r)
            assert linked(out) == {"s2": "P"}
            assert out[1][["former_head", "rule"]].to_dict("records") == [
                {"former_head": "s2", "rule": "former_head_household"}]

    def test_the_former_head_is_found_by_their_own_previous_household(self, gen):
        # Member 1 of ANOTHER previous household (Q) lives in s2: not P's former head.
        c = cover([("s1", "P", SPLIT_OFF), ("s2", "P", SPLIT_OFF)])
        r = roster([("s1", "HEAD", 2), ("s2", "HEAD", 3), ("s2", "SPOUSE", 1, "Q")])
        out = select(gen, c, r)
        assert linked(out) == {"s1": "P"}
        assert out[1].rule.tolist() == ["first_cover_row_no_former_head"]

    def test_a_former_head_outside_the_family_is_refused(self, gen):
        c = cover([("s1", "P", SPLIT_OFF), ("s2", "P", SPLIT_OFF), ("x", "X", ORIGINAL)])
        r = roster([("s1", "HEAD", 2), ("s2", "HEAD", 3), ("x", "HEAD", 5, "X"), ("x", "SPOUSE", 1)])
        with pytest.raises(ValueError, match="former head observed"):
            select(gen, c, r)

    def test_two_original_households_are_refused(self, gen):
        c = cover([("o1", "P", ORIGINAL), ("o2", "P", ORIGINAL)])
        r = roster([("o1", "HEAD", 2), ("o2", "HEAD", 3)])
        with pytest.raises(ValueError, match="2 ORIGINAL households"):
            select(gen, c, r)

    def test_unlabelled_status_codes_are_refused(self, gen):
        c = cover([("s", "P", 2), ("o", "P", 1)])
        r = roster([("s", "HEAD", 3), ("o", "HEAD", 4)])
        with pytest.raises(ValueError, match="neither"):
            select(gen, c, r)

    def test_non_split_and_other_families_are_untouched(self, gen):
        c = cover([("a", "A", SPLIT_OFF), ("s", "P", SPLIT_OFF), ("o", "P", ORIGINAL),
                   ("t", "Q", SPLIT_OFF), ("u", "Q", ORIGINAL)])
        r = roster([("a", "HEAD", 9, "A"), ("s", "HEAD", 3), ("o", "HEAD", 4),
                    ("t", "HEAD", 1, "Q"), ("u", "HEAD", 2, "Q")])
        out = select(gen, c, r)
        assert linked(out) == {"a": "A", "o": "P", "t": "Q"}
        assert out[1].previous_i.tolist() == ["P"]

    def test_moved_row_keeps_its_place_in_the_linkage(self, gen):
        c = cover([("a", "A", ORIGINAL), ("s", "P", SPLIT_OFF), ("o", "P", ORIGINAL),
                   ("b", "B", ORIGINAL)])
        r = roster([("s", "HEAD", 3), ("o", "HEAD", 4)])
        before = gen._map_with_head_tracking(c, r, "sdd_hhid", "y4_hhid")
        after, _ = gen.original_household_fallback(before, c, r, "sdd_hhid", "y4_hhid")
        assert before.previous_i.tolist() == after.previous_i.tolist() == ["A", "B", "P"]
        assert after.i.tolist() == ["a", "b", "o"]


def test_importing_the_generator_reads_and_writes_nothing(monkeypatch):
    from lsms_library import data_access, local_tools

    def refuse(*a, **k):
        raise AssertionError("import must not read a source")
    monkeypatch.setattr(local_tools, "get_dataframe", refuse)
    monkeypatch.setattr(data_access, "get_data_file", refuse)
    stamps = {p: (p.stat().st_mtime_ns, p.read_bytes())
              for p in (C_DIR / "panel_ids.json", C_DIR / "updated_ids.json")}
    spec = importlib.util.spec_from_file_location("tanzania_panel_ids_import", C_DIR / "panel_ids.py")
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
    assert stamps == {p: (p.stat().st_mtime_ns, p.read_bytes()) for p in stamps}


#: The 8 links the ruling moved: (family, canonical id, old key, new key).  The
#: old key is the first-cover-row split-off, the new one the ORIGINAL household.
#: 0218-001 is the one family outside the ruling's 17 (outside the 238-pair cohort).
#: GH #2425 changed three of the 2014-15 ids that are passed on: those of 0228-001 (it was
#: 07010211740071), 0106-001 (04060190020673-s02) and, below, 0627-001 (17040230010020-s02).
#: The households chosen are the same.
MOVED = (
    ("0067-001", "03020073010086", "0067-001-001", "0067-001-002"),
    ("0106-001", "0456-003", "0106-001-002", "0106-001-003"),
    ("0175-008", "0175-008", "0175-008-002", "0175-008-003"),
    ("0218-001", "07010163570091", "0218-001-001", "0218-001-003"),
    ("0228-001", "0936-001", "0228-001-003", "0228-001-005"),
    ("0467-001", "11060023310075", "0467-001-002", "0467-001-003"),
    ("0610-103", "0610-103", "0610-103-002", "0610-103-007"),
    ("0850-001", "55020180210034", "0850-001-002", "0850-001-003"),
)


def test_committed_json_carries_the_eight_moved_links():
    """Data-free pin: a JSON reverted by a bad merge fails here without credentials."""
    updated = json.loads((C_DIR / "updated_ids.json").read_text())["2019-20"]
    panel = json.loads((C_DIR / "panel_ids.json").read_text())
    for family, canonical, old, new in MOVED:
        assert updated.get(new) == canonical, family
        assert old not in updated, family
        assert panel.get(f"2019-20,{new}") == f"2014-15,{canonical}", family
        assert f"2019-20,{old}" not in panel, family


#: The 6 fallback families with no ORIGINAL household: (family, canonical id,
#: household holding it, the other member, rule).  Second ruling: the former
#: head's household where one is observed (3, each the first cover row, so no key
#: moved), and the first cover row where none is (3).
NO_ORIGINAL = (
    ("0129-004", "0129-004", "0129-004-003", "0129-004-004", "first_cover_row_no_former_head"),
    ("0448-002", "0448-002", "0448-002-002", "0448-002-003", "first_cover_row_no_former_head"),
    ("0627-001", "1704023001002008", "0627-001-001", "0627-001-002", "former_head_household"),
    ("0684-001", "18060110010040", "0684-001-002", "0684-001-004", "first_cover_row_no_former_head"),
    ("0684-005", "0684-005", "0684-005-001", "0684-005-002", "former_head_household"),
    ("0687-006", "0687-006", "0687-006-001", "0687-006-002", "former_head_household"),
)


def test_committed_json_links_the_no_original_families_as_ruled():
    """Data-free pin of the second ruling's six families (no key moved)."""
    updated = json.loads((C_DIR / "updated_ids.json").read_text())["2019-20"]
    panel = json.loads((C_DIR / "panel_ids.json").read_text())
    for family, canonical, holder, other, _ in NO_ORIGINAL:
        assert updated.get(holder) == canonical and other not in updated, family
        assert panel.get(f"2019-20,{holder}") == f"2014-15,{canonical}", family
        assert f"2019-20,{other}" not in panel, family


def test_committed_2019_20_map_walks_once_and_is_injective():
    updated = json.loads((C_DIR / "updated_ids.json").read_text())
    m = updated["2019-20"]
    assert len(m) == 906 and len(set(m.values())) == 906
    assert not _walk_partition(m)[2]                       # no chained id
    targets = {v for wave in updated.values() for v in wave.values()}
    assert not set(m) & targets


# ---------------------------------------------------------------------------
# Against the released 2019-20 cover and roster
# ---------------------------------------------------------------------------

def _read(name):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return get_dataframe(countries_root() / "Tanzania" / "2019-20" / "Data" / name)


@pytest.mark.requires_s3
class TestAgainstTheCover:

    @pytest.fixture(scope="class")
    def sources(self):
        return _read("HH_SEC_A.dta"), _read("HH_SEC_B.dta")

    @pytest.fixture(scope="class")
    def families(self, sources):
        """Independent oracle: each multi-household ``y4_hhid`` family."""
        c, r = sources
        own = pd.DataFrame({"i": c["sdd_hhid"].map(format_id), "prev": c["y4_hhid"].map(format_id),
                            "original": c["hh_a10"].astype(str).eq(ORIGINAL),
                            "frame": c["sdd_cluster"].astype("string").str.strip().replace("", pd.NA).notna(),
                            "v": c["clusterid"].map(lambda x: str(int(x)))})
        heads = r[r["hh_b05"].astype(str).eq("HEAD")]
        member1 = set(heads.loc[pd.to_numeric(heads["hh_b06"], errors="coerce").eq(1), "sdd_hhid"].map(format_id))
        own["member1_head"] = own["i"].isin(member1)
        return own

    @pytest.fixture(scope="class")
    def committed(self):
        return json.loads((C_DIR / "updated_ids.json").read_text())

    def test_original_is_exactly_the_frame(self, families):
        assert (families["original"] == families["frame"]).all()
        assert families["original"].sum() == 858 and (~families["original"]).sum() == 326

    @pytest.fixture(scope="class")
    def former_head_at(self):
        """Independent of the roster: where the individual panel key puts each
        previous household's member 1 (every NPS4 head is member 1)."""
        key = _read("npssdd.panel.key.dta")

        def present(hh, person):
            return key[hh].astype("string").str.strip().ne("").fillna(False) & key[person].notna()
        both = key[present("sdd_hhid", "sdd_indid") & present("y4_hhid", "indidy4")]
        one = both[pd.to_numeric(both["indidy4"], errors="coerce").eq(1)]
        out = one.groupby(one["y4_hhid"].map(format_id))["sdd_hhid"].agg(lambda s: [format_id(x) for x in s])
        assert out.map(len).eq(1).all()
        return out.str[0].to_dict()

    def test_every_fallback_family_links_as_ruled(self, families, committed, former_head_at):
        """ORIGINAL household; with none, the former head's; with neither, the first row."""
        m = committed["2019-20"]
        split = families[families["prev"].duplicated(keep=False)]
        fallback = split.groupby("prev").filter(lambda g: not g["member1_head"].any())
        assert split["prev"].nunique() == 206 and fallback["prev"].nunique() == 25
        n_original = fallback.groupby("prev")["original"].sum()
        assert n_original.value_counts().to_dict() == {1: 19, 0: 6}
        how = {}
        for prev, g in fallback.groupby("prev", sort=False):
            linked_here = [h for h in g["i"] if h in m]
            holder = former_head_at.get(prev)
            if g["original"].any():
                expected, how[prev] = g.loc[g["original"], "i"].tolist(), "original"
            elif holder is not None:
                assert holder in set(g["i"]), prev
                expected, how[prev] = [holder], "former_head"
            else:
                expected, how[prev] = g["i"].iloc[:1].tolist(), "first_row"
            assert linked_here == expected, prev
            assert m[linked_here[0]] == committed["2014-15"].get(prev, prev)
        assert pd.Series(how).value_counts().to_dict() == {"original": 19, "former_head": 3, "first_row": 3}

    def test_the_238_pairs(self, families, committed):
        """The issue's accounting: frame 218 / split 13 / neither 7 became 228 / 6 / 4."""
        m = committed["2019-20"]
        frame = families[families["frame"]]
        parent = frame.groupby("prev")["i"].agg(list)
        stray = ~families["frame"] & ~families["v"].isin(set(frame["v"]))
        pairs = families[stray & families["prev"].isin(parent.index)]
        assert len(pairs) == 238
        split = families[families["prev"].duplicated(keep=False)]
        fallback = set(split.groupby("prev").filter(lambda g: not g["member1_head"].any())["prev"])

        def kind(row):
            (f,) = parent[row.prev]
            return ("both" if f in m and row.i in m else "frame" if f in m
                    else "split" if row.i in m else "neither")
        kinds = pairs.assign(kind=pairs.apply(kind, axis=1), fallback=pairs["prev"].isin(fallback))
        assert kinds["kind"].value_counts().to_dict() == {"frame": 228, "split": 6, "neither": 4}
        ruled = kinds[kinds["fallback"]]
        assert len(ruled) == 20 and ruled["prev"].nunique() == 17
        assert (ruled["kind"] == "frame").all()

    def test_committed_map_is_the_generators_output(self, gen, sources, committed):
        c, r = sources
        linkage, decisions = select(gen, c, r)
        chained = {i: committed["2014-15"].get(p, p) for i, p in zip(linkage["i"], linkage["previous_i"])}
        # GH #2425: one head moved to the household of another 2014-15 household, with his id.
        chained["0503-001-001"] = chained.pop("0502-001-002")
        assert list(chained.items()) == list(committed["2019-20"].items())
        assert decisions["rule"].value_counts().to_dict() == {
            "original_household": 19, "former_head_household": 3,
            "first_cover_row_no_former_head": 3}
        assert int((decisions["selected"] != decisions["first"]).sum()) == 8
        ruled = decisions[decisions["rule"] != "original_household"].set_index("previous_i")
        assert {f: (h, rule) for f, _, h, _, rule in NO_ORIGINAL} == {
            f: (row.selected, row.rule) for f, row in ruled.iterrows()}
