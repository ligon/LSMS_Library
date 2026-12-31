"""The recall record -- Phase I of GH #851.

``food_expenditures`` returned a number whose reference period was recorded
nowhere.  Most of the corpus is 7 days asked once; GhanaLSS delivers 30 days of
coverage, Burkina Faso 2014 28, Guatemala and Panama 15.  This module pins that
the record surfacing those facts is *complete, honest about its evidence, and
transforms nothing*.

Two tiers, following ``test_ghanalss_food_label_canonical``:

* **Config-only** (everything but ``TestDelivered``) -- reads the packaged YAML
  and nothing else.  No cache, no microdata, milliseconds.  This is the tier
  that matters: it is the one that runs in CI.
* **Data-gated** (``TestDelivered``) -- that ``attrs`` actually arrive on a
  built table; skipped when the cache is cold.
"""
import csv
import re
import warnings
from pathlib import Path

import pandas as pd
import pytest

from lsms_library.recall import (
    ASK_COUNT_BASES, BASIS_LADDER, PERIOD_TABLES, TABLES_WITH_RECORD, VARIATION_AXES,
    RecallRecord,
    recall_records, records_for_frame, attach, merge_attrs,
)
from lsms_library.paths import countries_root

#: Countries carrying a generated `_/recall.yml`.
COUNTRIES = sorted(
    p.parent.parent.name
    for p in Path(countries_root()).glob("*/_/recall.yml"))


def _all_records():
    for c in COUNTRIES:
        for wave, r in recall_records(c).items():
            yield c, wave, r


class TestVocabulary:
    """The fields whose whole job is to stop a weak source becoming a fact."""

    def test_countries_have_records(self):
        assert COUNTRIES, "no _/recall.yml found -- did promotion run?"

    @pytest.mark.parametrize("field,allowed", [
        ("basis", BASIS_LADDER),
        ("ask_count_basis", ASK_COUNT_BASES),
    ])
    def test_values_are_in_vocabulary(self, field, allowed):
        bad = {f"{c} {w}": getattr(r, field)
               for c, w, r in _all_records() if getattr(r, field) not in allowed}
        assert not bad, f"{field} outside {allowed}: {bad}"

    def test_variation_axes_are_in_vocabulary(self):
        bad = {f"{c} {w}": r.within_wave_variation
               for c, w, r in _all_records()
               if r.within_wave_variation is not None
               and r.within_wave_variation not in VARIATION_AXES}
        assert not bad, f"unknown within_wave_variation: {bad}"


class TestHonesty:
    """The invariants that make a number in this table worth reading."""

    def test_not_recorded_asserts_nothing(self):
        """'Nobody has looked' and 'the window is N days' cannot both be true.

        This is the Albania unevidenced-absence failure in its recall form: a
        claim nobody can trace, which is therefore permanent whether or not it
        is right.
        """
        bad = {f"{c} {w}": r.recall_days for c, w, r in _all_records()
               if r.basis == "not-recorded" and r.recall_days is not None}
        assert not bad, f"not-recorded cells asserting a window: {bad}"

    def test_varying_cells_carry_the_axis_not_a_number(self):
        """A cell whose DELIVERED window differs inside the wave gets no number.

        GhanaLSS 1991-92 is 2 days x 7 asks rural and 3 x 10 urban; either
        number alone misreports the other stratum by ~2x.
        """
        bad = {f"{c} {w}": (r.within_wave_variation, r.recall_days, r.n_asks)
               for c, w, r in _all_records()
               if r.within_wave_variation and
               (r.recall_days is not None or r.n_asks is not None)}
        assert not bad, f"varying cells carrying a single number: {bad}"

    def test_every_stated_window_cites_its_evidence(self):
        bad = [f"{c} {w}" for c, w, r in _all_records()
               if r.recall_verbatim and not r.evidence]
        assert not bad, f"a stated window with no citation: {bad}"

    def test_exposure_is_derived_never_stored(self):
        """`total_exposure_days` is a property, so the three cannot drift apart."""
        for c, w, r in _all_records():
            if r.recall_days is not None and r.n_asks is not None:
                assert r.total_exposure_days == r.recall_days * r.n_asks
            else:
                assert r.total_exposure_days is None, f"{c} {w}"

    def test_records_are_immutable(self):
        c, w, r = next(_all_records())
        with pytest.raises(TypeError, match="immutable"):
            r.recall_days = 999


class TestConstructionRefusesContradictions:
    """The record refuses to be built wrong, not merely audited afterwards."""

    def test_defaults_are_validated_and_stored(self):
        """A record built with no `basis` IS `not-recorded`, in the mapping.

        The two non-None defaults are stored rather than merely returned by
        attribute lookup: a frame read back from parquet keeps only the
        mapping, and `is_recorded` must still be answerable from it.
        """
        r = RecallRecord(country="X", wave="1")
        assert r.basis == "not-recorded" == r["basis"]
        assert r.ask_count_basis == "unknown" == r["ask_count_basis"]
        assert not r.is_recorded and r.total_exposure_days is None

    def test_missing_country_or_wave_is_a_TypeError(self):
        with pytest.raises(TypeError, match="missing required"):
            RecallRecord(wave="1", basis="questionnaire")

    def test_rejects_unknown_basis(self):
        with pytest.raises(ValueError, match="not one of"):
            RecallRecord(country="X", wave="1", basis="vibes")

    def test_rejects_number_on_a_varying_cell(self):
        with pytest.raises(ValueError, match="must leave the number null"):
            RecallRecord(country="X", wave="1", basis="questionnaire",
                         within_wave_variation="stratum", recall_days=7)

    def test_rejects_window_on_a_not_recorded_cell(self):
        with pytest.raises(ValueError, match="cannot both be true"):
            RecallRecord(country="X", wave="1", basis="not-recorded",
                         recall_days=7)


class TestAskCountByColumn:
    """``n_asks_by_column`` (GH #851 r1, R1): a flow column asked a different
    number of times than the module -- Burkina Faso 2014's quantity grid is
    in passage 1 of 4.  Held to the evidence standard of the count it
    refines, and refused outright where it would silently do nothing."""

    GOOD = dict(country="X", wave="1", recall_days=7, n_asks=4,
                basis="config-comment", evidence="CONTENTS.org:844")

    def test_accepted_and_applied_per_column(self):
        r = RecallRecord(**self.GOOD, n_asks_by_column={"Quantity": 1})
        assert dict(r.n_asks_by_column) == {"Quantity": 1}
        assert r.n_asks_for("Quantity") == 1 and r.n_asks_for("Expenditure") == 4
        assert r.exposure_days("Quantity") == 7
        assert r.exposure_days("Expenditure") == 28 == r.total_exposure_days

    def test_absent_or_empty_is_no_override(self):
        for value in (None, {}):
            r = RecallRecord(**self.GOOD, n_asks_by_column=value)
            assert r.n_asks_by_column is None and "n_asks_by_column" not in r
            assert r.exposure_days("Quantity") == 28

    def test_an_unknown_column_is_refused(self):
        """An override naming a column period= never scales would be inert --
        exactly the defect it exists to prevent, so it may not be written."""
        with pytest.raises(ValueError, match="never scales"):
            RecallRecord(**self.GOOD, n_asks_by_column={"Quantity_kg": 1})

    @pytest.mark.parametrize("bad", [0, -1, 1.5, "two", True])
    def test_a_non_positive_integer_count_is_refused(self, bad):
        with pytest.raises(ValueError, match="positive integer"):
            RecallRecord(**self.GOOD, n_asks_by_column={"Quantity": bad})

    def test_a_non_mapping_is_refused(self):
        with pytest.raises(TypeError, match="mapping"):
            RecallRecord(**self.GOOD, n_asks_by_column=[("Quantity", 1)])

    @pytest.mark.parametrize("change,needle", [
        (dict(basis="not-recorded", recall_days=None), "weak rung"),
        (dict(basis="filename"), "weak rung"),
        (dict(evidence=None), "no evidence"),
        (dict(n_asks=None), "record the count first"),
        (dict(within_wave_variation="by-column", recall_days=None, n_asks=None),
         "varies inside the wave"),
    ])
    def test_keeps_the_basis_and_evidence_requirements(self, change, needle):
        with pytest.raises(ValueError, match=needle):
            RecallRecord(**{**self.GOOD, **change},
                         n_asks_by_column={"Quantity": 1})

    def test_the_nested_mapping_is_immutable_hashable_and_json(self):
        import copy
        import json
        import pickle
        r = RecallRecord(**self.GOOD, n_asks_by_column={"Quantity": 1})
        with pytest.raises(TypeError, match="immutable"):
            r.n_asks_by_column["Quantity"] = 4
        hash(r)
        assert copy.deepcopy(r) == r == pickle.loads(pickle.dumps(r))
        assert json.loads(json.dumps(r))["n_asks_by_column"] == {"Quantity": 1}

    def test_from_config_reads_the_yaml_mapping(self):
        r = RecallRecord.from_config("X", "1", {
            "basis": "config-comment", "recall_days": 7, "n_asks": 4,
            "evidence": "e", "n_asks_by_column": {"Quantity": 1}})
        assert r.exposure_days("Quantity") == 7

    def test_the_live_records_carry_it_where_r1_measured_it(self):
        bf = recall_records("Burkina_Faso")["2014"]
        assert dict(bf.n_asks_by_column) == {"Quantity": 1}
        assert (bf.exposure_days("Quantity"), bf.exposure_days("Expenditure")) \
            == (7, 28)
        mali = recall_records("Mali")["2014-15"]
        assert (mali.n_asks, mali.ask_count_basis, mali.total_exposure_days) \
            == (2, "declared", 14)


def _promotion_script():
    """``scripts/promote_recall_records.py`` as a module, or skip (it is
    source-checkout only, like the CSV it reads)."""
    import importlib.util
    path = (Path(__file__).resolve().parent.parent
            / "scripts" / "promote_recall_records.py")
    if not path.exists():
        pytest.skip("scripts/ is source-checkout only")
    spec = importlib.util.spec_from_file_location("_promote_recall", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    if not mod.CSV.exists():
        pytest.skip("evidence CSV is source-checkout only")
    return mod


class TestPromotion:
    """The CSV -> recall.yml step refuses what the loader refuses, and the
    committed YAML is exactly what the CSV generates (no hand edits)."""

    def test_parse_by_column(self):
        m = _promotion_script()
        assert m.parse_by_column("") == {}
        assert m.parse_by_column("Quantity=1") == {"Quantity": 1}
        assert m.parse_by_column(" Quantity = 1 ; Expenditure=4 ") == {
            "Quantity": 1, "Expenditure": 4}
        for bad in ("Quantity", "Quantity=0", "Quantity=x", "=1",
                    "Quantity=1;Quantity=2"):
            with pytest.raises(ValueError):
                m.parse_by_column(bad)

    @pytest.mark.parametrize("change,needle", [
        (dict(n_asks_by_column="Quantity_kg=1"), "period= scales only"),
        (dict(n_asks_by_column="Quantity=one"), "positive integer"),
        (dict(basis="filename"), "weak basis"),
        (dict(evidence=""), "no evidence"),
        (dict(n_visits=""), "no n_visits"),
    ])
    def test_validate_refuses_a_bad_override(self, change, needle):
        m = _promotion_script()
        row = {"country": "X", "wave": "1", "recall_days": "7",
               "n_visits": "4", "basis": "config-comment", "evidence": "e",
               "within_wave_variation": "", "n_asks_by_column": "Quantity=1"}
        assert m.validate([row]) == []
        errs = m.validate([{**row, **change}])
        assert any(needle in e for e in errs), errs

    def test_the_committed_yaml_is_what_the_csv_generates(self):
        m = _promotion_script()
        with m.CSV.open(encoding="utf-8", newline="") as _fh:
            rows = list(csv.DictReader(_fh))
        assert m.validate(rows) == []
        drift = []
        for country, text in m.generate(rows).items():
            path = Path(countries_root()) / country / "_" / "recall.yml"
            if path.parent.is_dir() and path.read_text(encoding="utf-8") != text:
                drift.append(country)
        assert not drift, (
            f"recall.yml differs from what food_recall.csv generates for "
            f"{drift}; edit the CSV and run scripts/promote_recall_records.py")


class TestCoverage:
    """Completeness against the evidence base, and the size of the gap."""

    def test_every_csv_row_promoted(self):
        """The packaged YAML must not silently lose a row of the evidence base."""
        csv_path = (Path(__file__).resolve().parent.parent
                    / ".coder" / "coverage" / "food_recall.csv")
        if not csv_path.exists():
            pytest.skip("evidence CSV is source-checkout only")
        with csv_path.open(encoding="utf-8", newline="") as _fh:
            want = {(r["country"], r["wave"]) for r in csv.DictReader(_fh)}
        got = {(c, w) for c, w, _ in _all_records()}
        missing = want - got
        assert not missing, f"CSV rows that reached no recall.yml: {sorted(missing)}"

    def test_the_gap_is_visible_not_hidden(self):
        """Roughly half the corpus is `not-recorded`, and that must stay legible.

        Not a threshold to defend -- a canary.  If this ever reads 0 without a
        deliberate questionnaire sweep, someone has filled the table by
        inference, which is the failure mode the ladder exists to prevent.
        """
        recs = list(_all_records())
        unrecorded = [f"{c} {w}" for c, w, r in recs if not r.is_recorded]
        assert unrecorded, (
            "no cell is `not-recorded` -- either a real sweep happened (update "
            "this test) or the table was filled by inference")
        assert len(unrecorded) < len(recs), "no cell has a window at all"


class TestNoTransformation:
    """The per-table transforms stay window-free.

    Phase I shipped facts only.  Phase II (#851, ruling 2026-10-18) added
    ``period=`` -- but on the generated ``Country`` method, as a post-step
    (``recall.to_period``) dividing by the DECLARED exposure; see
    ``tests/test_recall_period.py``.  The transforms themselves must still not
    take it: a window is a property of the (country, wave) record, not of the
    derivation, and ``food_prices`` must have no door for it at all.
    """

    def test_no_period_kwarg_appeared(self):
        """No transform grows ``period=`` (#851).

        Reported spend does not respond to the realised interval (elasticity
        0.018 on GLSS4), so a rate built from the survey's dates would inject
        fieldwork tempo rather than normalise -- the reason the conversion
        lives beside the record, where the only denominator on offer is the
        declared ``recall_days * n_asks``.
        """
        import inspect
        from lsms_library import transformations as T
        for fn in (T.food_expenditures_from_acquired,
                   T.food_quantities_from_acquired,
                   T.food_prices_from_acquired):
            params = inspect.signature(fn).parameters
            assert "period" not in params, (
                f"{fn.__name__} grew a `period=` kwarg; Phase I forbids it "
                f"until the ask-order bias is adjudicated -- see #851")


class TestAttach:
    """`attrs` plumbing, without needing a build."""

    def test_attach_is_never_fatal(self):
        import pandas as pd
        df = pd.DataFrame({"x": [1]})
        attach(df, "NoSuchCountry", "food_acquired")            # must not raise
        assert "recall" not in df.attrs

    def test_attach_swallows_a_failure(self, monkeypatch):
        from importlib import import_module

        # The package also exports a function named recall.
        module = import_module("lsms_library.recall")
        calls = []

        def broken(frame, country):
            calls.append(country)
            raise RuntimeError("unavailable recall record")

        monkeypatch.setattr(module, "records_for_frame", broken)
        df = pd.DataFrame({"x": [1]})
        module.attach(df, "Ethiopia", "food_acquired")
        assert calls == ["Ethiopia"]
        assert "recall" not in df.attrs

    def test_records_for_frame_filters_on_t(self):
        import pandas as pd
        c = "Ethiopia"
        recs = recall_records(c)
        if not recs:
            pytest.skip("Ethiopia has no record")
        wave = sorted(recs)[0]
        df = pd.DataFrame({"v": [1]},
                          index=pd.MultiIndex.from_tuples([(wave, "i1")],
                                                          names=["t", "i"]))
        got = records_for_frame(df, c)
        assert set(got) == {wave}, "a one-wave frame advertised other waves"

    def test_merge_attrs_unions_countries(self):
        import pandas as pd
        a, b = pd.DataFrame({"x": [1]}), pd.DataFrame({"x": [2]})
        attach(a, "Ethiopia", "food_acquired"); attach(b, "GhanaLSS", "food_acquired")
        merged = merge_attrs([a, b])
        assert {"Ethiopia", "GhanaLSS"} <= set(merged)


#: Tables whose name says food, but whose numbers do not come from the questions the
#: record quotes.  Say why, and what the table states about its own window.
ABOUT_OTHER_FOOD_QUESTIONS = {
    "consumption": "the producer's yearly aggregate; Period states it where it is known",
    "food_away": "meals away from home; RecallWindow",
    "food_consumed": "eaten in 7 days from each source; RecallWindow",
    "food_coping": "days a coping strategy was used",
    "food_own_gift_7d": "own production and gifts; RecallDays",
    "food_security": "the experience scale",
    "food_security_hfias": "the HFIAS scale",
    "months_food_inadequate": "months in a year",
}


def _every_table():
    """Every table name a scheme declares, the canonical file lists or the library derives."""
    import lsms_library
    from lsms_library.country import Country
    from lsms_library.yaml_utils import load_yaml
    names = {*Country._FOOD_DERIVED, *Country._ROSTER_DERIVED}
    schemes = list(Path(countries_root()).glob("*/_/data_scheme.yml"))
    assert len(schemes) > 30
    for path in schemes:
        names |= set(load_yaml(path)["Data Scheme"])
    return names | set(load_yaml(Path(lsms_library.__file__).with_name("data_info.yml"))["Columns"])


class TestWhichTablesCarryTheRecord:

    def test_the_classes_do_not_overlap(self):
        assert not TABLES_WITH_RECORD & set(ABOUT_OTHER_FOOD_QUESTIONS)

    def test_no_name_is_stale(self):
        named = TABLES_WITH_RECORD | set(ABOUT_OTHER_FOOD_QUESTIONS)
        assert named <= _every_table()

    def test_a_table_that_sounds_like_food_is_in_one_class(self):
        """Tables whose name says food.  A table with another name gets no record unless
        it is added to the list."""
        food = {t for t in _every_table()
                if re.search("(?<!non)food|nutri|consum|diet|meal|calor", t)}
        left = food - TABLES_WITH_RECORD - set(ABOUT_OTHER_FOOD_QUESTIONS)
        assert not left, (
            f"{sorted(left)}: does attrs['recall'] describe these numbers? If they come "
            "from the food questions recall.yml quotes, add the table to "
            "recall.TABLES_WITH_RECORD; if not, to ABOUT_OTHER_FOOD_QUESTIONS here")

    def test_whatever_is_derived_from_food_acquired_carries_it(self):
        from lsms_library.country import Country
        assert set(Country._FOOD_DERIVED) <= TABLES_WITH_RECORD
        assert set(PERIOD_TABLES) <= TABLES_WITH_RECORD

    @pytest.mark.parametrize("table", sorted(ABOUT_OTHER_FOOD_QUESTIONS) + [
        "nonfood_expenditures", "housing", "a_table_added_tomorrow"])
    def test_other_tables_get_none_and_lose_a_stored_one(self, table):
        df, _ = _frame_with_record()
        df.attrs["population"] = {"GhanaLSS": {}}
        attach(df, "GhanaLSS", table)
        assert "recall" not in df.attrs and "population" in df.attrs

    def test_the_table_must_be_named(self):
        """A caller that forgot it would be guessing which questions a frame is about."""
        with pytest.raises(TypeError):
            attach(_frame_with_record()[0], "GhanaLSS")

    @pytest.mark.parametrize("table, carried", [
        ("food_acquired", True), ("nonfood_expenditures", False)])
    def test_through_the_feature_concat(self, table, carried, monkeypatch):
        """Two countries, no data: the real attach, then the real concat."""
        import lsms_library as ll
        import lsms_library.feature as F

        def fake(name, **kw):
            def call(**kwargs):
                df = pd.DataFrame(
                    {"t": [sorted(recall_records(name))[0]], "i": ["1"], "j": ["Rice"],
                     "u": ["kg"], "s": ["purchased"], "Expenditure": [1.0]}
                ).set_index(["t", "i", "j", "u", "s"][:5 if carried else 3])
                attach(df, name, table)
                return df
            return type("Fake", (), {table: staticmethod(call), "name": name})()

        monkeypatch.setattr(ll, "Country", fake)
        feature = F.Feature(table)
        object.__setattr__(feature, "_countries", ["Ethiopia", "GhanaLSS"])
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            out = feature(["Ethiopia", "GhanaLSS"], currency=None)
        assert set(out.index.get_level_values("country")) == {"Ethiopia", "GhanaLSS"}
        assert set(out.attrs.get("recall", {})) == (
            {"Ethiopia", "GhanaLSS"} if carried else set())


def _frame_with_record(country="GhanaLSS"):
    """A frame carrying one real record on `attrs`, no build required."""
    recs = recall_records(country)
    if not recs:
        pytest.skip(f"{country} has no recall record")
    wave = sorted(recs)[0]
    df = pd.DataFrame({"x": [1, 2]},
                      index=pd.MultiIndex.from_tuples([(wave, "1"), (wave, "2")],
                                                      names=["t", "i"]))
    attach(df, country, "food_acquired")
    return df, wave


def rec(country="A", wave="1", basis="questionnaire", **kw):
    return RecallRecord(country=country, wave=wave, basis=basis, **kw)


class TestRecordsRideOnAttrs:
    """`attrs` carries the record itself, and `df.to_parquet()` must still work.

    Mirrors `test_population.py::TestRecordsRideOnAttrs`, test for test,
    because the record hit the identical wall: a frozen dataclass in `attrs`
    turned every user's `to_parquet()` on an API frame into
    `TypeError: Object of type RecallRecord is not JSON serializable` (17
    countries' `housing()` results, `tests/test_table_structure.py`).  pandas
    serialises `attrs` with `json.dumps` on the parquet write path and
    propagates `attrs` by comparing them for EQUALITY; both are pinned below.
    """

    def test_both_spellings_work_on_the_object_in_attrs(self):
        df, wave = _frame_with_record()
        block = df.attrs["recall"]["GhanaLSS"][wave]
        assert isinstance(block, RecallRecord)
        assert block.basis == block["basis"]
        assert block.country == "GhanaLSS" == block["country"]

    def test_an_absent_optional_field_reads_as_None_not_KeyError(self):
        r = rec()
        assert r.recall_days is None
        assert "recall_days" not in r             # mapping drops None fields
        with pytest.raises(KeyError):
            r["recall_days"]

    def test_the_record_compares_equal_to_the_plain_dict_it_replaced(self):
        """The load-bearing property: pandas propagates `attrs` only when every
        input compares equal, and a parquet round trip hands back a plain dict."""
        r = rec(recall_days=7, n_asks=6)
        assert r == dict(r) and dict(r) == r
        assert r == rec(recall_days=7, n_asks=6) and r is not rec(recall_days=7, n_asks=6)

    def test_merge_preserves_across_a_record_and_an_equivalent_plain_dict(self):
        new, wave = _frame_with_record()
        new = new.reset_index()
        old = pd.DataFrame({"i": ["1", "2"], "y": [3, 4]})
        old.attrs = {k: ({c: {w: dict(r) for w, r in ws.items()}
                          for c, ws in v.items()} if k == "recall" else v)
                     for k, v in new.attrs.items()}
        assert type(old.attrs["recall"]["GhanaLSS"][wave]) is dict
        assert "recall" in new.merge(old, on="i").attrs

    def test_records_are_immutable_because_the_loader_is_cached(self):
        r = recall_records("GhanaLSS")[sorted(recall_records("GhanaLSS"))[0]]
        for call in (lambda: r.__setitem__("basis", "filename"),
                     lambda: r.update({"basis": "filename"}),
                     lambda: r.pop("basis"),
                     lambda: r.clear(),
                     lambda: setattr(r, "basis", "filename"),
                     lambda: delattr(r, "basis")):
            with pytest.raises(TypeError, match="immutable"):
                call()
        assert recall_records("GhanaLSS")[r.wave].basis == r.basis

    def test_records_are_hashable(self):
        assert len({rec(), rec()}) == 1

    def test_deepcopy_and_pickle_round_trip(self):
        """pandas deepcopies `attrs` on EVERY propagation, so this is hot."""
        import copy
        import pickle
        r = rec(recall_days=7, n_asks=6, notes="x")
        for clone in (copy.deepcopy(r), pickle.loads(pickle.dumps(r))):
            assert type(clone) is RecallRecord and clone == r
            assert clone.total_exposure_days == 42

    def test_to_parquet_still_works(self, tmp_path):
        """The regression pinned: 17 `housing()` frames failed `to_parquet()`.

        pandas 3.0.2 `io/parquet.py` does `json.dumps(df.attrs)`; pyarrow's
        `pandas_compat` does the same and warns.  The round-tripped block is a
        plain dict and must equal the record, stored defaults included.
        """
        df, wave = _frame_with_record()
        path = tmp_path / "p.parquet"
        with warnings.catch_warnings():
            warnings.simplefilter("error")   # pyarrow's attrs-drop warning is fatal
            df.to_parquet(path)
        back = pd.read_parquet(path)
        blk = back.attrs["recall"]["GhanaLSS"][wave]
        assert blk == dict(df.attrs["recall"]["GhanaLSS"][wave])
        assert "basis" in blk and "ask_count_basis" in blk
        assert RecallRecord(**blk) == df.attrs["recall"]["GhanaLSS"][wave]

    def test_an_unknown_field_is_rejected_rather_than_silently_kept(self):
        with pytest.raises(TypeError, match="unexpected field"):
            RecallRecord(country="A", wave="1", basis="questionnaire",
                         recal_days=7)

    def test_country_recall_and_attrs_return_the_SAME_type(self):
        df, wave = _frame_with_record()
        from_loader = recall_records("GhanaLSS")[wave]
        from_attrs = df.attrs["recall"]["GhanaLSS"][wave]
        assert type(from_loader) is type(from_attrs) is RecallRecord

    def test_the_derived_properties_win_over_getattr(self):
        """`total_exposure_days` etc. are properties, never mapping keys."""
        r = rec(recall_days=7, n_asks=6)
        assert r.total_exposure_days == 42 and r.is_recorded and r.is_strong
        for name in ("total_exposure_days", "is_recorded", "is_strong"):
            assert name not in r


@pytest.mark.requires_s3
@pytest.mark.slow
class TestDelivered:
    """End-to-end. Skipped when the cache is cold."""

    def test_attrs_arrive_on_a_built_table(self):
        try:
            import lsms_library as ll
            df = ll.Country("Ethiopia").food_acquired()
        except Exception as e:                # pragma: no cover - no microdata
            pytest.skip(f"Ethiopia food_acquired not buildable here: {e}")
        assert "recall" in df.attrs, "no recall record on a built food table"
        assert "Ethiopia" in df.attrs["recall"]
        waves = set(df.index.get_level_values("t").astype(str))
        assert set(df.attrs["recall"]["Ethiopia"]) <= waves, (
            "the record advertises waves the frame does not contain")

    def test_another_table_of_the_country_has_none(self):
        try:
            import lsms_library as ll
            df = ll.Country("Ethiopia").nonfood_expenditures()
        except Exception as e:                # pragma: no cover - no microdata
            pytest.skip(f"Ethiopia nonfood_expenditures not buildable here: {e}")
        assert "recall" not in df.attrs and "Ethiopia" in df.attrs["population"]
        assert df["RecallWindow"].notna().all(), "the table states its own window"

    def test_population_record_still_attaches(self):
        """The new attach must not have displaced the old one."""
        try:
            import lsms_library as ll
            df = ll.Country("Ethiopia").food_acquired()
        except Exception as e:                # pragma: no cover
            pytest.skip(f"not buildable here: {e}")
        assert "population" in df.attrs


class TestFromConfigByColumn:
    """The config entry point must not erase a malformed falsey option."""

    CONFIG = {"recall_days": 7, "n_asks": 4, "basis": "config-comment",
              "evidence": "invented explicit config"}

    @pytest.mark.parametrize("value", [False, 0, "", [], ()])
    def test_falsey_nonmapping_is_refused(self, value):
        with pytest.raises(TypeError, match="n_asks_by_column must be a mapping"):
            RecallRecord.from_config("Invented", "w", {
                **self.CONFIG, "n_asks_by_column": value})

    @pytest.mark.parametrize("value,quantity_exposure", [
        (None, 28), ({}, 28), ({"Quantity": 1}, 7),
    ])
    def test_valid_boundary_preserves_exposure(self, value, quantity_exposure):
        import copy
        config = {**self.CONFIG, "n_asks_by_column": value}
        before = copy.deepcopy(config)
        record = RecallRecord.from_config("Invented", "w", config)
        assert record.exposure_days("Quantity") == quantity_exposure
        assert record.exposure_days("Expenditure") == 28
        assert config == before
        if value:
            assert dict(record.n_asks_by_column) == {"Quantity": 1}
        else:
            assert record.n_asks_by_column is None
            assert "n_asks_by_column" not in record

    def test_all_packaged_records_equal_exact_parent_config_method(self):
        from lsms_library.country import load_yaml
        seen = set()
        for country in COUNTRIES:
            data = load_yaml(Path(countries_root()) / country / "_" / "recall.yml")
            for wave, entry in data["Recall"].items():
                key = (country, str(wave))
                assert key not in seen
                seen.add(key)
                before = _parent_851_from_config(RecallRecord, country, str(wave), entry)
                after = RecallRecord.from_config(country, str(wave), entry)
                assert dict(after) == dict(before), key
                assert type(after) is type(before) is RecallRecord
                for column in ("Quantity", "Expenditure"):
                    assert after.exposure_days(column) == before.exposure_days(column), key
        # 72 through Guinea-Bissau 2021-22 (#1697), two ECVMA waves and W5.
        assert {("Niger", "2011-12"), ("Niger", "2014-15")} <= seen
        assert {("Nigeria", "2023Q3"), ("Nigeria", "2024Q1")} <= seen
        assert len(seen) == 76


# Exact pre-correction configuration method, function name only changed.
# This is a valid-packaged-record counterfactual, not the malformed-value oracle.
# Its constructor/validators are unchanged by this one-line production repair.
from typing import Any

def _parent_851_from_config(cls, country: str, wave: str, data: dict[str, Any]
                    ) -> "RecallRecord":
        def _num(key, cast):
            v = data.get(key)
            if v is None or v == "":
                return None
            return cast(v)

        return cls(
            country=country,
            wave=wave,
            recall_days=_num("recall_days", float),
            n_asks=_num("n_asks", int),
            n_asks_by_column=data.get("n_asks_by_column") or None,
            ask_count_basis=data.get("ask_count_basis") or "unknown",
            basis=data.get("basis") or "not-recorded",
            recall_verbatim=data.get("recall_verbatim") or None,
            evidence=data.get("evidence") or None,
            within_wave_variation=data.get("within_wave_variation") or None,
            n_items_delivered=_num("n_items_delivered", int),
            notes=data.get("notes") or None,
        )
