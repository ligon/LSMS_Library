"""``crop_disposition`` (GH #2015, #2125; rulings @ligon 2026-12-21).

One row per source record and per use the instrument asks of it; ``u`` and
``condition`` are columns; ``Response`` separates a reported amount from a gate
answered No (served as ``Quantity`` 0), a gate answered Yes with a blank amount, an
unknown-amount code, a blank and an answer that contradicts its gate.  Design:
``SkunkWorks/crop_disposition.org``.

``TestResponses``, ``TestAssemble``, ``TestRegistration``, ``TestEthiopiaRegistration``
and ``TestEthiopiaUnitFacts`` need no microdata.  ``TestServedEHCVM2`` builds Mali and
Burkina Faso 2021-22 (``requires_s3``) and pins the design note's counts, the sold
identity against ``crop_production`` (I3, the sale's crop state included), each use's
state and native unit against the raw ``s16d`` labels, the unknown-is-never-zero rule
(I4), the derived totals (I1, I2), that every key's ``inputs`` join the rows it keys,
#2015's filter counts, the section 4 overwrite recipe, and that mixed plots and
unfinished crops are served and not derived.  ``TestServedEthiopia`` does the same for section 11, and ``TestFeature``
assembles all three through ``Feature()`` and a parquet round trip.
"""
from __future__ import annotations

import warnings
from collections import Counter
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library.crop_disposition as cd
import lsms_library.crop_disposition_uses as cdu

ROOT = Path(__file__).resolve().parent.parent / "lsms_library"
# #2015's acceptance check, written out rather than read from the module: each EHCVM-2
# use's state question, and its unit question (``<stem>b``, "Autre" text in
# ``<stem>b_autre``).
EHCVM2_STATE = {"consumed": "s16dq02c", "given": "s16dq03c", "sold": "s16dq05d",
                "stored": "s16dq13c"}
EHCVM2_UNIT = {"consumed": "s16dq02b", "given": "s16dq03b", "sold": "s16dq05b",
               "stored": "s16dq13b"}
DATA_INFO = yaml.safe_load((ROOT / "data_info.yml").read_text(encoding="utf-8"))
DECLARING = ("Mali", "Burkina_Faso")


def _scheme(country):
    class _Loader(yaml.SafeLoader):
        pass
    _Loader.add_constructor("!make", lambda loader, node: {"__make__": True})
    path = ROOT / "countries" / country / "_" / "data_scheme.yml"
    return yaml.load(path.read_text(encoding="utf-8"), Loader=_Loader)["Data Scheme"]


def _levels(spec):
    return [x.strip() for x in str(spec).strip("() ").split(",")]


# ---------------------------------------------------------------------------
# Config tier
# ---------------------------------------------------------------------------

class TestResponses:
    """The Response rule of one use, cell by cell (ruling 2026-12-21)."""

    def _one(self, q, gate=None, coded=False):
        gate = None if isinstance(gate, str) else [gate]
        r, served = cd.responses(np.array([q], dtype="float64"), gate=gate, coded=[coded])
        return r[0], served[0]

    @pytest.mark.parametrize("q,gate,coded,want,served", [
        (3.0, "none", False, cd.REPORTED, 3.0),
        (0.0, "none", False, cd.REPORTED, 0.0),
        (np.nan, "none", False, cd.BLANK, np.nan),
        (np.nan, pd.NA, False, cd.BLANK, np.nan),
        (2.0, pd.NA, False, cd.REPORTED, 2.0),
        (2.0, True, False, cd.REPORTED, 2.0),
        (np.nan, True, False, cd.GATE_YES_BLANK, np.nan),
        (0.0, True, False, cd.CONTRADICTS_GATE, 0.0),
        (np.nan, False, False, cd.GATE_NO, 0.0),
        (0.0, False, False, cd.REPORTED, 0.0),
        (5.0, False, False, cd.CONTRADICTS_GATE, 5.0),
        (np.nan, True, True, cd.CODED, np.nan),
        (np.nan, False, True, cd.CODED, np.nan),
        (np.nan, "none", True, cd.CODED, np.nan),
    ])
    def test_cell(self, q, gate, coded, want, served):
        got, value = self._one(q, gate, coded)
        assert got == want
        if np.isnan(served):
            assert np.isnan(value), "an unknown amount must never be served as a number"
        else:
            assert value == served

    def test_gate_no_is_zero_not_na(self):
        r, served = cd.responses(np.array([np.nan]), gate=[False])
        assert r[0] == cd.GATE_NO and served[0] == 0.0

    def test_a_share_or_gram_part_counts_as_recorded(self):
        r, _ = cd.responses(np.array([np.nan]), gate=[True], also_recorded=[True],
                            also_positive=[True])
        assert r[0] == cd.REPORTED

    @pytest.mark.parametrize("q,gate,value,want", [
        (np.nan, False, 50.0, cd.CONTRADICTS_GATE),   # a price for a sale of nothing
        (0.0, False, 50.0, cd.CONTRADICTS_GATE),
        (np.nan, False, 0.0, cd.GATE_NO),
        (np.nan, False, np.nan, cd.GATE_NO),
        (0.0, False, 0.0, cd.REPORTED),
        (np.nan, True, 50.0, cd.GATE_YES_BLANK),       # a value bears on a No only
        (0.0, True, 50.0, cd.CONTRADICTS_GATE),
        (4.0, True, 50.0, cd.REPORTED),
    ])
    def test_a_positive_value_contradicts_a_no(self, q, gate, value, want):
        """Round-2 review 58da7e3b, finding 5: a sold "Non" with a positive value is not
        a sale of nothing.  It is ``contradicts-gate``, served as recorded, not
        ``gate-no`` with a Quantity 0 beside the price."""
        r, served = cd.responses(np.array([q], dtype="float64"), gate=[gate],
                                 positive_value=[np.nan_to_num(value) > 0])
        assert r[0] == want
        if want == cd.GATE_NO:
            assert served[0] == 0.0
        else:
            assert np.isnan(served[0]) if np.isnan(q) else served[0] == q

    def test_use_rows_reads_a_share_and_a_gram_part_as_recorded(self):
        """The wiring, not just the rule: a loss recorded only as a share, or only as a
        GRAMS box, is reported, with no Quantity; a record with neither is blank."""
        keys = pd.DataFrame({"t": "2011-12", "i": ["a", "b", "c"], "j": "Maize"})
        rows = cd.use_rows(keys, cd.UseAnswers(
            "lost", "ph_s11q15", quantity=[np.nan, np.nan, np.nan],
            quantity_g=[np.nan, 0.0, np.nan], percent=[5.0, np.nan, np.nan]))
        assert rows["Response"].tolist() == [cd.REPORTED, cd.REPORTED, cd.BLANK]
        assert rows["Quantity"].isna().all()


class TestAssemble:
    """The long frame on a synthetic EHCVM-2-shaped record set."""

    @pytest.fixture
    def frame(self):
        keys = pd.DataFrame({"t": "2021-22", "i": ["a", "b", "c", "d"],
                             "crop": ["Mil", "Mil", "Mais", "Riz"]})
        uses = [
            cd.UseAnswers("consumed", "s16dq02", quantity=[2.0, 0.0, np.nan, np.nan],
                          unit=["Kg", None, None, None], unit_native=["Kg", None, None, None],
                          condition=["shelled", None, None, None]),
            cd.UseAnswers("sold", "s16dq05", quantity=[np.nan, 4.0, np.nan, np.nan],
                          gate=np.array([False, True, False, pd.NA], dtype=object),
                          unit=["Sac", "Kg", "Kg", None], unit_native=["Sac", "Kg", "Kg", None],
                          value=[np.nan, 900.0, np.nan, np.nan],
                          quantity_kg=[np.nan, 4.0, np.nan, np.nan]),
            cd.UseAnswers("stored", "s16dq13", quantity=[np.nan, np.nan, np.nan, np.nan],
                          gate=np.array([True, False, pd.NA, pd.NA], dtype=object),
                          coded=[False, False, True, False]),
        ]
        return cd.assemble(keys, uses, ["t", "i", "crop", "use"])

    def test_every_asked_use_of_every_answering_record(self, frame):
        # d answers nothing (blank consumed, unanswered gates): no row.
        assert sorted(set(frame.index.get_level_values("i"))) == ["a", "b", "c"]
        assert len(frame) == 9
        assert set(frame.index.get_level_values("use")) == {"consumed", "sold", "stored"}

    def test_unit_and_state_are_columns(self, frame):
        assert list(frame.index.names) == ["t", "i", "crop", "use"]
        for col in ("u", "u_native", "condition", "Response", "Quantity"):
            assert col in frame.columns
        assert list(frame.columns) == list(cd.COLUMNS)

    def test_responses(self, frame):
        r = frame["Response"]
        assert r[("2021-22", "a", "Mil", "sold")] == cd.GATE_NO
        assert r[("2021-22", "a", "Mil", "stored")] == cd.GATE_YES_BLANK
        assert r[("2021-22", "b", "Mil", "consumed")] == cd.REPORTED
        assert r[("2021-22", "b", "Mil", "stored")] == cd.GATE_NO
        assert r[("2021-22", "c", "Mais", "consumed")] == cd.BLANK
        assert r[("2021-22", "c", "Mais", "stored")] == cd.CODED

    def test_gate_no_serves_zero_and_no_unit(self, frame):
        row = frame.loc[("2021-22", "a", "Mil", "sold")]
        assert row["Quantity"] == 0 and pd.isna(row["u"]) and pd.isna(row["u_native"])
        assert frame.attrs["stray_units_behind_gate_no"] == 2  # a's Sac, c's Kg

    def test_unknown_is_never_a_number(self, frame):
        unknown = frame["Response"].isin([cd.CODED, cd.GATE_YES_BLANK, cd.BLANK])
        assert frame.loc[unknown, "Quantity"].isna().all()

    def test_sale_columns_ride_on_sold(self, frame):
        row = frame.loc[("2021-22", "b", "Mil", "sold")]
        assert (row["Quantity"], row["Value"], row["Quantity_kg"]) == (4.0, 900.0, 4.0)

    def test_a_sold_no_is_worth_zero(self, frame):
        """The coordinator's reading of ruling Q1 (2026-12-21): a "No" to a use that
        asks a value serves Value 0, as it serves Quantity 0.  A use that asks no value
        (stored, consumed) keeps Value NA, its "No" included."""
        v = frame["Value"]
        assert v[("2021-22", "a", "Mil", "sold")] == 0
        assert v[("2021-22", "c", "Mais", "sold")] == 0
        assert pd.isna(v[("2021-22", "b", "Mil", "stored")])      # a "No", no value asked
        assert v[~frame.index.get_level_values("use").isin(["sold"])].isna().all()

    def test_value_zero_only_behind_a_no(self):
        keys = pd.DataFrame({"t": "x", "i": ["a", "b", "c", "d"], "crop": "Mil"})
        sold = cd.UseAnswers(
            "sold", "q", quantity=[np.nan, np.nan, 1.0, 3.0],
            gate=np.array([False, True, pd.NA, True], dtype=object),
            value=[50.0, np.nan, 7.0, np.nan])
        f = cd.assemble(keys, [sold], ["t", "i", "crop", "use"])
        got = dict(zip(f.index.get_level_values("i"), f["Value"].astype("float64")))
        assert got["a"] == 50.0                    # a value recorded behind a No stays
        # ... and the row is not a sale of nothing (finding 5): no Quantity 0 beside it.
        a = f.xs("a", level="i").iloc[0]
        assert a["Response"] == cd.CONTRADICTS_GATE and pd.isna(a["Quantity"])
        assert np.isnan(got["b"])                  # gate-yes-blank: unknown, not 0
        assert got["c"] == 7.0                     # gate unanswered: as recorded
        assert np.isnan(got["d"])                  # a sale with no value: NA, not 0

    def test_a_sold_no_with_a_value_keeps_its_unit_and_is_not_a_stray(self):
        """Finding 5 on a synthetic row, through use_rows: a "Non" with a recorded price
        is contradicts-gate, so its unit and state are served (not masked as a gate-no
        row's are) and it is not counted as a stray unit behind a No.  A recorded value
        of 0 behind a No is a sale of nothing, not a contradiction (round-3 review
        4cf9dda2, finding 3, mutant w4: "any recorded value counts as positive")."""
        keys = pd.DataFrame({"t": "x", "i": ["a", "b", "c"], "crop": "Mil"})
        rows = cd.use_rows(keys, cd.UseAnswers(
            "sold", "s16dq05", quantity=[np.nan, np.nan, np.nan],
            gate=np.array([False, False, False], dtype=object),
            unit=["Kg", None, None], unit_native=["Kilogramme", None, None],
            condition=["shelled", None, None], condition_native=["Grain", None, None],
            value=[1500.0, np.nan, 0.0]))
        assert rows["Response"].tolist() == [cd.CONTRADICTS_GATE, cd.GATE_NO, cd.GATE_NO]
        assert pd.isna(rows.loc[0, "Quantity"]) and rows.loc[0, "Value"] == 1500.0
        assert (rows.loc[0, "u"], rows.loc[0, "u_native"], rows.loc[0, "condition"]) == \
            ("Kg", "Kilogramme", "shelled")
        for k in (1, 2):
            assert rows.loc[k, "Quantity"] == 0 and rows.loc[k, "Value"] == 0
        assert rows.attrs["stray_units_behind_gate_no"] == 0

    def test_a_use_key_joins_the_record_key(self):
        keys = pd.DataFrame({"t": "x", "i": ["a", "b"], "crop": "Mil",
                             "Derivation": pd.array(["C::t::rec", pd.NA], dtype="string")})
        uses = [cd.UseAnswers("consumed", "q2", quantity=[1.0, 1.0]),
                cd.UseAnswers("sold", "q5", quantity=[2.0, 2.0],
                              derivation=cd.keyed([True, True], "C::t::kg"))]
        f = cd.assemble(keys, uses, ["t", "i", "crop", "use"])["Derivation"]
        assert f[("x", "a", "Mil", "sold")] == "C::t::kg+C::t::rec"
        assert f[("x", "a", "Mil", "consumed")] == "C::t::rec"
        assert f[("x", "b", "Mil", "sold")] == "C::t::kg"
        assert pd.isna(f[("x", "b", "Mil", "consumed")])

    def test_keyed(self):
        got = cd.keyed(np.array([True, False, pd.NA], dtype=object), "K")
        assert list(pd.Series(got).fillna("NA")) == ["K", "NA", "NA"]

    def test_dtypes(self, frame):
        assert str(frame["Quantity"].dtype) == "Float64"
        assert str(frame["Response"].dtype) == "string"

    def test_a_repeated_record_is_refused(self):
        keys = pd.DataFrame({"t": "x", "i": ["a", "a"], "crop": ["Mil", "Mil"]})
        uses = [cd.UseAnswers("consumed", "q", quantity=[1.0, 2.0])]
        with pytest.raises(cd.CropDispositionError):
            cd.assemble(keys, uses, ["t", "i", "crop", "use"])

    def test_a_use_outside_the_vocabulary_is_refused(self):
        keys = pd.DataFrame({"t": "x", "i": ["a"], "crop": ["Mil"]})
        with pytest.raises(cd.CropDispositionError):
            cd.assemble(keys, [cd.UseAnswers("eaten", "q", quantity=[1.0])],
                        ["t", "i", "crop", "use"])

    def test_a_relabelled_gate_is_refused(self):
        with pytest.raises(cd.CropDispositionError):
            cd.yes_no(["Oui", "Peut-etre"], "Oui", "Non")


class TestRegistration:
    def test_ehcvm2_asks_four_uses(self):
        assert [u for u, *_ in cd.EHCVM2_USES] == ["consumed", "given", "sold", "stored"]
        gates = {u: g for u, _, g, _ in cd.EHCVM2_USES}
        assert gates == {"consumed": None, "given": None, "sold": "s16dq04", "stored": "s16dq12"}

    def test_ehcvm2_state_is_suffix_c_except_the_sale(self):
        """#2015: "The state is suffix c except for sales where it is d"."""
        assert {u: s for u, _, _, s in cd.EHCVM2_USES} == EHCVM2_STATE
        for use, stem, _, state in cd.EHCVM2_USES:
            assert state == f"{stem}{'d' if use == 'sold' else 'c'}", use

    def test_native_units(self):
        """#2015: "Preserve ... original ... unit": the value label as recorded, the
        "Autre" text appended after ': ', ``UML=<code>`` for a code the file does not
        label (with its text too), and a blank text appended nowhere."""
        got = cd.native_units(
            ["Kg", "Autre", "12", None, "Sac", None, "Tine "],
            [1, 99, 12, 30, 5, None, 7],
            ["", "calebasse", " boîte ", None, "  ", "x", None])
        assert list(pd.Series(got).fillna("<NA>")) == [
            "Kg", "Autre: calebasse", "UML=12: boîte", "UML=30", "Sac", "<NA>", "Tine"]
        assert str(got.dtype) == "string"
        bare = cd.native_units(["Autre", "8"], [99, 8], None)
        assert list(bare) == ["Autre", "UML=8"]

    def test_vocabularies_match_data_info(self):
        cols = DATA_INFO["Columns"]["crop_disposition"]
        assert tuple(cols["use"]["spellings"]) == cd.USES + cdu.SHARE_USES
        assert set(cols["percent_of"]["spellings"]) == set(cdu.PERCENT_OF)
        assert set(cols["use_timing"]["spellings"]) == set(cdu.USE_TIMINGS)
        assert tuple(cols["Response"]["spellings"]) == cd.RESPONSES
        assert set(cd.COLUMNS) <= set(cols), set(cd.COLUMNS) - set(cols)

    def test_canonical_index(self):
        info = DATA_INFO["Index Info"]
        levels = _levels(info["index_info"]["crop_disposition"])
        assert levels[-1] == "use" and "j" in levels and "plot_id" in levels
        assert "u" not in levels and "condition" not in levels
        assert info["missing_level_sentinels"]["crop_disposition"]["plot_id"] == "Farm-level"
        assert info["level_aliases"]["crop_disposition"]["crop"] == "j"

    @pytest.mark.parametrize("country", DECLARING)
    def test_country_scheme(self, country):
        spec = _scheme(country)["crop_disposition"]
        levels = _levels(spec["index"])
        assert levels == ["t", "i", "crop", "use"]
        for col in ("u", "Quantity", "Response", "source_variable"):
            assert col in spec, col
        assert "materialize" not in spec, "a YAML-hook table, not a Make target"

    @pytest.mark.parametrize("country", DECLARING)
    def test_wave_block_declares_the_hooked_file(self, country):
        info = yaml.safe_load((ROOT / "countries" / country / "2021-22" / "_" / "data_info.yml")
                              .read_text(encoding="utf-8"))
        assert "s16d_me_" in info["crop_disposition"]["file"]

    def test_sale_kg_keys_are_crop_productions_functions(self):
        """Ruling Q1 (2026-12-21): the same rules, by the same functions, under sibling
        keys (the key grammar ties a key to one table)."""
        pairs = {"Mali": ["sold-kg-estimate"],
                 "Burkina_Faso": ["sold-kg-estimate", "emc-plate-kg"]}
        for country, names in pairs.items():
            reg = yaml.safe_load((ROOT / "countries" / country / "_" / "derivations.yml")
                                 .read_text(encoding="utf-8"))
            for name in names:
                ours = reg[f"{country}::crop_disposition::{name}"]
                theirs = reg[f"{country}::crop_production::{name}"]
                assert ours["function"] == theirs["function"], (country, name)
                assert ours["columns"] == ["Quantity_kg"]
                assert ours["waves"] == ["2021-22"]

    def test_hooks_call_crop_productions_kg_functions(self):
        mali = (ROOT / "countries" / "Mali" / "2021-22" / "_" / "mapping.py").read_text(
            encoding="utf-8")
        assert "_MALI['ehcvm_sold_kilograms'](num['s16dq05c'], num['s16dq05a'])" in mali
        assert "KEY_DISPOSITION_SOLD_KG = 'Mali::crop_disposition::sold-kg-estimate'" in mali
        bf = (ROOT / "countries" / "Burkina_Faso" / "2021-22" / "_" / "mapping.py").read_text(
            encoding="utf-8")
        assert ("derive_sold_kg_estimate(num['s16dq05c'], num['s16dq05a'], num['s16dq06'])"
                in bf)
        reg = yaml.safe_load((ROOT / "countries" / "Burkina_Faso" / "_" / "derivations.yml")
                             .read_text(encoding="utf-8"))
        plate = reg["Burkina_Faso::crop_production::emc-plate-kg"]["function"]
        assert f"_EMC_PLATE_KG = '{plate}'" in bf
        for name in ("sold-kg-estimate", "emc-plate-kg"):
            assert f"'Burkina_Faso::crop_disposition::{name}'" in bf

    def test_hooks_import_the_module_not_its_functions(self):
        """Every callable bound in a wave mapping.py is a formatter by name."""
        for country in DECLARING:
            text = (ROOT / "countries" / country / "2021-22" / "_" / "mapping.py").read_text(
                encoding="utf-8")
            assert "import lsms_library.crop_disposition as _crop_disposition" in text
            assert "from lsms_library.crop_disposition import" not in text


ETHIOPIA_MODULE = ROOT / "countries" / "Ethiopia" / "_" / "ethiopia_crop_disposition.py"
ETHIOPIA_WAVES = ("2011-12", "2013-14", "2015-16", "2018-19", "2021-22")


def _ethiopia_namespace():
    import runpy
    return runpy.run_path(str(ETHIOPIA_MODULE))


class TestEthiopiaRegistration:
    """Ethiopia section 11, what each wave asks (questionnaires, GH #2125)."""

    @pytest.fixture(scope="class")
    def waves(self):
        return _ethiopia_namespace()["WAVES"]

    def test_every_wave_is_read(self, waves):
        assert tuple(waves) == ETHIOPIA_WAVES

    def test_uses_by_wave(self, waves):
        asked = {w: [u["use"] for u in spec["uses"]] for w, spec in waves.items()}
        assert asked["2011-12"] == ["sold", "given", "input_repayment", "animal_feed",
                                    "processed_for_sale", "seed", "lost", "stored"]
        for w in ("2013-14", "2015-16"):
            assert asked[w] == ["sold", "consumed", "given", "input_repayment",
                                "animal_feed", "seed", "lost", "stored"]
        for w in ("2018-19", "2021-22"):
            assert asked[w] == ["sold", "consumed", "paid_in_kind", "other", "lost", "stored"]
        for uses in asked.values():
            assert set(uses) <= set(cd.USES)

    def test_given_is_the_gifts_question(self, waves):
        """W1-W3 Q10 is 'gifts or reimbursements for land, labour' (one token, ruling
        2026-12-21); Q11 is the inputs-on-credit question."""
        for w in ETHIOPIA_WAVES[:3]:
            stems = {u["use"]: u["stem"] for u in waves[w]["uses"]}
            assert stems["given"] == "ph_s11q10"
            assert stems["input_repayment"] == "ph_s11q11"

    def test_only_sale_and_stock_are_gated(self, waves):
        for spec in waves.values():
            gated = {u["use"] for u in spec["uses"] if u["gate"]}
            assert gated == {"sold", "stored"}

    def test_kilo_gram_questions_fix_the_unit(self, waves):
        for w, spec in waves.items():
            for u in spec["uses"]:
                assert (u["unit"] is None) == (u["g"] is not None), (w, u["use"])
        assert all(u["unit"] is None for u in waves["2011-12"]["uses"])

    def test_scheme_and_wave_blocks(self):
        spec = _scheme("Ethiopia")["crop_disposition"]
        assert _levels(spec["index"]) == ["t", "i", "j", "production_obs", "use"]
        assert "materialize" not in spec
        for n, w in enumerate(ETHIOPIA_WAVES, start=1):
            info = yaml.safe_load((ROOT / "countries" / "Ethiopia" / w / "_" / "data_info.yml")
                                  .read_text(encoding="utf-8"))
            assert info["crop_disposition"]["file"] == f"sect11_ph_w{n}.dta"

    def test_country_mapping_binds_the_hook(self):
        text = (ROOT / "countries" / "Ethiopia" / "_" / "mapping.py").read_text(encoding="utf-8")
        assert "'ethiopia_crop_disposition.py'), 'crop_disposition')" in text

    def test_no_country_scheme_declares_derivation(self):
        for country in DECLARING + ("Ethiopia",):
            assert "Derivation" not in _scheme(country)["crop_disposition"]


ETHIOPIA_REGISTRY = ROOT / "countries" / "Ethiopia" / "_" / "derivations.yml"


class TestEthiopiaUnitFacts:
    """Ruling Q3 (b), 2026-12-21: section 11's kilos + grams and Birr + decimal are read
    by crop_production's own functions (#1959 ruling A3), under sibling keys.  Round-1
    finding 4 (b): a W2 "Kgs." 0 beside a positive or a blank quantity is no weight."""

    @pytest.fixture(scope="class")
    def ns(self):
        return _ethiopia_namespace()

    @pytest.fixture(scope="class")
    def helpers(self):
        from lsms_library import local_tools as tools
        return tools.get_formatting_functions(
            ROOT / "countries" / "Ethiopia" / "_" / "ethiopia.py", "_test_cd_ethiopia")

    def test_keys_name_crop_productions_functions(self):
        reg = yaml.safe_load(ETHIOPIA_REGISTRY.read_text(encoding="utf-8"))
        for name, cols in (("kilos-plus-grams", ["Quantity"]), ("birr-plus-decimal", ["Value"])):
            ours = reg[f"Ethiopia::crop_disposition::{name}"]
            theirs = reg[f"Ethiopia::crop_production::{name}"]
            assert ours["function"] == theirs["function"], name
            assert ours["columns"] == cols
            assert set(ours["waves"]) <= set(theirs["waves"])
        kz = reg["Ethiopia::crop_disposition::kgs-zero-withheld"]
        assert kz["columns"] == ["Quantity_kg"] and kz["waves"] == ["2013-14"]
        assert kz["function"].endswith(".ethiopia_crop_disposition:derive_kgs_zero_withheld")
        for name in ("kilos-plus-grams", "birr-plus-decimal", "kgs-zero-withheld"):
            assert reg[f"Ethiopia::crop_disposition::{name}"]["inputs"].endswith(
                f".ethiopia_crop_disposition:inputs_{name.replace('-', '_')}")

    def test_a_kgs_zero_is_no_weight_beside_a_positive_or_blank_quantity(self, ns):
        q = [5, np.nan, 0, 5, np.nan, 0, 0, np.nan]
        k = [0, 0, 0, 2.5, 3, np.nan, 4, np.nan]
        served, withheld = ns["derive_kgs_zero_withheld"](q, k)
        assert withheld.tolist() == [True, True, False, False, False, False, False, False]
        np.testing.assert_array_equal(served, [np.nan, np.nan, 0, 2.5, 3, np.nan, 4, np.nan])

    def test_w1_answers_add_grams_and_the_birr_decimal(self, ns, helpers):
        spec = ns["WAVES"]["2011-12"]
        cols = {c for u in spec["uses"] for c in (u["qty"], u["g"], u["pct"], u["value"],
                                                   u.get("value_decimal")) if c}
        gates = {u["gate"] for u in spec["uses"] if u["gate"]}
        num = pd.DataFrame({c: [np.nan] * 4 for c in sorted(cols)})
        # sold: grams only; kilos and grams; kilos, a decimal beside a blank Birr; a "No".
        num["ph_s11q03_a"] = [np.nan, 3.0, 7.0, np.nan]
        num["ph_s11q03_b"] = [250.0, 500.0, 0.0, np.nan]
        num["ph_s11q04_a"] = [100.0, 40.0, np.nan, np.nan]
        num["ph_s11q04_b"] = [50.0, 0.0, 40.0, np.nan]
        num["ph_s11q14_a"] = [np.nan, 0.0, 2.0, 1.0]
        num["ph_s11q14_b"] = [0.0, 0.0, 300.0, np.nan]
        lab = pd.DataFrame({g: [spec["yes"], spec["yes"], spec["yes"], spec["no"]]
                            for g in sorted(gates)})
        got = {a.use: a for a in ns["_answers"](spec, lab, num, helpers)}
        sold, seed = got["sold"], got["seed"]
        np.testing.assert_allclose(sold.quantity, [0.25, 3.5, 7.0, np.nan])
        np.testing.assert_allclose(sold.quantity_g, [250.0, 500.0, 0.0, np.nan])
        np.testing.assert_allclose(sold.value, [100.5, 40.0, np.nan, np.nan])
        kpg, bpd = ns["KEY_KILOS_PLUS_GRAMS"], ns["KEY_BIRR_PLUS_DECIMAL"]
        keys = [set(str(d).split("+")) if pd.notna(d) else set() for d in sold.derivation]
        assert keys == [{kpg, bpd}, {kpg}, set(), set()]
        # A grams box of 0 beside a blank kilos box stays blank (#1959: blank kilos is 0
        # only beside positive grams).
        np.testing.assert_allclose(seed.quantity, [np.nan, 0.0, 2.3, 1.0])
        assert [pd.notna(d) for d in seed.derivation] == [False, False, True, False]

    def test_the_hook_calls_the_functions(self):
        text = ETHIOPIA_MODULE.read_text(encoding="utf-8")
        assert "helpers['derive_kilos_plus_grams'](num[u['qty']], num[u['g']])" in text
        assert ("helpers['derive_birr_plus_decimal'](num[u['value']], num[u['value_decimal']])"
                in text)


# ---------------------------------------------------------------------------
# Data tier
# ---------------------------------------------------------------------------

# The design note's table (SkunkWorks/crop_disposition.org section 5), by use x Response.
EXPECTED = {
    "Mali": {
        "consumed": {"reported": 5068},
        "given": {"reported": 5068},
        "sold": {"reported": 1140, "gate-no": 3928},
        "stored": {"reported": 3271, "gate-no": 1797},
    },
    "Burkina_Faso": {
        "consumed": {"reported": 6586, "coded": 17},
        "given": {"reported": 6601, "coded": 2},
        "sold": {"reported": 1545, "gate-no": 5055, "coded": 3},
        "stored": {"reported": 5129, "gate-no": 1466, "gate-yes-blank": 8},
    },
}
POSITIVE = {"Mali": 10457, "Burkina_Faso": 13757}
RECORDS = {"Mali": 5068, "Burkina_Faso": 6603}
# #2015's filter: (household-crops, of which uses span >1 unit, of which one unit).
FILTER_2015 = {"Mali": (4528, 1168, 3360), "Burkina_Faso": (6209, 2257, 3952)}
# Ruling Q1 (2026-12-21): a sale's kilograms are crop_production's, by its functions, so
# they equal its Quantity_sold_kg on every sale (I3).  Before Q1 they differed on 4 Mali
# and 13 Burkina sales (a 0 beside a sale; Burkina's 4 plate sales filled from the EMC).
# I5 (#2202, ruling 2026-12-21: withhold): derived totals of a crop with a coded or
# gate-yes-blank use.  3 in Burkina until crop_production's fix (another lane) lands, 0
# after; the test holds on both sides of that merge.
I5_ALLOWED = {"Mali": {0}, "Burkina_Faso": {0, 3}}
# Rows by registered key: the crop decoded from the roster text (codes 55, 58, 64; every
# use of the record), and a sale's kilograms (sold rows only; ruling Q1).
KEYED_ROWS = {
    "Mali": {"Mali::crop_disposition::sold-kg-estimate": 1136},
    "Burkina_Faso": {"Burkina_Faso::crop_disposition::crop-code-from-roster-text": 420,
                     "Burkina_Faso::crop_disposition::sold-kg-estimate": 1533,
                     "Burkina_Faso::crop_disposition::emc-plate-kg": 4},
}
SALE_KG_KEYS = ("::crop_disposition::sold-kg-estimate", "::crop_disposition::emc-plate-kg")
# Round-1 finding 4 (a): a coded sale's kilograms follow crop_production's (#1711): a 0 is
# NA (Burkina's 2 beside a sold 9999); a positive recorded kilogram stays, keyed.
CODED_WITH_KG = {"Mali": 0, "Burkina_Faso": 1}
# Section 4: derived rows (harvest-from-dispositions) that carry the crop's sale, which
# dropping the row would drop.  Burkina's set holds on both sides of #2202's withhold.
SALES_ON_DERIVED = {"Mali": {716}, "Burkina_Faso": {866}}
# (household-crops with such s16c lines, of them served here, their positive use rows):
# unfinished = a line not finished; mixed = several lines, some recording a quantity and
# some not.  Neither is ever derived.
PLOT_CLASSES = {
    "Mali": {"unfinished": (1623, 332, 577), "mixed": (37, 37, 82)},
    "Burkina_Faso": {"unfinished": (739, 206, 307), "mixed": (22, 22, 38)},
}
# (derived rows, of them carrying kilograms: crop_production's harvest kg, which the
# recipe overwrites too when the caller has them).  Burkina's second pair is after
# #2202's withhold (sweep/agw-ehcvm-malawi-20261221): its 3 totals leave the derived set,
# 2 of them with kilograms.
KG_ON_DERIVED = {"Mali": {(3360, 0)}, "Burkina_Faso": {(3955, 1231), (3952, 1229)}}


# Served rows (not gate-no) whose u_native carries the file's "Autre" text, by use.
AUTRE_TEXT_ROWS = {
    "Mali": {"consumed": 31, "given": 18, "sold": 5, "stored": 6},
    "Burkina_Faso": {"consumed": 416, "given": 135, "sold": 91, "stored": 623},
}


def _key_counts(series):
    out = {}
    for v in series.astype("string").dropna():
        for k in str(v).split("+"):
            out[k] = out.get(k, 0) + 1
    return out


def _quiet(fn):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return fn()


@pytest.mark.requires_s3
class TestServedEHCVM2:
    @pytest.fixture(scope="class", params=DECLARING)
    def served(self, request):
        import lsms_library as ll
        c = ll.Country(request.param)
        return (request.param, c, _quiet(lambda: c.crop_disposition()).reset_index(),
                _quiet(lambda: c.crop_production(waves=["2021-22"])).reset_index())

    def test_counts_by_use_and_response(self, served):
        country, _, flat, _ = served
        got = {(str(u), str(r)): int(n)
               for (u, r), n in flat.groupby(["use", "Response"]).size().items()}
        want = {(u, r): n for u, d in EXPECTED[country].items() for r, n in d.items()}
        assert got == want
        assert flat.groupby(["t", "i", "crop"]).ngroups == RECORDS[country]
        assert int((flat["Quantity"].fillna(0) > 0).sum()) == POSITIVE[country]

    def test_derivation_keys(self, served):
        country, _, flat, _ = served
        assert _key_counts(flat["Derivation"]) == KEYED_ROWS[country]
        # A sale's kilograms key rides on the sold row only, and only where it has kg.
        sale_key = flat["Derivation"].astype("string").str.contains(
            "|".join(SALE_KG_KEYS), regex=True).fillna(False)
        assert flat.loc[sale_key, "use"].eq("sold").all()
        assert flat.loc[sale_key, "Quantity_kg"].notna().all()
        assert flat.loc[flat["use"].eq("sold") & flat["Quantity_kg"].notna()].index.isin(
            flat.index[sale_key]).all()

    def test_index_and_columns(self, served):
        _, _, flat, _ = served
        assert {"t", "v", "i", "crop", "use"} <= set(flat.columns)
        assert "u" in flat.columns and "condition" in flat.columns
        assert set(flat["t"]) == {"2021-22"}

    def test_I4_unknown_never_a_number(self, served):
        country, _, flat, cp = served
        unknown = flat["Response"].isin(["coded", "gate-yes-blank", "blank"])
        assert flat.loc[unknown, "Quantity"].isna().all()
        gate_no = flat["Response"].eq("gate-no")
        assert (flat.loc[gate_no, "Quantity"] == 0).all()
        assert flat.loc[gate_no, "u"].isna().all()
        # A sold "No" is worth 0 (the coordinator's reading of Q1); no other use has a value.
        sold = flat["use"].eq("sold")
        assert (flat.loc[gate_no & sold, "Value"] == 0).all()
        assert flat.loc[gate_no, "Quantity_kg"].isna().all()
        assert flat.loc[~sold, ["Value", "Quantity_kg"]].isna().all().all()
        coded = flat["Response"].eq("coded")
        assert not (flat.loc[coded, "Quantity_kg"] == 0).any()
        assert int(flat.loc[coded, "Quantity_kg"].notna().sum()) == CODED_WITH_KG[country]
        with_kg = coded & flat["Quantity_kg"].notna()
        assert flat.loc[with_kg, "Derivation"].astype("string").str.contains(
            "::crop_disposition::sold-kg-estimate", regex=False).all()
        # crop_production serves a sold "No" as 0 on every row of the crop, as here
        # (GH #2847, ruling 2026-12-31; it served NA until then).
        at = flat.loc[gate_no & sold, ["i", "crop"]].merge(cp, on=["i", "crop"])
        if "Sale_response" in cp.columns:
            assert at[["Value_sold", "Quantity_sold"]].eq(0).all().all()
            # ... under either name: a "No" on an unfinished harvest has its own.
            assert at["Sale_response"].isin(["gate-no", "gate-no-harvest-unfinished"]).all()
        else:
            assert at[["Value_sold", "Quantity_sold"]].isna().all().all()
        assert at[["i", "crop"]].drop_duplicates().shape[0] == int((gate_no & sold).sum())

    def test_I3_sold_identity(self, served):
        country, _, flat, cp = served
        # A sale is a positive amount: a "No" is 0 on every row of its crop (GH #2847).
        sales = cp[(cp["Quantity_sold"].fillna(0) > 0) | (cp["Value_sold"].fillna(0) > 0)]
        sold = flat[flat["use"].eq("sold")
                    & ((flat["Quantity"].fillna(0) > 0) | (flat["Value"].fillna(0) > 0))]
        m = sales.merge(sold, on=["i", "crop"], how="outer", indicator=True,
                        suffixes=("_cp", "_cd"), validate="one_to_one")
        assert (m["_merge"] == "both").all(), m["_merge"].value_counts()

        def same(a, b):
            a = pd.to_numeric(a).astype("float64")
            b = pd.to_numeric(b).astype("float64")
            return ((a == b) | (a.isna() & b.isna())).all()
        assert same(m["Quantity_sold"], m["Quantity_cd"])
        assert same(m["Value_sold"], m["Value"])
        ua, ub = m["Unit_sold"].astype("string"), m["u_cd"].astype("string")
        assert ((ua == ub).fillna(False) | (ua.isna() & ub.isna())).all()
        # The sale's crop state is the sale's own (s16dq05d), as crop_production serves it.
        for a, b in (("Condition_sold", "condition_cd"),
                     ("condition_sold_native", "condition_native_cd")):
            sa, sb = m[a].astype("string"), m[b].astype("string")
            assert ((sa == sb).fillna(False) | (sa.isna() & sb.isna())).all(), \
                m.loc[~((sa == sb).fillna(False) | (sa.isna() & sb.isna())), ["i", "crop", a, b]]
        assert m["condition_cd"].notna().any()
        # Ruling Q1: the sale's kilograms are crop_production's, exactly.
        assert same(m["Quantity_sold_kg"], m["Quantity_kg_cd"]), \
            m[["i", "crop", "Quantity_sold_kg", "Quantity_kg_cd"]]
        # ... and so are its keys, sale for sale.  crop_production's emc-plate-kg can sit
        # on a row for its harvest, so its SALE fill is a plate sale with kilograms and no
        # sold-kg-estimate key.
        dcp = m["Derivation_cp"].astype("string").fillna("")
        dcd = m["Derivation_cd"].astype("string").fillna("")
        cp_sold = dcp.str.contains("::crop_production::sold-kg-estimate", regex=False)
        cd_sold = dcd.str.contains("::crop_disposition::sold-kg-estimate", regex=False)
        assert (cp_sold == cd_sold).all()
        cp_plate = (m["Unit_sold"].astype("string").eq("Plat yorouba").fillna(False)
                    & ~cp_sold & m["Quantity_sold_kg"].notna()
                    & dcp.str.contains("::crop_production::emc-plate-kg", regex=False))
        cd_plate = dcd.str.contains("::crop_disposition::emc-plate-kg", regex=False)
        assert (cp_plate == cd_plate).all()
        assert int(cd_sold.sum()) + int(cd_plate.sum()) == sum(
            n for k, n in KEYED_ROWS[country].items() if k.endswith(SALE_KG_KEYS))

    def test_I2_derived_totals_are_one_unit_sums(self, served):
        _, _, flat, cp = served
        # A total withheld (#2202, Quantity NA) is not a sum to check.
        derived = cp[cp["Derivation"].astype("string").str.contains(
            "harvest-from-dispositions", na=False) & cp["Quantity"].notna()]
        pos = flat[flat["Response"].eq("reported") & (flat["Quantity"] > 0)]
        g = pos.groupby(["i", "crop"]).agg(total=("Quantity", "sum"), units=("u", "nunique"),
                                          unit=("u", "first"))
        d = derived.merge(g, left_on=["i", "crop"], right_index=True, how="left")
        assert d["total"].notna().all()
        assert np.allclose(pd.to_numeric(d["Quantity"]).astype(float), d["total"].astype(float))
        assert (d["units"] == 1).all()
        assert (d["u"].astype("string") == d["unit"].astype("string")).all()

    def test_I5_no_derived_total_past_an_unknown_use(self, served):
        country, _, flat, cp = served
        derived = cp[cp["Derivation"].astype("string").str.contains(
            "harvest-from-dispositions", na=False) & cp["Quantity"].notna()]
        unknown = flat.loc[flat["Response"].isin(["coded", "gate-yes-blank"]),
                           ["i", "crop"]].drop_duplicates()
        assert len(derived.merge(unknown, on=["i", "crop"])) in I5_ALLOWED[country]
        # Whatever crop_production does, the unknown stock is never a zero here.
        stock = flat[flat["use"].eq("stored") & flat["Response"].eq("gate-yes-blank")]
        assert stock["Quantity"].isna().all()

    def test_I1_one_derived_row_and_one_sale_per_crop(self, served):
        _, _, _, cp = served
        derived = _derived(cp)
        assert not cp.loc[derived].duplicated(["t", "i", "crop"]).any()
        assert not cp.loc[cp["Quantity_sold"].fillna(0) > 0].duplicated(["t", "i", "crop"]).any()

    def test_section_4_overwrite_recipe(self, served):
        """A caller's own one-unit sum, written by the recipe, reproduces the served
        totals; a different total moves Quantity on the derived rows only, once each,
        and no sale.  Dropping those rows instead would drop the sales they carry."""
        country, _, flat, cp = served
        derived = _derived(cp)
        pos = flat[flat["Response"].eq("reported") & (flat["Quantity"] > 0)]
        totals = pos.groupby(["t", "i", "crop"])[["Quantity"]].sum()
        pd.testing.assert_frame_equal(overwrite_derived_total(cp, totals), cp,
                                      check_exact=False)
        moved = _moved_cells(overwrite_derived_total(cp, totals * 2), cp)
        assert moved == {"Quantity": int((derived & cp["Quantity"].notna()).sum())}
        assert int((derived & (cp["Quantity_sold"].fillna(0) > 0)).sum()) in SALES_ON_DERIVED[country]
        # The caller's kilograms go on the same row (the served total kept here, so only
        # Quantity_kg moves, on every derived row).
        assert (int(derived.sum()), int((derived & cp["Quantity_kg"].notna()).sum())) \
            in KG_ON_DERIVED[country]
        own = cp.loc[derived, ["t", "i", "crop", "Quantity"]].set_index(["t", "i", "crop"])
        own["Quantity_kg"] = own["Quantity"].astype("float64") * 1000
        moved = _moved_cells(overwrite_derived_total(cp, own), cp)
        assert moved == {"Quantity_kg": int(derived.sum())}
        # A crop the caller has no total for keeps its served total.
        some = totals.iloc[: len(totals) // 2]
        moved = _moved_cells(overwrite_derived_total(cp, some * 2), cp)
        assert moved["Quantity"] < int(derived.sum())

    def test_mixed_plots_and_unfinished_crops_are_present_and_not_derived(self, served):
        """#2015's acceptance: a crop with an unfinished s16c line, or with several lines
        some of which record a quantity, is served here use by use, and crop_production
        never derives its harvest from these uses."""
        country, c, flat, cp = served
        got = plot_class_counts(_s16c_lines(country, c), flat, cp)
        assert all(v[1] > 0 and v[2] > 0 for v in got.values()), got
        assert {k: v[3] for k, v in got.items()} == {"unfinished": 0, "mixed": 0}
        assert {k: v[:3] for k, v in got.items()} == PLOT_CLASSES[country]

    def test_2015_filter_counts(self, served):
        country, c, flat, _ = served
        lines = _s16c_lines(country, c)
        lg = lines.groupby(["i", "crop"]).agg(
            done=("finished", lambda s: bool((s == "Oui").all())),
            empty=("recorded", lambda s: not s.any()))
        lg = lg[lg["done"] & lg["empty"]]
        rec = flat.groupby(["i", "crop"]).agg(
            pos=("Quantity", lambda s: bool((s.fillna(0) > 0).any())),
            bad=("Response", lambda s: bool(s.isin(["coded", "gate-yes-blank",
                                                    "contradicts-gate"]).any())))
        pos = flat[flat["Response"].eq("reported") & (flat["Quantity"] > 0)]
        rec["units"] = pos.groupby(["i", "crop"])["u"].nunique().reindex(rec.index).fillna(0)
        ok = lg.join(rec, how="inner")
        ok = ok[ok["pos"] & ~ok["bad"]]
        assert (len(ok), int((ok["units"] > 1).sum()), int((ok["units"] == 1).sum())) \
            == FILTER_2015[country]

    def test_harvest_flags_are_the_s16c_lines(self, served):
        """Ruling Q7 (a), 2026-12-22: ``harvest_finished`` / ``harvest_recorded`` are the
        record's s16c lines, read from the file here with the test's own reader: True
        where every line is "Oui" (any other answer False, a blank with none other NA),
        and any line recording s16cq16a / s16cq16c; NA on a record with no line."""
        country, c, flat, _ = served
        lines = _s16c_lines(country, c)
        lines["i"] = lines["i"].astype(str)
        lines["crop"] = lines["crop"].astype(str)
        fin = lines["finished"]
        g = lines.assign(oui=fin.eq("Oui").fillna(False),
                         other=fin.notna() & fin.ne("Oui")).groupby(["i", "crop"])
        want = pd.DataFrame({
            "harvest_finished": pd.array(np.where(g["other"].any(), False,
                                                  np.where(g["oui"].all(), True, None)),
                                         dtype="boolean"),
            "harvest_recorded": pd.array(g["recorded"].any(), dtype="boolean")},
            index=g["other"].any().index)
        rec = flat.assign(i=flat["i"].astype(str), crop=flat["crop"].astype(str)) \
            .drop_duplicates(["i", "crop"]).set_index(["i", "crop"])
        got = rec[["harvest_finished", "harvest_recorded"]]
        exp = want.reindex(got.index)
        for col in got.columns:
            assert str(got[col].dtype) == "boolean"
            same = (got[col] == exp[col]).fillna(False) | (got[col].isna() & exp[col].isna())
            assert same.all(), (col, got.loc[~same, col].head(), exp.loc[~same, col].head())
        # one value per record: every use row repeats the record's flags
        per = flat.groupby(["i", "crop"])[["harvest_finished", "harvest_recorded"]] \
            .nunique(dropna=False)
        assert (per <= 1).all().all()
        # the record classes are all present
        assert got["harvest_finished"].eq(False).any() and got["harvest_recorded"].any()

    def test_2015_filter_from_the_served_frame(self, served):
        """#2015's filter from the served frame alone (ruling Q7 (a)): finished, nothing
        recorded, a positive use, no code, gate-yes-blank or contradiction."""
        country, c, flat, _ = served
        rec = flat.groupby(["i", "crop"]).agg(
            done=("harvest_finished", lambda s: bool(s.eq(True).all())),
            recorded=("harvest_recorded", lambda s: bool(s.fillna(True).any())),
            pos=("Quantity", lambda s: bool((s.fillna(0) > 0).any())),
            bad=("Response", lambda s: bool(s.isin(["coded", "gate-yes-blank",
                                                    "contradicts-gate"]).any())))
        pos = flat[flat["Response"].eq("reported") & (flat["Quantity"] > 0)]
        rec["units"] = pos.groupby(["i", "crop"])["u"].nunique().reindex(rec.index).fillna(0)
        ok = rec[rec["done"] & ~rec["recorded"] & rec["pos"] & ~rec["bad"]]
        assert (len(ok), int((ok["units"] > 1).sum()), int((ok["units"] == 1).sum())) \
            == FILTER_2015[country]

    def test_each_use_serves_its_own_state(self, served):
        """#2015: "The state is suffix c except for sales where it is d."  Each use's
        ``condition_native`` is the label of ITS OWN state question in the file, record
        for record (round-2 review 58da7e3b, mutant mA: given read from s16dq02c)."""
        country, c, flat, _ = served
        for use, state in EHCVM2_STATE.items():
            m = _against_s16d(country, c, flat, use)
            want = m[state].mask(m["Response"].eq("gate-no"), pd.NA)
            got = m["condition_native"]
            same = (got == want).fillna(False) | (got.isna() & want.isna())
            assert same.all(), (use, m.loc[~same, ["i", "crop", "condition_native", state]]
                                .head())
            assert want.notna().any(), use

    def test_u_native_is_the_file_s_unit(self, served):
        """#2015: "Preserve quantity, original and harmonized unit".  ``u_native`` is the
        unit question's value label, with the "Autre" text appended after ': ' and
        ``UML=<code>`` for a code the file does not label (mutant mC: no text appended)."""
        country, c, flat, _ = served
        texts = {}
        for use, unit in EHCVM2_UNIT.items():
            m = _against_s16d(country, c, flat, use)
            code = m[f"{unit}#"]
            label = m[unit]
            bare = code.notna() & (label.isna() | (pd.to_numeric(label, errors="coerce")
                                                   == code).fillna(False))
            want = label.mask(bare, "UML=" + code.astype("Int64").astype("string"))
            text = m[f"{unit}_autre"]
            add = want.notna() & text.notna()
            want = want.mask(add, want + ": " + text).mask(m["Response"].eq("gate-no"), pd.NA)
            got = m["u_native"]
            same = (got == want).fillna(False) | (got.isna() & want.isna())
            assert same.all(), (use, m.loc[~same, ["i", "crop", "u_native", unit]].head())
            texts[use] = int((add & m["Response"].ne("gate-no")).sum())
        assert texts == AUTRE_TEXT_ROWS[country]

    def test_inputs_join_the_keyed_records(self, served):
        """Each EHCVM-2 key's registry ``inputs`` are exactly the records it keys, at the
        served (t, i, crop) (the framework walks ``i``): the twin of
        ``TestServedEthiopia``'s and of ``test_ehcvm_7day.py``'s
        ``test_inputs_join_to_the_served_rows``, so a key on a rewritten index (Burkina's
        crop from roster text) cannot silently unjoin (mutant mB: 100 records cut)."""
        country, c, flat, _ = served
        rec = ["t", "i", "crop"]
        for key in KEYED_ROWS[country]:
            keyed = flat[flat["Derivation"].astype("string")
                         .str.contains(key, regex=False).fillna(False).to_numpy(dtype=bool)]
            want = set(map(tuple, keyed[rec].astype(str).drop_duplicates().to_numpy()))
            inp = _quiet(lambda: c.derivation_inputs(key, wave="2021-22"))
            assert inp.index.is_unique, key
            got = set(map(tuple, inp.reset_index()[rec].astype(str).to_numpy()))
            assert want and got == want, (key, len(got - want), len(want - got))
            assert len(inp) == len(want), key


ETHIOPIA_EXPECTED = {
    "2011-12": {
        "animal_feed": {"reported": 7782, "blank": 723},
        "given": {"reported": 7878, "blank": 627},
        "input_repayment": {"reported": 7783, "blank": 722},
        "lost": {"reported": 7595, "blank": 910},
        "processed_for_sale": {"reported": 7759, "blank": 746},
        "seed": {"reported": 8239, "blank": 266},
        "sold": {"gate-no": 6709, "reported": 1749, "blank": 33, "gate-yes-blank": 11,
                 "contradicts-gate": 3},
        "stored": {"reported": 6569, "gate-no": 1749, "blank": 78, "contradicts-gate": 59,
                   "gate-yes-blank": 50},
    },
    "2013-14": {
        "animal_feed": {"reported": 9408, "blank": 66},
        "consumed": {"reported": 9422, "blank": 52},
        "given": {"reported": 9408, "blank": 66},
        "input_repayment": {"reported": 9342, "blank": 132},
        "lost": {"reported": 9405, "blank": 69},
        "seed": {"reported": 9429, "blank": 45},
        "sold": {"gate-no": 6978, "reported": 2483, "blank": 12, "gate-yes-blank": 1},
        "stored": {"reported": 7020, "gate-no": 2343, "contradicts-gate": 55, "blank": 42,
                   "gate-yes-blank": 14},
    },
    "2015-16": {
        "animal_feed": {"reported": 8167},
        "consumed": {"reported": 8167},
        "given": {"reported": 8167},
        "input_repayment": {"reported": 8167},
        "lost": {"reported": 8167},
        "seed": {"reported": 8167},
        "sold": {"gate-no": 6181, "reported": 1986},
        "stored": {"reported": 6140, "gate-no": 2026, "contradicts-gate": 1},
    },
    "2018-19": {
        "consumed": {"reported": 9300, "blank": 2},
        "lost": {"reported": 9302},
        "other": {"reported": 9302},
        "paid_in_kind": {"reported": 9302},
        "sold": {"gate-no": 6724, "reported": 2577, "contradicts-gate": 1},
        "stored": {"reported": 5177, "gate-no": 4125},
    },
    "2021-22": {
        "consumed": {"reported": 7534},
        "lost": {"reported": 7534},
        "other": {"reported": 7534},
        "paid_in_kind": {"reported": 7534},
        "sold": {"gate-no": 4768, "reported": 2760, "contradicts-gate": 6},
        "stored": {"gate-no": 4902, "reported": 2632},
    },
}
# Section 11 lines answering at least one use (W1 drops 721 all-blank lines, W4 5).
ETHIOPIA_RECORDS = {"2011-12": 8505, "2013-14": 9474, "2015-16": 8167, "2018-19": 9302,
                    "2021-22": 7534}
# Sales crop_production does not serve: none since #1959's ruling Q3 (PR #2244) serves an
# own-unit sale quantity (6 before: W2 1, W4 4, W5 1).
ETHIOPIA_SALES_NOT_IN_CP = 0
# Sale quantities beside which crop_production serves none, (cells, (holder, crop) keys):
# W5 holder-crops whose several section 11 lines sold in two or more units, where it sums
# the Birr and serves no quantity (Ethiopia::crop_production::hh-crop-sale-two-units).
ETHIOPIA_TWO_UNIT_CELLS = (58, 28)
# A sold "No" (Value 0 here) against crop_production's Value_sold at its (t, i, holder,
# crop): 0 where one row carries the "No", NA where the crop has several section 9 rows
# and none carries it, positive where another line of the key sold, no row at all.
ETHIOPIA_GATE_NO_VS_CP = {"0": 19093, "NA": 8352, "positive": 108, "absent": 3531}
# Rows by registered key, by wave and use (ruling Q3 (b); round-1 finding 4 (b)).
_KPG, _BPD, _KZ = ("Ethiopia::crop_disposition::" + k for k in
                   ("kilos-plus-grams", "birr-plus-decimal", "kgs-zero-withheld"))
ETHIOPIA_KEYED = {
    **{(_KPG, "2011-12", u): n for u, n in (
        ("sold", 230), ("given", 170), ("input_repayment", 27), ("animal_feed", 31),
        ("processed_for_sale", 43), ("seed", 1121), ("lost", 72), ("stored", 707))},
    (_KPG, "2013-14", "sold"): 182, (_KPG, "2013-14", "stored"): 297,
    (_BPD, "2011-12", "sold"): 239,
    **{(_KZ, "2013-14", u): n for u, n in (
        ("consumed", 22), ("given", 4), ("input_repayment", 5), ("animal_feed", 17),
        ("seed", 11), ("lost", 9))},
}


@pytest.mark.requires_s3
class TestServedEthiopia:
    @pytest.fixture(scope="class")
    def whole(self):
        import lsms_library as ll
        c = ll.Country("Ethiopia")
        return (_quiet(lambda: c.crop_disposition()).reset_index(),
                _quiet(lambda: c.crop_production()).reset_index())

    @pytest.fixture(scope="class")
    def served(self, whole):
        """The amounts of section 11; its shares and section 12 are
        ``test_gh2125_ethiopia_shares.py``'s."""
        flat, cp = whole
        return flat[flat["production_obs"].str.startswith("reported:s11:")
                    & ~cdu.is_share(flat["use"])].reset_index(drop=True), cp

    def test_w1_unsold_crops_without_a_harvest_record(self, served):
        """GH #2265. Compare W1 section 11 with section 9 before any filtering."""
        import lsms_library as ll
        from lsms_library.local_tools import format_id, get_dataframe, id_walk
        from lsms_library.paths import countries_root

        wave = "2011-12"
        flat, cp = served
        cp, _ = _eth_cp(cp[cp.t.eq(wave)])
        no = flat[flat.t.eq(wave) & flat["use"].eq("sold") & flat.Response.eq("gate-no")].copy()
        parts = no.production_obs.str.split(":")
        no["holder"] = parts.str[2]
        no["code"] = pd.to_numeric(parts.str[3], errors="coerce").astype("Int64")
        # Include the five uncoded lines here. The sale price check omits them.
        labels = ["i", "holder", "j"]
        absent = no[~no.set_index(labels).index.isin(cp.set_index(labels).index)]
        assert (len(absent), absent.code.isna().sum()) == (3326, 5)

        path = countries_root() / "Ethiopia" / wave / "Data" / "sect9_ph_w1.dta"
        raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        assert (len(raw), raw.crop_code.isna().sum()) == (7750, 4)
        fields = pd.DataFrame({
            "t": wave, "i": raw.household_id.map(format_id),
            "holder": raw.holder_id.map(format_id), "code": raw.crop_code.astype("Int64"),
        })
        fields["plot_id"] = (fields.holder + "_" + raw.parcel_id.map(format_id)
                             + "_" + raw.field_id.map(format_id))
        fields = id_walk(fields.set_index(["t", "i"]), ll.Country("Ethiopia").updated_ids,
                         state="raw").reset_index().dropna(subset=["code"])

        # Count section 9 fields even where a quantity is blank. Exclude the
        # extra section 12 fields and farm sale rows from this identity check.
        section9 = cp[cp.plot_id.ne("Farm-level") & cp.production_obs.str.startswith("reported:crop_code:")]
        keys = ["i", "plot_id", "code"]
        original = fields.set_index(keys).index
        actual = section9.rename(columns={"crop_code": "code"}).set_index(keys).index
        assert original.is_unique and actual.is_unique
        assert len(original) == len(actual) == 7746
        assert original.isin(actual).all()

        coded = absent.dropna(subset=["code"])
        key = ["i", "holder", "code"]
        assert not coded.set_index(key).index.isin(fields.set_index(key).index).any()
        household = ["i", "code"]
        assert coded.set_index(household).index.isin(fields.set_index(household).index).sum() == 19

    def test_counts_by_wave_use_and_response(self, served):
        flat, _ = served
        got = {(str(t), str(u), str(r)): int(n)
               for (t, u, r), n in flat.groupby(["t", "use", "Response"]).size().items()}
        want = {(t, u, r): n for t, d in ETHIOPIA_EXPECTED.items()
                for u, e in d.items() for r, n in e.items()}
        assert got == want
        records = flat.drop_duplicates(["t", "i", "j", "production_obs"]).groupby("t").size()
        assert {str(t): int(n) for t, n in records.items()} == ETHIOPIA_RECORDS
        # Every record has a row for every use its wave asks.
        assert len(flat) == sum(n * len(ETHIOPIA_EXPECTED[t])
                                for t, n in ETHIOPIA_RECORDS.items())

    def test_index_and_coordinates(self, served):
        flat, _ = served
        assert not flat.duplicated(["t", "i", "j", "production_obs", "use"]).any()
        assert flat["use"].isin(cd.USES).all()

    def test_I4_unknown_never_a_number(self, served):
        flat, _ = served
        unknown = flat["Response"].isin(["coded", "gate-yes-blank", "blank"])
        assert flat.loc[unknown, "Quantity"].isna().all()
        gate_no = flat["Response"].eq("gate-no")
        assert (flat.loc[gate_no, "Quantity"] == 0).all()
        assert flat.loc[gate_no, "u"].isna().all()
        kilo = flat["u_source"].eq("instrument")
        assert (flat.loc[kilo, "u"] == "Kg").all()
        # Every wave's sale asks a value: a sold "No" is worth 0 (Q1, coordinator's
        # reading); no other use asks one.
        sold = flat["use"].eq("sold")
        assert (flat.loc[gate_no & sold, "Value"] == 0).all()
        assert int((gate_no & sold).sum()) == 31360
        assert flat.loc[~sold, "Value"].isna().all()
        # Round-1 finding 4 (b): a W2 "Kgs." 0 beside a positive or a blank quantity is no
        # weight (NA, keyed); a 0 beside a recorded 0 and every positive "Kgs." stay.
        q, k = flat["Quantity"], flat["Quantity_kg"]
        kz = flat["Derivation"].astype("string").str.contains(_KZ, regex=False).fillna(False)
        assert flat.loc[kz, "Quantity_kg"].isna().all()
        assert not ((k == 0).fillna(False) & ~(q == 0).fillna(False)).any()
        resp = flat["Response"]
        assert (int((kz & resp.eq("reported")).sum()), int((kz & resp.eq("blank")).sum())) \
            == (55, 13)
        pos_kg = (k > 0).fillna(False)
        assert int((pos_kg & resp.eq("blank")).sum()) == 3
        assert int((pos_kg & (q == 0).fillna(False)).sum()) == 14
        assert int((k == 0).fillna(False).sum()) > 0

    def test_derivation_keys(self, served):
        flat, _ = served
        got = Counter((k, str(t), str(u))
                      for d, t, u in zip(flat["Derivation"].astype("string"), flat["t"],
                                         flat["use"]) if pd.notna(d) for k in str(d).split("+"))
        assert dict(got) == ETHIOPIA_KEYED
        # Kilos plus grams: keyed exactly where a positive GRAMS answer was read, and the
        # GRAMS box is kept as recorded beside the combined Quantity.
        kpg = flat["Derivation"].astype("string").str.contains(_KPG, regex=False).fillna(False)
        assert kpg.to_numpy(dtype=bool).tolist() == (flat["Quantity_g"].fillna(0) > 0).tolist()
        assert (flat.loc[kpg, "Quantity"] >= flat.loc[kpg, "Quantity_g"] / 1000 - 1e-9).all()

    def test_inputs_join_the_keyed_records(self, whole):
        """Each sibling key's registry ``inputs`` are exactly the section 11 and 12 lines
        it keys, sold or not, at this table's record grain (the framework walks ``i``)."""
        import lsms_library as ll
        flat, _ = whole
        c = ll.Country("Ethiopia")
        rec = ["t", "i", "j", "production_obs"]
        for key, waves in ((_KPG, ("2011-12", "2013-14")), (_BPD, ("2011-12",)),
                           (_KZ, ("2013-14",))):
            keyed = flat[flat["Derivation"].astype("string")
                         .str.contains(key, regex=False).fillna(False).to_numpy(dtype=bool)]
            want = set(map(tuple, keyed[rec].astype(str).drop_duplicates().to_numpy()))
            got = set()
            for w in waves:
                inp = _quiet(lambda: c.derivation_inputs(key, wave=w))
                assert inp.index.is_unique, (key, w)
                got |= set(map(tuple, inp.reset_index()[rec].astype(str).to_numpy()))
            assert want and got == want, (key, len(got - want), len(want - got))
        # Kilos plus grams reaches uses other than the sale (W1 seed, stock, ...).
        kpg = flat["Derivation"].astype("string").str.contains(_KPG, regex=False).fillna(False)
        assert set(flat.loc[kpg.to_numpy(dtype=bool), "use"]) > {"sold"}

    def test_I3_sold_identity(self, served):
        """Every section 11 sale is crop_production's, at its grain (t, i, holder, crop):
        the same Birr (W1's decimal included); the same quantity wherever crop_production
        serves one (W1/W2 kilos plus grams included)."""
        flat, cp = served
        key = ["t", "i", "holder", "j"]
        sold = _eth_sold(flat)
        pos = (sold["Quantity"].fillna(0) > 0) | (sold["Value"].fillna(0) > 0)
        cdv = sold[pos].groupby(key)["Value"].sum(min_count=1).astype("float64")
        cp, s12 = _eth_cp(cp)
        cps = cp[~s12 & ((cp["Value_sold"].fillna(0) > 0) | (cp["Quantity_sold"].fillna(0) > 0))]
        cpv = cps.groupby(key)["Value_sold"].sum(min_count=1).astype("float64")
        assert cpv.index.difference(cdv.index).empty
        missing = cdv.index.difference(cpv.index)
        assert len(missing) == ETHIOPIA_SALES_NOT_IN_CP
        common = cdv.index.intersection(cpv.index)
        a, b = cdv.loc[common], cpv.loc[common]
        assert (a.isna() == b.isna()).all()
        assert np.allclose(a.fillna(-1), b.fillna(-1))
        # Quantity, by (key, unit), wherever crop_production serves one.
        q = sold[sold["Quantity"].notna()].assign(unit=lambda d: d["u"].astype("string"))
        q_cd = q.groupby(key + ["unit"])["Quantity"].sum().astype("float64")
        p = cp[~s12 & cp["Quantity_sold"].notna()].assign(
            unit=lambda d: d["Unit_sold"].astype("string"))
        q_cp = p.groupby(key + ["unit"])["Quantity_sold"].sum().astype("float64")
        both = pd.concat([q_cd.rename("cd"), q_cp.rename("cp")], axis=1)
        served_q = both.dropna(subset=["cp"])
        assert np.isclose(served_q["cd"].fillna(-1), served_q["cp"]).all(), \
            served_q[~np.isclose(served_q["cd"].fillna(-1), served_q["cp"])]
        # Where it serves none beside a positive quantity here: its two-unit sales.
        rest = both[(both["cd"] > 0) & both["cp"].isna()].reset_index()
        keys = pd.MultiIndex.from_frame(rest[key]).unique()
        assert (len(rest), len(keys)) == ETHIOPIA_TWO_UNIT_CELLS
        two = cp["Derivation"].astype("string").str.contains(
            "::crop_production::hh-crop-sale-two-units", regex=False).fillna(False)
        assert keys.isin(pd.MultiIndex.from_frame(cp.loc[two, key])).all()

    def test_a_sold_no_against_crop_production(self, served):
        """Value 0 on every sold "No" here (the coordinator's reading of ruling Q1);
        crop_production's Value_sold at the same (t, i, holder, crop), by class."""
        flat, cp = served
        key = ["t", "i", "holder", "j"]
        sold = flat[flat["use"].eq("sold")].copy()  # unknown_crop too: absent from cp
        sold["holder"] = sold["production_obs"].str.split(":").str[2]
        no = sold[sold["Response"].eq("gate-no")].groupby(key).size().index
        cp, _ = _eth_cp(cp)  # every row, section 12 included
        v = cp.groupby(key)["Value_sold"].agg(
            pos=lambda s: bool((s > 0).any()), zero=lambda s: bool((s == 0).any()))
        v = v.reindex(no)
        absent = v["pos"].isna().to_numpy()
        pos = v["pos"].fillna(False).astype(bool).to_numpy()
        zero = v["zero"].fillna(False).astype(bool).to_numpy()
        cls = np.select([absent, pos, zero], ["absent", "positive", "0"], "NA")
        assert dict(Counter(cls)) == ETHIOPIA_GATE_NO_VS_CP
        # A positive Value_sold at a "No" is another line of the same key that sold.
        cd_pos = sold[(sold["Value"].fillna(0) > 0)
                      | (sold["Quantity"].fillna(0) > 0)].groupby(key).size().index
        assert no[cls == "positive"].isin(cd_pos).all()


FEATURE_ROWS = {"Mali": 20272, "Burkina_Faso": 26412, "Ethiopia": 671131, "Uganda": 998546}


@pytest.mark.requires_s3
class TestFeature:
    """#2015's acceptance: both EHCVM-2 countries, Ethiopia and Uganda, through the Feature
    stack, and through a parquet file."""

    @pytest.fixture(scope="class")
    def assembled(self):
        import lsms_library as ll
        return _quiet(lambda: ll.Feature("crop_disposition")(list(FEATURE_ROWS)))

    def test_every_row_on_the_canonical_index(self, assembled):
        df = assembled
        levels = _levels(DATA_INFO["Index Info"]["index_info"]["crop_disposition"])
        # Value is monetary, so Feature() appends its `currency` level (ledger §6 Q8).
        assert list(df.index.names) == ["country"] + levels + ["currency"]
        assert df.groupby(level="country").size().to_dict() == FEATURE_ROWS
        currency = df.index.to_frame(index=False).groupby("country")["currency"].unique()
        assert {c: sorted(u) for c, u in currency.items()} == {
            "Burkina_Faso": ["XOF"], "Ethiopia": ["ETB"], "Mali": ["XOF"], "Uganda": ["UGX"]}
        assert df.index.is_unique
        for name in df.index.names:
            assert not df.index.get_level_values(name).isna().any(), name
        plots = df.index.get_level_values("plot_id")
        uganda = df.index.get_level_values("country") == "Uganda"      # asked per plot
        assert set(plots[~uganda]) == {"Farm-level"}
        assert "Farm-level" not in set(plots[uganda])
        assert df["Response"].isin(cd.RESPONSES).all()
        assert df.index.get_level_values("use").isin(cd.USES + cdu.SHARE_USES).all()
        unknown = df["Response"].isin(["coded", "gate-yes-blank", "blank"])
        assert df.loc[unknown, "Quantity"].isna().all()
        no = df["Response"].eq("gate-no")
        assert (df.loc[no, "Quantity"] == 0).all()

    def test_units_and_states_stay_distinguishable(self, assembled):
        """Different units and crop states are columns, never summed into one row."""
        df = assembled[assembled["Quantity"].fillna(0) > 0]
        crop = ["country", "t", "i", "j"]
        units = df.groupby(level=crop)["u"].nunique()
        assert all(units.loc[c].gt(1).any() for c in FEATURE_ROWS)
        states = df.groupby(level=crop)["condition"].nunique()
        assert all(states.loc[c].gt(1).any() for c in ("Mali", "Burkina_Faso", "Uganda"))
        assert df.loc["Ethiopia", "condition"].isna().all()

    def test_parquet_round_trip(self, assembled, tmp_path):
        path = tmp_path / "crop_disposition.parquet"
        assembled.to_parquet(path)
        back = pd.read_parquet(path)
        assert back.equals(assembled)
        assert list(back.columns) == list(assembled.columns)
        assert list(back.dtypes) == list(assembled.dtypes)
        assert list(back.index.names) == list(assembled.index.names)


def _s16c_lines(country, c):
    """(i, crop, finished, recorded) per s16c line, decoded as crop_production decodes it
    and walked to the served id."""
    import os

    from lsms_library import local_tools as tools
    from lsms_library.paths import countries_root
    wave_dir = countries_root() / country / "2021-22" / "_"
    if country == "Burkina_Faso":
        fns = tools.get_formatting_functions(wave_dir / "mapping.py", "_test_cd_bf")
        lab, num, *_ = fns["_raw_crop_frames"]()
        out = pd.DataFrame({"i": lab["i"].astype(str), "crop": lab["crop"].astype(str),
                            "finished": lab["s16cq11"].astype("string").str.strip(),
                            "recorded": pd.to_numeric(num["s16cq16a"]).notna()
                            | pd.to_numeric(num["s16cq16c"]).notna()})
    else:
        fns = tools.get_formatting_functions(countries_root() / country / "_" / "mali.py",
                                             "_test_cd_mali")
        cwd = os.getcwd()
        os.chdir(wave_dir)
        try:
            src = tools.get_dataframe("../Data/s16c_me_mli2021.dta")
            num = tools.get_dataframe("../Data/s16c_me_mli2021.dta", convert_categoricals=False)
            out = pd.DataFrame({
                "i": fns["ehcvm_household_ids"](src, wave="2021-22").astype(str),
                "crop": fns["ehcvm_crop_labels"](src["s16cq04"]).astype(str),
                "finished": src["s16cq11"].astype("string").str.strip(),
                "recorded": pd.to_numeric(num["s16cq16a"]).notna()
                | pd.to_numeric(num["s16cq16c"]).notna()})
        finally:
            os.chdir(cwd)
    walk = c.updated_ids.get("2021-22", {})
    out["i"] = out["i"].map(lambda x: walk.get(x, x))
    return out


def _s16d_records(country, c):
    """The s16d records the hook reads, one row each: (i, crop) decoded as
    crop_production decodes them and walked to the served id, beside every state and
    unit question as labelled (stripped, blank NA), each unit's code (``<unit>#``) and
    its "Autre" text."""
    import os

    from lsms_library import local_tools as tools
    from lsms_library.paths import countries_root
    wave_dir = countries_root() / country / "2021-22" / "_"
    if country == "Burkina_Faso":
        fns = tools.get_formatting_functions(wave_dir / "mapping.py", "_test_cd_bf_d")
        _, _, lab, num, _ = fns["_raw_crop_frames"]()
        i, crop = lab["i"].astype(str), lab["crop"].astype(str)
    else:
        fns = tools.get_formatting_functions(countries_root() / country / "_" / "mali.py",
                                             "_test_cd_mali_d")
        cwd = os.getcwd()
        os.chdir(wave_dir)
        try:
            lab = tools.get_dataframe("../Data/s16d_me_mli2021.dta")
            num = tools.get_dataframe("../Data/s16d_me_mli2021.dta",
                                      convert_categoricals=False)
            i = fns["ehcvm_household_ids"](lab, wave="2021-22").astype(str)
            crop = fns["ehcvm_crop_labels"](lab["s16dq01"]).astype("string")
        finally:
            os.chdir(cwd)

    def text(col):
        out = pd.Series(lab[col].to_numpy(dtype=object)).astype("string").str.strip()
        return out.where(out.ne(""), pd.NA)
    out = pd.DataFrame({"i": pd.Series(np.asarray(i, dtype=object)).astype("string"),
                        "crop": pd.Series(np.asarray(crop, dtype=object)).astype("string")})
    for col in list(EHCVM2_STATE.values()) + list(EHCVM2_UNIT.values()):
        out[col] = text(col).to_numpy()
    for col in EHCVM2_UNIT.values():
        out[f"{col}#"] = pd.to_numeric(num[col], errors="coerce").to_numpy()
        out[f"{col}_autre"] = text(f"{col}_autre").to_numpy()
    walk = c.updated_ids.get("2021-22", {})
    out["i"] = out["i"].map(lambda x: walk.get(x, x)).astype("string")
    return out[out["crop"].notna()]


_S16D = {}


def _against_s16d(country, c, flat, use):
    """The served rows of one use, each beside its own s16d record (one to one)."""
    if country not in _S16D:
        _S16D[country] = _s16d_records(country, c)
    rows = flat[flat["use"].eq(use)][["i", "crop", "Response", "u_native",
                                      "condition_native"]].copy()
    rows["i"], rows["crop"] = rows["i"].astype("string"), rows["crop"].astype("string")
    m = rows.merge(_S16D[country], on=["i", "crop"], how="left", validate="one_to_one",
                   indicator=True)
    assert m["_merge"].eq("both").all(), (use, int(m["_merge"].ne("both").sum()))
    assert len(m) == len(rows)
    return m


def _derived(cp):
    return cp["Derivation"].astype("string").str.contains(
        "harvest-from-dispositions", regex=False).fillna(False).to_numpy(dtype=bool)


def overwrite_derived_total(cp, totals):
    """SkunkWorks/crop_disposition.org section 4, the recipe for a caller's own total of
    a crop that crop_production derives from these dispositions (EHCVM-2):

    1. select the ONE row of the (t, i, crop) whose ``Derivation`` carries
       ``harvest-from-dispositions``;
    2. overwrite its ``Quantity`` there (and ``Quantity_kg``, where ``totals`` has it);
    3. leave the sale columns as they are.

    Never drop the row: it carries the crop's sale wherever there is one (Mali 716,
    Burkina Faso 866 rows).  ``cp`` is ``crop_production`` with its index reset;
    ``totals`` is indexed (t, i, crop).  A crop with no total keeps its served one."""
    derived = _derived(cp)
    key = pd.MultiIndex.from_frame(cp[["t", "i", "crop"]].astype("string"))
    if pd.Index(key[derived]).duplicated().any():
        raise ValueError("more than one derived row for a crop (I1)")
    totals = totals.copy()
    totals.index = pd.MultiIndex.from_frame(
        totals.index.to_frame(index=False).astype("string"))
    hit = derived & np.asarray(key.isin(totals.index))
    out = cp.copy()
    new = totals.reindex(key[hit])
    for col in totals.columns:
        out.loc[hit, col] = new[col].to_numpy()
    return out


def _moved_cells(a, b):
    out = {}
    for col in b.columns:
        x, y = a[col], b[col]
        same = (x == y).fillna(False).to_numpy(dtype=bool) | (x.isna() & y.isna()).to_numpy()
        if (~same).any():
            out[col] = int((~same).sum())
    return out


def plot_class_counts(lines, flat, cp):
    """{class: (household-crops, of them served here, their positive use rows, of them
    derived in crop_production)} for #2015's unfinished crops (an s16c line not finished)
    and mixed plots (several s16c lines, some recording a quantity and some not)."""
    g = lines.groupby(["i", "crop"]).agg(
        n=("recorded", "size"),
        done=("finished", lambda s: bool((s == "Oui").all())),
        some=("recorded", "any"), every=("recorded", "all"))
    kinds = {"unfinished": ~g["done"], "mixed": (g["n"] > 1) & g["some"] & ~g["every"]}
    records = flat.groupby(["i", "crop"]).size().index
    pos = flat[(flat["Quantity"].fillna(0) > 0)].groupby(["i", "crop"]).size()
    derived = pd.MultiIndex.from_frame(cp.loc[_derived(cp), ["i", "crop"]])
    out = {}
    for kind, mask in kinds.items():
        pairs = g.index[mask.to_numpy(dtype=bool)]
        present = pairs.intersection(records)
        out[kind] = (len(pairs), len(present), int(pos.reindex(present).fillna(0).sum()),
                     int(present.isin(derived).sum()))
    return out


def _eth_sold(flat):
    sold = flat[flat["use"].eq("sold") & ~flat["j"].eq("unknown_crop")].copy()
    sold["holder"] = sold["production_obs"].str.split(":").str[2]
    return sold


def _eth_cp(cp):
    """crop_production with the section 11 holder of each row, and its section 12 rows."""
    farm = cp["plot_id"].eq("Farm-level")
    cp = cp.assign(holder=np.where(
        farm, cp["production_obs"].astype(str).str.split(":").str[2],
        cp["plot_id"].astype(str).str.split("_").str[0]))
    s12 = (cp["production_obs"].astype(str).str.startswith("reported:s12")
           | cp["Derivation"].astype("string").str.contains("sect12", na=False))
    return cp, s12.to_numpy(dtype=bool)
