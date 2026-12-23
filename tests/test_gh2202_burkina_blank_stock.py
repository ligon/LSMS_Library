"""GH #2202: a Burkina 2021-22 stock answered Oui with no amount withholds the total.

Ruling (@ligon, 2026-12-21): "WITHHOLD the 3 Burkina 2021-22 panel derived harvest totals
that skip a stock answered Yes with a blank amount.  Serve them NA under a registered
withheld key, as a 9999 is withheld (ruling 2026-12-01, #1722)."  16D.12 (s16dq12) asks
whether any of the crop is in stock and s16dq13a how much; harvest-from-dispositions sums
the positive dispositions, so a blank stock was silently left out of a served total.

``TestBuilder`` runs on invented records and reads no survey file.  ``TestOracle``
(``requires_s3``) derives the expected rows from the Panel s16c / s16d files themselves.
"""
from __future__ import annotations

import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.derivations import MULTI_SEP, records_for
from lsms_library.paths import countries_root

COUNTRY = "Burkina_Faso"
WAVE = "2021-22"
ROOT = countries_root() / COUNTRY
KEY = "Burkina_Faso::crop_production::blank-stock-total-withheld"
DISP = "Burkina_Faso::crop_production::harvest-from-dispositions"
DISPOSITIONS = ("s16dq02", "s16dq03", "s16dq05", "s16dq13")


@pytest.fixture(scope="module")
def mapping():
    spec = importlib.util.spec_from_file_location("bfa_2021_mapping_2202",
                                                  ROOT / WAVE / "_" / "mapping.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _keyed(frame, key):
    der = frame["Derivation"].astype("string")
    return der.str.split(MULTI_SEP, regex=False).map(
        lambda ks: isinstance(ks, list) and key in ks).fillna(False).astype(bool)


class TestBuilder:

    def test_the_key_is_registered_with_its_callables(self):
        rec = records_for(COUNTRY, "crop_production")[KEY]
        assert list(rec.waves) == [WAVE]
        assert rec.function.endswith("mapping:derive_blank_stock_total_withheld")
        assert rec.inputs.endswith("mapping:inputs_blank_stock_total_withheld")
        assert {"s16dq12", "s16dq13a"} <= set(rec.raw_variables)

    def test_stock_yes_blank_is_code_1_with_no_amount(self, mapping):
        rec = pd.DataFrame({"s16dq12": [1, 1, 2, 1, None], "s16dq13a": [None, 5, None, 0, None]})
        assert mapping._stock_yes_blank(rec).tolist() == [True, False, False, False, False]

    def test_the_withheld_pair_keeps_its_row_and_carries_the_key(self, mapping):
        served = pd.DataFrame({
            "i": ["1", "1", "2"], "crop": ["4", "8", "4"], "plot_id": ["1_1", "1_2", "1_1"],
            "Quantity": [float("nan"), 7.0, float("nan")], "u": ["Unknown", "Kg", "Unknown"],
            "finished": ["Oui", "Oui", "Oui"],
            "Derivation": pd.array([pd.NA, DISP, pd.NA], dtype="string")})
        disp = pd.DataFrame({"i": ["1", "2"], "crop": ["4", "4"]})
        for var in DISPOSITIONS:
            disp[f"{var}a"] = [3.0, 2.0] if var == "s16dq02" else [float("nan")] * 2
            disp[f"{var}b"] = pd.array(["Kg", "Kg"], dtype="string")
        blank = pd.MultiIndex.from_tuples([("1", "4")], names=["i", "crop"])
        out = mapping.derive_blank_stock_total_withheld(served, disp, blank, KEY)
        assert _keyed(out, KEY).tolist() == [True, False, False]
        assert out["Quantity"].isna().tolist() == [True, False, True]
        assert out["u"].tolist() == ["Unknown", "Kg", "Unknown"]

    def test_a_withheld_total_with_nowhere_to_go_is_refused(self, mapping):
        served = pd.DataFrame({
            "i": ["1", "1"], "crop": ["4", "4"], "plot_id": ["1_1", "1_2"],
            "Quantity": [float("nan")] * 2, "u": ["Unknown"] * 2, "finished": ["Oui"] * 2,
            "Derivation": pd.array([pd.NA, pd.NA], dtype="string")})
        disp = pd.DataFrame({"i": ["1"], "crop": ["4"]})
        for var in DISPOSITIONS:
            disp[f"{var}a"] = [3.0] if var == "s16dq02" else [float("nan")]
            disp[f"{var}b"] = pd.array(["Kg"], dtype="string")
        blank = pd.MultiIndex.from_tuples([("1", "4")], names=["i", "crop"])
        with pytest.raises(ValueError, match="withheld totals"):
            mapping.derive_blank_stock_total_withheld(served, disp, blank, KEY)


@pytest.mark.requires_s3
class TestOracle:
    """The expected pairs come from the Panel s16c / s16d files; Mali is checked too."""

    @pytest.fixture(scope="class")
    def served(self):
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country(COUNTRY)
            return c.crop_production(waves=[WAVE]).reset_index(), c.derivation_inputs(KEY, wave=WAVE)

    @pytest.fixture(scope="class")
    def expected(self):
        from lsms_library.local_tools import get_dataframe
        data = ROOT / WAVE / "Data" / "Panel"
        c = get_dataframe(str(data / "s16c_me_bfa2021.dta"), convert_categoricals=False)
        d = get_dataframe(str(data / "s16d_me_bfa2021.dta"), convert_categoricals=False)
        native = get_dataframe(str(data / "s16d_me_bfa2021.dta"), convert_categoricals=False,
                               missing_codes=False)
        c = c[c["s16cq04"].notna()].copy()
        keep = ~d.duplicated() & d["s16dq01"].notna()
        d, native = d[keep].copy(), native[keep]
        blank = (pd.to_numeric(d["s16dq12"], errors="coerce").eq(1)
                 & pd.to_numeric(d["s16dq13a"], errors="coerce").isna())
        assert pd.to_numeric(native.loc[blank, "s16dq13a"], errors="coerce").isna().all()
        for f in (c, d):
            f["hh"] = (f["grappe"].astype("Int64").astype(str) + "/"
                       + f["menage"].astype("Int64").astype(str))
        lines = c.assign(fin=pd.to_numeric(c["s16cq11"], errors="coerce").eq(1),
                         rec=pd.to_numeric(c["s16cq16a"], errors="coerce").notna())
        pairs = lines.groupby(["hh", "s16cq04"]).agg(n=("fin", "size"), fin=("fin", "all"),
                                                    rec=("rec", "any"))
        long = pd.concat([d[["hh", "s16dq01"]].assign(
            q=pd.to_numeric(d[f"{v}a"], errors="coerce"),
            u=pd.to_numeric(d[f"{v}b"], errors="coerce")) for v in DISPOSITIONS])
        coded = set(zip(*long.loc[long["q"] == 9999, ["hh", "s16dq01"]].T.to_numpy()))
        long = long[long["q"] > 0]
        agg = long.groupby(["hh", "s16dq01"]).agg(units=("u", "nunique"),
                                                 unitless=("u", lambda s: s.isna().any()))
        agg.index = agg.index.set_names(["hh", "s16cq04"])
        j = pairs.join(agg, how="inner")
        would = j[j["fin"] & ~j["rec"] & j["units"].eq(1) & ~j["unitless"]]
        would = would[~would.index.isin(list(coded))]
        pairs_blank = set(zip(d.loc[blank, "hh"], d.loc[blank, "s16dq01"]))
        return dict(n_blank=int(blank.sum()), withheld=would[would.index.isin(list(pairs_blank))])

    def test_the_keyed_rows_are_the_withheld_pairs(self, served, expected):
        frame, _ = served
        keyed = frame[_keyed(frame, KEY)]
        want = expected["withheld"]
        assert expected["n_blank"] > len(want) > 0
        assert len(keyed) == len(want)
        assert int(keyed["plot_id"].eq("Farm-level").sum()) == int(want["n"].gt(1).sum())

    def test_a_withheld_row_serves_no_quantity_and_no_total(self, served):
        frame, _ = served
        keyed = frame[_keyed(frame, KEY)]
        assert keyed["Quantity"].isna().all()
        assert not _keyed(keyed, DISP).any()

    def test_the_inputs_join_the_keyed_rows(self, served):
        frame, inputs = served
        keyed = frame[_keyed(frame, KEY)]
        levels = ["t", "i", "plot_id", "crop"]
        assert list(inputs.index.names) == levels
        have = set(map(tuple, inputs.reset_index()[levels].astype(str).to_numpy()))
        want = set(map(tuple, keyed[levels].astype(str).to_numpy()))
        assert len(inputs) == len(keyed) and have == want
        # The released answer, read with its labels: "Oui" (code 1).
        assert inputs["s16dq12"].astype("string").str.strip().eq("Oui").all()
        assert pd.to_numeric(inputs["s16dq13a"], errors="coerce").isna().all()

    def test_mali_has_no_stock_answered_yes_with_no_amount(self):
        # Mali derives the same totals in 2021-22 only (its own copy of the rule, mali.py).
        from lsms_library.local_tools import get_dataframe
        path = countries_root() / "Mali" / "2021-22" / "Data" / "s16d_me_mli2021.dta"
        d = get_dataframe(str(path), convert_categoricals=False, missing_codes=False)
        blank = (pd.to_numeric(d["s16dq12"], errors="coerce").eq(1)
                 & pd.to_numeric(d["s16dq13a"], errors="coerce").isna())
        assert len(d) > 0 and int(blank.sum()) == 0
