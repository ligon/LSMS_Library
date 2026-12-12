"""Mali EAC-I 2017-18 ``crop_production`` serves ``s7fq13b`` -- GH #1436, ruling R39 a.

Ruling @ligon 2026-12-11 ("defaults", R39 option a): the 2017-18 harvest state,
``eaci17_s7fp2.dta`` ``s7fq13b`` ("Evaluation de la production campagne 2017/18-Code
Etat"), is served as the EHCVM waves serve theirs (ruling 2026-11-04, option D): the
fold on the ``condition`` level, the answer as recorded in ``condition_native``.  The
fold is a table of EAC-I's OWN, ``harmonize_crop_condition_eaci17``, because the list
is not the EHCVM one: codes 3 and 4 invert it, so reading it through
``harmonize_crop_condition_ehcvm1`` would flip 7,249 rows between ``shelled`` and
``unshelled`` with no error.  ``Egrener`` (code 4) is not on the printed three-answer
card and no held document says what it means: it folds to ``unknown_condition``, and
its answer is served.

The oracle tables are written out here, so a wrong table cannot agree with itself.
Two tiers: config/synthetic (no microdata) and ``TestServed`` (builds the wave and
reads ``s7fq13b`` from the source file with its own code; ``requires_s3``).  No count
is pinned: the served rows are compared with the source rows.
"""
from __future__ import annotations

import ast
import inspect
import os
import warnings
from collections import Counter
from pathlib import Path

import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root
from lsms_library.countries.Mali._ import mali as M

WAVE = "2017-18"
TABLE = "crop_production"
SENTINEL = "unknown_condition"
FARM = "Farm-level"
STATE = "s7fq13b"
SCRIPT = countries_root() / "Mali" / WAVE / "_" / f"{TABLE}.py"

#: The ruled fold of EAC-I 2017-18's own list, by code: the oracle.
FOLD17 = {1: "unshelled", 2: "shelled", 3: "unshelled", 4: SENTINEL}
#: The .dta value labels of s7fq13b (label set S7FQ13_ETAT_LDP2).
LABELS17 = {1: "Epis/Panicules", 2: "Décortiqué", 3: "Non-Décortiqué", 4: "Egrener"}
#: The EHCVM fold, for the inversion test only.
FOLD_EHCVM = {1: "unshelled", 2: "shelled", 3: "shelled", 4: "unshelled",
              5: "shell_not_applicable"}


def _wave_dir() -> Path:
    return countries_root() / "Mali" / WAVE / "_"


def _canonical_vocabulary() -> set[str]:
    class Loader(yaml.SafeLoader):
        pass

    Loader.add_constructor("!make", lambda loader, node: {"__make__": True})
    path = Path(__file__).resolve().parents[1] / "lsms_library" / "data_info.yml"
    with open(path, encoding="utf-8") as f:
        scheme = yaml.load(f, Loader=Loader)["Columns"][TABLE]
    return set(scheme["condition"]["spellings"])


# ---------------------------------------------------------------------------
# config / synthetic
# ---------------------------------------------------------------------------

class TestTable:

    def test_the_table_is_the_ruled_fold_with_the_recorded_labels(self, monkeypatch):
        monkeypatch.chdir(_wave_dir())
        table = M._eaci17_condition_table()
        assert table["Preferred Label"].to_dict() == FOLD17
        assert table["Source Label"].to_dict() == LABELS17
        assert set(FOLD17.values()) <= _canonical_vocabulary()

    def test_codes_3_and_4_invert_the_ehcvm_table(self, monkeypatch):
        """The reason the list has a table of its own: by code, the two disagree on 3."""
        monkeypatch.chdir(_wave_dir())
        own = M._eaci17_condition_table()["Preferred Label"].to_dict()
        assert own[3] != FOLD_EHCVM[3]
        assert {c: own[c] for c in (1, 2)} == {c: FOLD_EHCVM[c] for c in (1, 2)}

    def test_a_missing_table_raises(self, tmp_path, monkeypatch):
        """A tolerant read would serve every row as the sentinel, with no signal."""
        monkeypatch.chdir(tmp_path)
        with pytest.raises((KeyError, FileNotFoundError)):
            M.eaci17_crop_conditions(pd.Series([1.0]), pd.Series(["Epis/Panicules"]))


class TestHelpers:

    def test_codes_fold_through_the_own_table_and_a_blank_is_the_sentinel(self, monkeypatch):
        monkeypatch.chdir(_wave_dir())
        codes = pd.Series([1.0, 2.0, 3.0, 4.0, float("nan")])
        labels = pd.Series([LABELS17[1], LABELS17[2], LABELS17[3], LABELS17[4], None],
                           dtype="object")
        out = M.eaci17_crop_conditions(codes, labels)
        assert out.tolist() == [FOLD17[c] for c in (1, 2, 3, 4)] + [SENTINEL]
        assert str(out.dtype) == "string"

    def test_egrener_folds_to_the_sentinel_and_its_answer_is_kept(self, monkeypatch):
        monkeypatch.chdir(_wave_dir())
        assert M.eaci17_crop_conditions(pd.Series([4.0]), pd.Series(["Egrener"])).tolist() \
            == [SENTINEL]
        assert M.eaci17_crop_condition_labels(pd.Series([" Egrener ", "", None],
                                                        dtype="object")).iloc[0] == "Egrener"

    @pytest.mark.parametrize("codes, labels", [
        ([3.0], ["Décortiqué"]),        # the EHCVM label of code 3: the wrong table
        ([4.0], ["Non-décortiqué"]),    # the EHCVM label of code 4
        ([5.0], ["Non concerné"]),      # a code this list does not have
        ([float("nan")], ["Egrener"]),  # a label with no code
        ([2.0], [None]),                # a code with no label
    ])
    def test_a_label_that_is_not_its_codes_source_label_is_refused(self, codes, labels,
                                                                   monkeypatch):
        monkeypatch.chdir(_wave_dir())
        with pytest.raises(ValueError):
            M.eaci17_crop_conditions(pd.Series(codes), pd.Series(labels, dtype="object"))

    def test_the_helpers_never_name_the_ehcvm_table(self):
        for fn in (M.eaci17_crop_conditions, M.eaci17_crop_condition_labels,
                   M._eaci17_condition_table):
            src = inspect.getsource(fn)
            assert "ehcvm1" not in src and "ehcvm_crop_conditions" not in src


class TestScript:
    """The wave script reads its build at import, so it is read with ``ast``."""

    @staticmethod
    def _tree():
        return ast.parse(SCRIPT.read_text(encoding="utf-8"))

    @staticmethod
    def _frames_read_raw(tree) -> dict[str, bool]:
        """Frame name -> True if assigned from a ``convert_categoricals=False`` read."""
        out = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
                raw = any(k.arg == "convert_categoricals" and k.value.value is False
                          for k in node.value.keywords)
                for t in node.targets:
                    if isinstance(t, ast.Name):
                        out[t.id] = raw
        return out

    def _calls(self, helper):
        tree = self._tree()
        return [n for n in ast.walk(tree) if isinstance(n, ast.Call)
                and getattr(n.func, "id", None) == helper]

    def test_the_state_is_folded_from_the_coded_read_against_the_labelled_one(self):
        tree = self._tree()
        raw = self._frames_read_raw(tree)
        call, = self._calls("eaci17_crop_conditions")
        codes, labels = call.args
        assert codes.slice.value == STATE and labels.slice.value == STATE
        assert raw[codes.value.id] is True
        assert raw.get(labels.value.id, False) is False

    def test_the_answer_is_served_from_the_labelled_read(self):
        call, = self._calls("eaci17_crop_condition_labels")
        assert call.args[0].slice.value == STATE
        assert self._frames_read_raw(self._tree()).get(call.args[0].value.id, False) is False

    def test_the_script_never_reads_the_ehcvm_fold(self):
        tree = self._tree()
        names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
        assert not {"ehcvm_crop_conditions", "ehcvm_crop_condition_labels"} & names
        literals = {n.value for n in ast.walk(tree)
                    if isinstance(n, ast.Constant) and isinstance(n.value, str)}
        assert not any("ehcvm1" in v for v in literals)


class TestFinalize:
    """``crop_production_finalize`` carries a stated condition through its collapse."""

    BASE = dict(t="2099-00", i="h1", crop="Mil", u="Sac", Quantity_sold=float("nan"),
                Unit_sold=pd.NA, Value_sold=float("nan"), months_harvested=pd.NA,
                planting_month=pd.NA, harvest_month=pd.NA, intercropped=pd.NA,
                perennial=False)

    def _run(self, rows, monkeypatch):
        monkeypatch.chdir(_wave_dir())           # the crop and unit tables
        return M.crop_production_finalize(pd.DataFrame(rows))

    def test_a_stated_row_keeps_its_state_and_a_row_without_one_is_the_sentinel(
            self, monkeypatch):
        out = self._run([
            dict(self.BASE, plot_id="1_1", Quantity=2.0, condition="shelled",
                 condition_native="Décortiqué"),
            dict(self.BASE, plot_id=FARM, Quantity=3.0, condition=None,
                 condition_native=None),
        ], monkeypatch)
        assert list(out.index.names) == ["t", "i", "plot_id", "crop", "condition"]
        got = out.reset_index().set_index("plot_id")
        assert got.loc["1_1", "condition"] == "shelled"
        assert got.loc["1_1", "condition_native"] == "Décortiqué"
        assert got.loc[FARM, "condition"] == SENTINEL
        assert pd.isna(got.loc[FARM, "condition_native"])
        assert str(out["condition_native"].dtype) == "string"

    def test_a_collapse_across_states_is_refused(self, monkeypatch):
        rows = [dict(self.BASE, plot_id="1_1", Quantity=2.0, condition="shelled",
                     condition_native="Décortiqué"),
                dict(self.BASE, plot_id="1_1", Quantity=3.0, condition="unshelled",
                     condition_native="Non-Décortiqué")]
        with pytest.raises(ValueError, match="different conditions"):
            self._run(rows, monkeypatch)

    def test_two_answers_folding_to_one_token_are_still_refused(self, monkeypatch):
        rows = [dict(self.BASE, plot_id="1_1", Quantity=2.0, condition="unshelled",
                     condition_native="Epis/Panicules"),
                dict(self.BASE, plot_id="1_1", Quantity=3.0, condition="unshelled",
                     condition_native="Non-Décortiqué")]
        with pytest.raises(ValueError, match="different conditions"):
            self._run(rows, monkeypatch)

    def test_a_frame_without_a_state_is_the_sentinel_as_before(self, monkeypatch):
        out = self._run([dict(self.BASE, plot_id="1_1", Quantity=2.0),
                         dict(self.BASE, plot_id="1_1", Quantity=3.0)], monkeypatch)
        assert out["Quantity"].tolist() == [5.0]
        assert out.index.get_level_values("condition").tolist() == [SENTINEL]
        assert out["condition_native"].isna().all()


# ---------------------------------------------------------------------------
# the built wave, against the source
# ---------------------------------------------------------------------------

def _source() -> pd.DataFrame:
    """(plot_id, native, condition, Quantity) per s7f line, straight from the file, by
    code through the tables written out above.  Imports nothing from ``countries/``."""
    from lsms_library.local_tools import get_dataframe

    cwd = os.getcwd()
    os.chdir(_wave_dir())
    try:
        raw = get_dataframe("../Data/eaci17_s7fp2.dta", convert_categoricals=False)
        lab = get_dataframe("../Data/eaci17_s7fp2.dta", convert_categoricals=True)
    finally:
        os.chdir(cwd)
    codes = pd.to_numeric(raw[STATE], errors="coerce")
    field = pd.to_numeric(raw["s7fq01"], errors="coerce").astype("Int64").astype("string")
    parcel = pd.to_numeric(raw["s7fq02"], errors="coerce").astype("Int64").astype("string")
    frame = pd.DataFrame({
        "plot_id": (field + "_" + parcel).values,
        "crop_label": lab["s7fq03"].astype("string").values,
        "condition_native": codes.map(LABELS17).values,
        "condition": codes.map(FOLD17).fillna(SENTINEL).values,
        "Quantity": pd.to_numeric(raw["s7fq13a"], errors="coerce").values,
    })
    # The build drops 'Non exploitée' (no crop to serve).
    return frame[frame["crop_label"].ne("Non exploitée").fillna(True)]


def _tuples(frame: pd.DataFrame) -> Counter:
    """Rows with a positive quantity; the build masks the 99 / 9999 "Manquant" codes."""
    q = frame["Quantity"]
    frame = frame[(q.fillna(0) > 0) & ~q.isin([99, 9999])]
    return Counter(
        (p, None if pd.isna(n) else n, c, float(q))
        for p, n, c, q in zip(frame["plot_id"], frame["condition_native"],
                              frame["condition"], frame["Quantity"]))


@pytest.fixture(scope="module")
def wave():
    import lsms_library as ll

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served = getattr(ll.Country("Mali"), TABLE)()
    return served


@pytest.mark.requires_s3
class TestServed:

    def test_index_unique_no_null_key_and_the_vocabulary(self, wave):
        assert wave.index.is_unique
        values = wave.index.get_level_values("condition")
        assert not pd.isna(values).any()
        assert set(values) <= _canonical_vocabulary()

    def test_2017_18_states_are_the_source_states(self, wave):
        g = wave.xs(WAVE, level="t").reset_index()
        src = _source()
        seasonal = g[g["plot_id"].ne(FARM).fillna(True)]
        assert (seasonal["condition_native"].value_counts().to_dict()
                == src["condition_native"].value_counts().to_dict())
        assert set(seasonal["condition_native"].dropna()) == set(LABELS17.values())
        assert _tuples(seasonal) == _tuples(src)

    def test_the_level_is_the_own_fold_of_the_column(self, wave):
        g = wave.xs(WAVE, level="t").reset_index()
        by_label = {LABELS17[code]: token for code, token in FOLD17.items()}
        expected = g["condition_native"].astype(object).map(by_label).fillna(SENTINEL)
        assert (g["condition"].astype(object) == expected).all()

    def test_egrener_is_the_sentinel_with_its_answer_served(self, wave):
        g = wave.xs(WAVE, level="t").reset_index()
        egrener = g[g["condition_native"].eq("Egrener").fillna(False)]
        assert len(egrener) > 0
        assert set(egrener["condition"]) == {SENTINEL}

    def test_tree_and_farm_level_rows_state_nothing(self, wave):
        g = wave.xs(WAVE, level="t").reset_index()
        farm = g[g["plot_id"].eq(FARM)]
        assert len(farm) > 0
        assert set(farm["condition"]) == {SENTINEL}
        assert farm["condition_native"].isna().all()

    def test_2014_15_still_carries_only_the_sentinel(self, wave):
        g = wave.xs("2014-15", level="t")
        assert set(g.index.get_level_values("condition")) == {SENTINEL}
        assert g["condition_native"].isna().all()
