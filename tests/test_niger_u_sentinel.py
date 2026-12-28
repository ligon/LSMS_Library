"""`Unknown` is the sentinel on Niger's `u` index level -- GH #842 / #847.

A NaN on a DECLARED index level is a deferred silent deletion: the row is
served, so no build-time guard fires, and it then vanishes in whichever
``groupby`` runs first (``_finalize_result``'s canonical de-dup, ``Feature()``
assembly, or the consumer's own aggregation), because pandas
``groupby(dropna=True)`` drops NaN keys.  Niger declares ``u`` in four table
indexes; before #842 it left the level NaN wherever the enumerator recorded an
amount and no unit.

Two families here, and the split is deliberate:

* ``TestRelabelMechanism`` needs NO microdata.  It pins the mechanism -- the
  country ``u`` categorical table maps every missing-unit spelling onto
  ``Unknown``, at read time, on an INDEX LEVEL -- so a future edit that moves
  the relabel somewhere else, or re-introduces the French ``Manquant``, goes
  red on a laptop with no S3 credentials.
* ``TestNoNullUnitIsServed`` builds the real tables and is skipped when Niger
  is unavailable.

MEASURED NUMBERS, not guesses.  Every count below comes from one cold rebuild
(private ``LSMS_DATA_DIR`` with only ``dvc-cache`` symlinked in,
``LSMS_COUNTRIES_ROOT`` pinned to the branch worktree), 2026-09-09, on the
commit that introduced them.  The before/after pair is recorded because the
delta is the point of the change:

    table             rows before -> after     u NaN before -> after   u=='Unknown' after
    crop_production      41,896 -> 46,341            441 -> 0                4,920
    food_acquired       239,031 -> 239,031            12 -> 0                   12
    plot_inputs          42,364 -> 42,364              0 -> 0                   75
    community_prices     15,423 -> 15,423              0 -> 0                    0

``crop_production`` GAINS 4,445 rows and that is not a bug: those rows were
already in the wave parquets and were being DELETED by the framework's NaN-key
collapse in the three waves whose index is non-unique (2011-12 +3,135,
2014-15 +350, 2021-22 +960; 2018-19's index is unique, so its 441 NaN-``u``
rows were served rather than deleted -- which is why #842 counted 441 and not
5,663).  3,485 of the recovered rows carry a REPORTED harvest Quantity.
``plot_inputs``' 75 and ``crop_production``'s 34 pre-existing ``Manquant``
rows are the same rows under the new spelling, not new ones.

RE-MEASURED 2026-09-24 on the cold rebuild of the Niger bundle (GH #679 /
#865 / #824 / #811 / #833), same private-root recipe.  Three tables move,
each for a stated reason, none of them this test's:

    table             rows before -> after     u=='Unknown' before -> after
    crop_production      46,341 -> 46,376            4,920 -> 4,909
    food_acquired       239,882 -> 239,877                8 -> 8
    plot_inputs          42,364 -> 42,426               75 -> 74

* ``crop_production`` +46 in 2014-15: the (GRAPPE, MENAGE, EXTENSION) key
  (#679) un-collapses the 46 groups the two-column key merged.  -11 in
  2011-12: the eleven harvest lines that carried ONLY the 999999 "don't
  know" code (#865) are now all-NA and dropped by ``_finalize_result``;
  every one of them was a ``u == 'Unknown'`` row, hence 3,146 -> 3,135.
* ``food_acquired`` -5 in 2021-22: the sugar fold (#833) merges five
  households' ``Sucre poudre`` + ``Sucre morceaux`` rows at the
  ``(t, v, i, j, u, s)`` grain (an additive, lossless sum).
* ``plot_inputs`` +63 in 2014-15 (#679, as above); -1 in 2021-22: the one
  ``s16bq03a == 9999`` line (#865) is now all-NA and dropped, and it was
  the wave's ``Unknown`` row, hence 14 -> 13.
"""
from __future__ import annotations

import os
import warnings
from pathlib import Path

import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root

COUNTRY = "Niger"
SENTINEL = "Unknown"
RETIRED = "Manquant"

# Every Niger table declaring `u` in its index (read from data_scheme.yml by
# `u_tables` below; this is the expected set, so a new one cannot be added
# without updating the measured counts).
U_TABLES = ("crop_production", "food_acquired", "plot_inputs", "community_prices")

# Cold-rebuild measurements (see the module docstring for provenance).
EXPECTED_ROWS = {
    # 46,341 before the 2026-09-24 Niger bundle; 46,376 before GH #1360, whose
    # production_obs level stops the collapse destroying repeated harvest lines
    # (2011-12 +30, 2021-22 +1,010).
    # 47,416 before GH #1462 served section 3E's 575 dry-season lines.
    # 47,991 before GH #1457's Farm-level sale rows (2014-15 +498, 2021-22 +553).
    "crop_production": 49042,
    # 239,031 before GH #876.  The derived purchase value drops rows whose
    # purchased quantity is zero and which used to survive on the raw s07bq08
    # (and the gift subtraction moves more of them to zero); s07bq05 then adds
    # 15,253 new `s='inkind'` rows across the two EHCVM waves.  Net +851.
    # 239,877 before GH #1224: one 2021-22 household's two sugar rows differ in
    # unit size, so the #833 fold no longer sums them.  Quantity is unchanged.
    # GH #1997 adds both ECVMA passages. Keep the EHCVM count separate.
    "food_acquired": 239878 + 174111 + 144396,
    # 42,364 before the bundle; 42,426 before GH #1123, whose seed-crop split
    # stops the catch-all collapse eating 6 (2018-19) + 3 (2021-22) native
    # input lines.  None of the nine carries u == Unknown (counts below).
    "plot_inputs": 42553,  # GH #1123 ECVMA input_obs: +73/45 native slots.
    # 15,423 before GH #840, which stopped selecting one row per (t, v, j, u)
    # and added the variety / visit / obs levels: 2011-12 8,923 -> 32,369,
    # 2014-15 6,500 -> 13,808; then 46,177 -> 46,043 when the red team showed
    # 134 of the obs 4-6 rows were duplicate ENTRIES repeating a served row
    # (2011-12 32,369 -> 32,352, 2014-15 13,808 -> 13,691).  Still 0 `Unknown`
    # rows (below): the 795 unit-less CS07 observations are dropped, not
    # filled (CONTENTS.org).  GH #823 then wired 2018-19 (EHCVM s05): +84,444
    # rows, none of them `Unknown` (every s05 unit-size code names a unit), and
    # the 46,043 CS07 rows unchanged.  GH #1087 serves a CS07 record's first
    # entry: -30 (the obs 4-6 rows, 15 + 15), 130,487 -> 130,457.
    "community_prices": 130457,
}
EXPECTED_SENTINEL = {
    "crop_production": 6027,    # 4,920 before GH #865 dropped 11 all-sentinel lines; 4,909 before GH #1360; 4,950 before GH #1462 (+26: 3E's no-unit lines); 4,976 before GH #1457 (+1,051: a Farm-level sale has no harvest unit)
    "food_acquired": 8 + 11432 + 6340,  # EHCVM + ECVMA 2011 and 2014
    "plot_inputs": 74,          # 75 before GH #865 dropped the one 9999 line
    "community_prices": 0,
}
# Per-wave sentinel counts, so a wave-script regression cannot hide inside a
# country total that happens to add up.
EXPECTED_SENTINEL_BY_WAVE = {
    "crop_production": {"2011-12": 3171, "2014-15": 871, "2018-19": 441, "2021-22": 1544},  # 2011-12 3,146 before GH #865; 3,135 / 960 before GH #1360; 3,145 before GH #1462; 373 / 991 before GH #1457
    "food_acquired": {"2011-12": 11432, "2014-15": 6340, "2018-19": 0, "2021-22": 8},
    "plot_inputs": {"2011-12": 44, "2014-15": 15, "2018-19": 2, "2021-22": 13},   # 2021-22 14 before GH #865
    "community_prices": {"2011-12": 0, "2014-15": 0, "2018-19": 0},  # 2018-19: GH #823
}


def _aws_creds_available() -> bool:
    """True iff DVC could perform an S3 pull right now.

    Delegates to the shared resolver in ``tests/conftest.py`` (exported
    ``AWS_*`` -> the user-config ``s3_creds`` -> the legacy in-tree
    ``countries/.dvc/s3_creds``).  This used to check only the in-tree
    file, which the library stopped writing in GH #1001, so a fresh
    checkout with user-config credentials silently skipped here.  Loaded by
    path because both import spellings are broken (see
    ``tests/test_tests_package_not_shadowed.py``).
    """
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_shared_conftest", Path(__file__).with_name("conftest.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(
    not (countries_root() / COUNTRY / "_" / "data_scheme.yml").exists()
    or os.environ.get("LSMS_SKIP_AUTH")
    or not _aws_creds_available(),
    reason=f"{COUNTRY} microdata unavailable (no config or no S3 credentials)",
)


# ---------------------------------------------------------------------------
# config fixtures (cheap -- no data build)
# ---------------------------------------------------------------------------

class _SchemeLoader(yaml.SafeLoader):
    """SafeLoader that handles the !make tag used in data_scheme.yml."""


_SchemeLoader.add_constructor("!make", lambda loader, node: {"__make__": True})


@pytest.fixture(scope="module")
def u_tables() -> list[str]:
    """Every Niger table whose DECLARED index carries a `u` level.

    Read from ``data_scheme.yml`` rather than hardcoded, so adding a fifth
    `u` table makes the coverage test below fail loudly instead of silently
    leaving it unswept (CLAUDE.md, "Canonical Schema": never hardcode schema
    rules in tests).
    """
    path = countries_root() / COUNTRY / "_" / "data_scheme.yml"
    with open(path, encoding="utf-8") as f:
        scheme = yaml.load(f, Loader=_SchemeLoader).get("Data Scheme", {})
    found = []
    for table, spec in scheme.items():
        if not isinstance(spec, dict):
            continue
        idx = spec.get("index")
        if isinstance(idx, str) and "u" in [
            s.strip() for s in idx.strip("()").split(",")
        ]:
            found.append(table)
    return sorted(found)


def test_u_tables_are_the_swept_set(u_tables):
    """The sweep covers every declared `u` table -- no silent new arrival."""
    assert set(u_tables) == set(U_TABLES), (
        f"{COUNTRY} declares `u` in {sorted(u_tables)}, but this module sweeps "
        f"{sorted(U_TABLES)}.  A new `u` table must be filled with the "
        f"{SENTINEL!r} sentinel and its measured counts added here."
    )


# ---------------------------------------------------------------------------
# the relabel mechanism -- no microdata needed
# ---------------------------------------------------------------------------

class TestRelabelMechanism:
    """`Manquant` -> `Unknown`, on an index level, at read time.

    These run everywhere.  They pin the mechanism that was CHOSEN over two
    alternatives that were measured and rejected (both rejections are proved
    below, so a future reader does not have to re-derive them):

    * a ``spellings:`` block on `u` in the canonical ``data_info.yml`` --
      ``diagnostics._check_declared_spellings`` reads a spellings block as a
      CLOSED vocabulary and fails every value outside it, and the `u`
      vocabulary is deliberately open (GH #223);
    * a row in the global ``categorical_mapping/u.org`` -- it cannot win,
      because ``_row_union_categorical`` keeps the COUNTRY row on a collision.
    """

    def test_country_u_table_maps_every_missing_spelling_to_unknown(self):
        """Niger's `u` table resolves each missing-unit spelling to `Unknown`."""
        from lsms_library.country import Country

        table = Country(COUNTRY).categorical_mapping["u"]
        rows = table.set_index("Original Label")["Preferred Label"]
        for spelling in ("Manquant", "manquant", "produit absent", "Produit absent"):
            assert spelling in rows.index, (
                f"{spelling!r} is no longer an Original Label in {COUNTRY}'s `u` "
                f"table; a raw missing-unit label would pass through unmapped"
            )
            assert rows[spelling] == SENTINEL, (
                f"{spelling!r} maps to {rows[spelling]!r}, not {SENTINEL!r}"
            )

    def test_no_manquant_preferred_label_survives(self):
        """The retired spelling is gone from the served vocabulary.

        ``niger.py::_COMMUNITY_MISSING_UNITS`` keys on the Preferred Label this
        table produces, so the two must move together or Niger silently stops
        dropping CS07's product-absent rows.
        """
        from lsms_library.country import Country

        table = Country(COUNTRY).categorical_mapping["u"]
        assert RETIRED not in set(table["Preferred Label"]), (
            f"{RETIRED!r} is back as a `u` Preferred Label; see the header of "
            f"{COUNTRY}/_/categorical_mapping.org"
        )

    def test_relabel_applies_to_an_index_level(self):
        """A legacy parquet holding `Manquant` on `u` is relabelled on read.

        This is the half of the mechanism that a column-only relabel would
        miss, and `u` is only ever an index level.
        """
        from lsms_library.country import Country

        idx = pd.MultiIndex.from_tuples(
            [("2011-12", "h1", "1_1", "Mil", RETIRED),
             ("2011-12", "h2", "1_1", "Mil", "Kg")],
            names=["t", "i", "plot", "crop", "u"],
        )
        df = pd.DataFrame({"Quantity": [1.0, 2.0]}, index=idx)
        out = Country(COUNTRY)._apply_categorical_mappings(df)
        served = list(out.index.get_level_values("u"))
        assert served == [SENTINEL, "Kg"], served

    def test_sentinel_is_idempotent_under_the_relabel(self):
        """`Unknown` is not an Original Label, so it passes through unchanged.

        Niger writes the sentinel at BUILD time; the read-time mapper must not
        then map it onto something else.
        """
        from lsms_library.country import Country

        idx = pd.MultiIndex.from_tuples(
            [("2011-12", "h1", "1_1", "Mil", SENTINEL)],
            names=["t", "i", "plot", "crop", "u"],
        )
        df = pd.DataFrame({"Quantity": [1.0]}, index=idx)
        out = Country(COUNTRY)._apply_categorical_mappings(df)
        assert list(out.index.get_level_values("u")) == [SENTINEL]

    def test_fill_helper_fills_column_and_index_alike(self):
        """`niger.fill_missing_u` handles both shapes and adds no rows.

        The four call sites hand it `u` as a column (the two `_finish_*`
        tails) and as an index level (the EHCVM `food_acquired` hooks).
        """
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "niger_for_test", countries_root() / COUNTRY / "_" / "niger.py")
        niger = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(niger)

        assert niger.U_NA == SENTINEL

        as_col = pd.DataFrame({"u": ["Kg", None], "Quantity": [1.0, 2.0]})
        out = niger.fill_missing_u(as_col)
        assert list(out["u"]) == ["Kg", SENTINEL]
        assert len(out) == len(as_col)

        as_idx = as_col.set_index("u")
        as_idx.index = pd.MultiIndex.from_arrays(
            [["2011-12", "2011-12"], as_col["u"]], names=["t", "u"])
        out = niger.fill_missing_u(as_idx)
        assert list(out.index.get_level_values("u")) == ["Kg", SENTINEL]
        assert len(out) == len(as_idx)

    def test_spellings_route_would_close_an_open_vocabulary(self):
        """Why `u` is NOT declared with a `spellings:` block (measured)."""
        import lsms_library.diagnostics as diag

        idx = pd.MultiIndex.from_tuples(
            [("2018-19", "h1", "1_1", "Mil", "Kg"),
             ("2018-19", "h2", "1_1", "Mil", SENTINEL)],
            names=["t", "i", "plot", "crop", "u"])
        df = pd.DataFrame({"Quantity": [1.0, 2.0]}, index=idx)
        saved = diag._DECLARED_VOCABULARIES
        try:
            probe = dict(saved)
            probe["crop_production"] = dict(saved.get("crop_production", {}))
            probe["crop_production"]["u"] = (frozenset({SENTINEL}), {RETIRED: SENTINEL})
            diag._DECLARED_VOCABULARIES = probe
            check = diag._check_declared_spellings(df, "crop_production")
        finally:
            diag._DECLARED_VOCABULARIES = saved
        assert check.status == "fail" and "Kg" in check.message, (
            "declaring `u` via `spellings:` no longer closes the vocabulary; "
            "re-run the mechanism decision in .coder/ledger/842-niger-u-unknown.md"
        )

    def test_data_info_declares_the_canonical_sentinel(self):
        """The canon is written down where the index vocabulary lives."""
        from importlib.resources import files

        text = (files("lsms_library") / "data_info.yml").read_text(encoding="utf-8")
        head = text.split("Index Info:", 1)[0]
        assert "CANONICAL MISSING-UNIT SENTINEL" in head and SENTINEL in head, (
            "data_info.yml's `Single Index` section no longer declares "
            f"{SENTINEL!r} as the canonical `u` sentinel"
        )

    def test_global_u_org_cannot_override_a_country_row(self):
        """Why the global `u.org` route was rejected (measured)."""
        from lsms_library.country import _merge_categorical_tables

        g = pd.DataFrame({"Original Label": [RETIRED], "Preferred Label": [SENTINEL]})
        c = pd.DataFrame({"Original Label": [RETIRED], "Preferred Label": [RETIRED]})
        merged = _merge_categorical_tables({"u": g}, {"u": c})["u"]
        won = merged.set_index("Original Label")["Preferred Label"][RETIRED]
        assert won == RETIRED, (
            "the country row no longer wins a `u` key collision; the global "
            "categorical_mapping/u.org route may now be viable -- see the ledger"
        )


# ---------------------------------------------------------------------------
# the built tables -- data-gated
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@needs_data
class TestNoNullUnitIsServed:
    """No Niger table serves a NaN on its `u` index level."""

    @staticmethod
    def _serve(table: str) -> pd.DataFrame:
        from lsms_library.country import Country

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return getattr(Country(COUNTRY), table)().reset_index()

    @pytest.mark.parametrize("table", U_TABLES)
    def test_no_nan_unit(self, table):
        flat = self._serve(table)
        assert "u" in flat.columns, f"{table} lost its `u` level"
        n = int(flat["u"].isna().sum())
        assert n == 0, (
            f"{COUNTRY}.{table}() serves {n} rows with a NaN `u`.  A NaN on a "
            f"declared index level is deleted by the next groupby with no "
            f"count anywhere (GH #842/#847) -- fill it with {SENTINEL!r}."
        )

    @pytest.mark.parametrize("table", U_TABLES)
    def test_retired_spelling_is_not_served(self, table):
        flat = self._serve(table)
        n = int((flat["u"].astype("string") == RETIRED).sum())
        assert n == 0, (
            f"{COUNTRY}.{table}() serves {n} rows with the retired {RETIRED!r} "
            f"unit label; {SENTINEL!r} is the canonical sentinel"
        )

    @pytest.mark.parametrize("table", U_TABLES)
    def test_sentinel_counts_are_the_measured_ones(self, table):
        flat = self._serve(table)
        if table == "food_acquired":
            ehcvm = flat[flat["t"].isin(["2018-19", "2021-22"])]
            assert len(ehcvm) == 239878
            assert ehcvm["u"].eq(SENTINEL).sum() == 8
        if table == "plot_inputs":
            _assert_plot_input_grains(flat)
            return
        if table == "community_prices":
            # #2335 added a second 2014-15 visit to the original row census.
            second = flat["t"].eq("2014-15") & flat["visit"].eq(2)
            assert len(flat) == 144490 and second.sum() == 14033
            assert flat["u"].eq(SENTINEL).sum() == 0
            assert flat.loc[second, "u"].eq(SENTINEL).sum() == 0
            flat = flat[~second]
        assert len(flat) == EXPECTED_ROWS[table], (
            f"{COUNTRY}.{table}() has {len(flat)} rows, measured "
            f"{EXPECTED_ROWS[table]}"
        )
        n = int((flat["u"].astype("string") == SENTINEL).sum())
        assert n == EXPECTED_SENTINEL[table], (
            f"{COUNTRY}.{table}() serves {n} {SENTINEL!r} rows, measured "
            f"{EXPECTED_SENTINEL[table]}"
        )

    @pytest.mark.parametrize("table", U_TABLES)
    def test_sentinel_counts_by_wave(self, table):
        """Per-wave, so one wave's regression cannot cancel another's."""
        flat = self._serve(table)
        got = (flat.assign(_s=flat["u"].astype("string") == SENTINEL)
                   .groupby("t")["_s"].sum().astype(int).to_dict())
        if table == "plot_inputs":
            _assert_plot_input_grains(flat, by_wave=True)
            return
        assert got == EXPECTED_SENTINEL_BY_WAVE[table], (
            f"{COUNTRY}.{table}() sentinel counts by wave are {got}, measured "
            f"{EXPECTED_SENTINEL_BY_WAVE[table]}"
        )


def _plot_input_source_oracle():
    # Load the test oracle by path: tests is not a stable import package here.
    # No production helper, saved output count or +1067/+12 repin supplies it.
    import importlib.util
    path = Path(__file__).with_name("test_niger_npk_grade.py")
    spec = importlib.util.spec_from_file_location("_niger_input_source_oracle", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _assert_plot_input_grains(flat, *, by_wave=False):
    # GH #1696 adds reported parcels, not an allocation of the established
    # household roster. Test each grain independently so losses cannot cancel.
    plot_id = flat["plot_id"]
    assert plot_id.notna().all(), "plot_inputs lost a household or parcel origin"
    is_farm = plot_id.eq("Farm-level")
    oracle = _plot_input_source_oracle()
    oracle._assert_plot_input_counts(
        flat.loc[is_farm], oracle._expected_plot_inputs(), by_wave=by_wave)
    _assert_plot_parcel_counts(
        flat.loc[~is_farm], _expected_plot_parcel_counts(), by_wave=by_wave)


def _expected_plot_parcel_counts(read=None):
    """Independent own-release slot count, not a production projection."""
    if read is None:
        from lsms_library.local_tools import get_dataframe

        def read(wave, name):
            path = countries_root() / COUNTRY / wave / "Data" / name
            return get_dataframe(str(path), convert_categoricals=False)

    expected = {}
    for wave, name in (("2018-19", "s16a_me_ner2018.dta"),
                       ("2021-22", "s16a_me_ner2021.dta")):
        src = read(wave, name)
        # Q22/Q27/Q30 explicit Yes and No are separate unitless observations.
        use = src[["s16aq22", "s16aq27", "s16aq30"]]
        assert (use.isna() | use.isin([1, 2])).all(axis=None), "unknown parcel use code"
        total = unknown = int(use.notna().sum().sum())
        # Q24a and the eight Q29/Q31 amounts use their own unit, not a
        # household or neighboring slot. Every nonmissing own unit on
        # these cards is named. An orphan unit does not create a row.
        slots = [("s16aq24a", "s16aq24b")]
        slots += [(f"s16aq{q}{p}1", f"s16aq{q}{p}2") for q in (29, 31) for p in "abcd"]
        for amount, unit in slots:
            observed = src[amount].notna()
            if wave == "2021-22" and amount == "s16aq24a":
                observed &= ~src[amount].eq(98).fillna(False)  # own corralling code
            total += int(observed.sum())  # recorded zero is observed
            unknown += int((observed & src[unit].isna()).sum())
        expected[wave] = (total, unknown)
    return expected


def _assert_plot_parcel_counts(parcel, expected, *, by_wave=False):
    def counts(rows):
        return len(rows), int(rows["u"].eq(SENTINEL).sum())

    if by_wave:
        got = {wave: counts(rows) for wave, rows in parcel.groupby("t")}
        assert got == expected, f"{COUNTRY} parcel rows and Unknown units by wave"
    else:
        assert counts(parcel) == tuple(map(sum, zip(*expected.values()))), (
            f"{COUNTRY} parcel rows and Unknown units")


def test_plot_parcel_count_oracle_uses_own_slots_and_wave_specific_unknown():
    calls = []

    def read(wave, name):
        calls.append((wave, name))
        src = pd.DataFrame({
            "s16aq22": [1., 2., None], "s16aq27": [None, None, None],
            "s16aq30": [None, 1., None], "s16aq24a": [98., 0., None],
            "s16aq24b": [None, 1., 1.],
        })
        for q in (29, 31):
            for p in "abcd":
                src[f"s16aq{q}{p}1"] = [None, None, None]
                src[f"s16aq{q}{p}2"] = [None, None, None]
        src["s16aq29b1"] = [0., None, 4.]
        src["s16aq29b2"] = [None, None, 1.]
        src["s16aq31d1"] = [98., None, None]  # never the Q24a code
        src["s16aq31d2"] = [1., None, None]
        return src

    assert _expected_plot_parcel_counts(read) == {"2018-19": (8, 5), "2021-22": (7, 4)}
    assert calls == [("2018-19", "s16a_me_ner2018.dta"), ("2021-22", "s16a_me_ner2021.dta")]


@pytest.mark.parametrize("mutation", [None, "drop-row", "lost-unknown", "wrong-wave"])
def test_plot_parcel_count_assertions_enforce_totals_and_each_wave(mutation):
    parcel = pd.DataFrame({
        "t": ["2018-19", "2018-19", "2021-22"],
        "u": ["Unknown", "Kg", "Unknown"],
    })
    expected = {"2018-19": (2, 1), "2021-22": (1, 1)}
    if mutation is None:
        for by_wave in (False, True):
            _assert_plot_parcel_counts(parcel, expected, by_wave=by_wave)
        return
    if mutation == "drop-row":
        parcel = parcel.iloc[[0, 2]]
    elif mutation == "lost-unknown":
        parcel.loc[0, "u"] = "Kg"
    else:
        parcel.loc[0, "t"] = "2021-22"
    with pytest.raises(AssertionError, match="parcel rows and Unknown units"):
        _assert_plot_parcel_counts(parcel, expected, by_wave=mutation == "wrong-wave")
