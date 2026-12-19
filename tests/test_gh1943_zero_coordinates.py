"""An exact ``(0, 0)`` coordinate pair is missing, in every country (GH #1943).

Ruling (@ligon, 2026-12-10): where ``Latitude == 0`` AND ``Longitude == 0``,
both coordinates are served NA.  A lone zero is never touched ("Ghana sits on
the prime meridian and the equator crosses Uganda").  The rule is read-path
(``Country._finalize_result`` -> ``lsms_library.coordinates``): the cached
parquet and the Wave API keep the released pair, no cache hash depends on it,
and it never warns.  It discloses through ``attrs['coordinates_withheld']``
(carried by ``Feature()``) and ``coordinates.zero_pair_reports()``.

Two tiers:

* synthetic and config-only (always run): the rule, the disclosure, the
  ``_finalize_result`` wiring cold and warm, the ``Feature()`` carrier and the
  fingerprint exclusion;
* ``requires_s3`` (``TestMalawiOracle``): Malawi 2019-20, the one instance in
  the corpus -- the 9 IHS5 EAs whose released fix is ``(0, 0)`` go NA and the
  rest of the frame is identical to a build with the rule bypassed.

As in ``tests/test_gh1260_malawi_panel_geo.py``, the data-gated tests assert on
scalar locals only: no EA code, household id or coordinate reaches a failure
message.
"""
import importlib.util
import pathlib
import sys
import warnings
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library  # noqa: F401  (binds the submodules below)
from lsms_library.local_tools import get_dataframe, to_parquet

K = sys.modules["lsms_library.coordinates"]
F = sys.modules["lsms_library.feature"]
CTRY = sys.modules["lsms_library.country"]
LAT, LON = K.COORDINATE_COLUMNS


def _tests_conftest():
    """``tests/conftest.py``, loaded by path (the root conftest shadows it)."""
    path = pathlib.Path(__file__).with_name("conftest.py")
    spec = importlib.util.spec_from_file_location("lsms_tests_conftest_1943", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


requires_s3 = _tests_conftest().requires_s3


@pytest.fixture(autouse=True)
def _empty_ledger():
    K._clear_zero_pair_reports()
    yield
    K._clear_zero_pair_reports()


def _frame(dtype="Float64"):
    """Six clusters over two waves: a pair, two lone zeros, two half-missing
    rows with a zero, and an ordinary fix."""
    idx = pd.MultiIndex.from_tuples(
        [("w1", "a"), ("w1", "b"), ("w1", "c"), ("w2", "d"), ("w2", "e"),
         ("w2", "f"), ("w2", "g")], names=["t", "v"])
    lat = [0.0, 0.0, -13.5, None, 0.0, 1.25, 0.0]
    lon = [0.0, 33.0, 0.0, 0.0, None, 2.5, 0.0]
    df = pd.DataFrame({
        "Region": pd.Series(list("RRRSSSS"), index=idx, dtype="string"),
        LAT: pd.Series(lat, index=idx, dtype=dtype),
        LON: pd.Series(lon, index=idx, dtype=dtype),
    }, index=idx)
    df.attrs["id_converted"] = True
    return df


PAIRS = [("w1", "a"), ("w2", "g")]
EXPECTED_RECORD = {"table": "cluster_features", "columns": [LAT, LON],
                   "rows": 2, "waves": {"w1": 1, "w2": 1}}


# ---------------------------------------------------------------------------
# the rule
# ---------------------------------------------------------------------------

class TestRule:

    @pytest.mark.parametrize("dtype", ["Float64", "float64"])
    def test_exact_pair_is_served_na_in_both_columns(self, dtype):
        df = _frame(dtype)
        out = K.withhold_zero_pairs(df, country="Fixtureland",
                                    table="cluster_features")
        for key in PAIRS:
            assert pd.isna(out.loc[key, LAT]) and pd.isna(out.loc[key, LON])
        assert out[LAT].dtype == df[LAT].dtype
        assert out[LON].dtype == df[LON].dtype

    def test_lone_zero_is_kept(self):
        out = K.withhold_zero_pairs(_frame(), country="Fixtureland",
                                    table="cluster_features")
        assert out.loc[("w1", "b"), LAT] == 0.0       # equator, real
        assert out.loc[("w1", "b"), LON] == 33.0
        assert out.loc[("w1", "c"), LAT] == -13.5
        assert out.loc[("w1", "c"), LON] == 0.0       # prime meridian, real

    def test_a_zero_beside_na_is_not_a_pair(self):
        out = K.withhold_zero_pairs(_frame(), country="Fixtureland",
                                    table="cluster_features")
        assert pd.isna(out.loc[("w2", "d"), LAT])
        assert out.loc[("w2", "d"), LON] == 0.0
        assert out.loc[("w2", "e"), LAT] == 0.0
        assert pd.isna(out.loc[("w2", "e"), LON])

    def test_every_other_cell_row_and_order_is_unchanged(self):
        df = _frame()
        out = K.withhold_zero_pairs(df, country="Fixtureland",
                                    table="cluster_features")
        assert out.index.equals(df.index)
        assert list(out.columns) == list(df.columns)
        pd.testing.assert_series_equal(out["Region"], df["Region"])
        keep = ~df.index.isin(PAIRS)
        pd.testing.assert_frame_equal(out[keep], df[keep], check_exact=True)
        # the input itself is not mutated
        assert df.loc[("w1", "a"), LAT] == 0.0

    def test_nothing_to_withhold_returns_the_input_and_records_nothing(self):
        df = _frame().drop(PAIRS)
        out = K.withhold_zero_pairs(df, country="Fixtureland",
                                    table="cluster_features")
        assert out is df
        assert K.ATTRS_KEY not in out.attrs
        assert K.zero_pair_reports() == []

    @pytest.mark.parametrize("drop", [LAT, LON])
    def test_a_frame_without_both_columns_is_untouched(self, drop):
        df = _frame().drop(columns=drop)
        assert K.withhold_zero_pairs(df, country="X", table="t") is df

    def test_non_frames_pass_through(self):
        payload = {"a": 1}
        assert K.withhold_zero_pairs(payload, country="X", table="t") is payload

    def test_object_columns_are_compared_numerically(self):
        df = pd.DataFrame({LAT: pd.Series([0, "0.0", "missing", 5.0], dtype=object),
                           LON: pd.Series([0.0, 0, 0, 0], dtype=object)})
        mask = K.zero_pair_mask(df)
        assert mask.tolist() == [True, True, False, False]


# ---------------------------------------------------------------------------
# the disclosure
# ---------------------------------------------------------------------------

class TestDisclosure:

    def test_attrs_record_counts_per_wave_and_keeps_other_attrs(self):
        out = K.withhold_zero_pairs(_frame(), country="Fixtureland",
                                    table="cluster_features")
        assert out.attrs[K.ATTRS_KEY] == {"Fixtureland": EXPECTED_RECORD}
        assert out.attrs["id_converted"] is True

    def test_ledger_accessor_is_filtered_and_deduplicated(self):
        for _ in range(3):
            K.withhold_zero_pairs(_frame(), country="Fixtureland",
                                  table="cluster_features")
        K.withhold_zero_pairs(_frame(), country="Otherland", table="plot_features")
        reports = K.zero_pair_reports(country="Fixtureland")
        assert reports == [{"country": "Fixtureland", **EXPECTED_RECORD}]
        assert len(K.zero_pair_reports()) == 2
        assert len(K.zero_pair_reports(table="plot_features")) == 1
        assert K.zero_pair_reports(country="Nowhere") == []

    def test_wave_from_a_t_column_and_without_any_t(self):
        flat = _frame().reset_index()
        out = K.withhold_zero_pairs(flat, country="X", table="plot_features")
        assert out.attrs[K.ATTRS_KEY]["X"]["waves"] == {"w1": 1, "w2": 1}
        bare = flat.drop(columns="t")
        out = K.withhold_zero_pairs(bare, country="X", table="plot_features")
        assert out.attrs[K.ATTRS_KEY]["X"]["waves"] == {K.NO_WAVE: 2}

    def test_the_rule_does_not_warn(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            K.withhold_zero_pairs(_frame(), country="Fixtureland",
                                  table="cluster_features")

    def test_merge_attrs_accepts_frames_and_mappings(self):
        a = K.withhold_zero_pairs(_frame(), country="A", table="cluster_features")
        b = {K.ATTRS_KEY: {"B": {"rows": 1}}}
        assert K.merge_attrs([a, b, {}, pd.DataFrame()]) == {
            "A": EXPECTED_RECORD, "B": {"rows": 1}}


# ---------------------------------------------------------------------------
# the wiring: Country._finalize_result, cold and warm
# ---------------------------------------------------------------------------

def _fake_country():
    """The real ``_finalize_result`` bound onto a stand-in (the scaffold of
    ``tests/test_1234_map_index_unit_sentinel.py``)."""
    fake = SimpleNamespace(name="Fixtureland", categorical_mapping={})
    fake._apply_categorical_mappings = (
        CTRY.Country._apply_categorical_mappings.__get__(fake))
    fake._augment_index_from_related_tables = lambda df, scheme_entry, wave: df
    fake.data_scheme = []
    fake._updated_ids_cache = None
    fake._unit_kg_factors = lambda: {}
    fake._finalize_result = CTRY.Country._finalize_result.__get__(fake)
    return fake


_SCHEME = {"index": "(t, v)", "Region": "str", LAT: "float", LON: "float"}


class TestFinalizeWiring:

    def test_finalize_serves_the_pair_na_cold_and_warm(self, tmp_path):
        fake = _fake_country()
        cold = fake._finalize_result(_frame(), _SCHEME, "cluster_features")

        path = tmp_path / "cluster_features.parquet"
        to_parquet(_frame(), path, absolute_path=True)
        cached = get_dataframe(path)
        n_cached = int(((cached[LAT] == 0) & (cached[LON] == 0)).sum())
        assert n_cached == 2, "the cached parquet must keep the released pair"
        warm = fake._finalize_result(cached, _SCHEME, "cluster_features")

        for leg, served in (("cold", cold), ("warm", warm)):
            assert len(served) == 7, leg                 # no row deleted
            n_zero = int(((served[LAT] == 0) & (served[LON] == 0)).sum())
            assert n_zero == 0, leg
            for key in PAIRS:
                assert pd.isna(served.loc[key, LAT]), leg
                assert pd.isna(served.loc[key, LON]), leg
            assert served.loc[("w1", "c"), LON] == 0.0, leg
            assert served.attrs[K.ATTRS_KEY] == {"Fixtureland": EXPECTED_RECORD}, leg

    def test_a_frame_whose_only_values_are_the_pair_keeps_its_rows(self):
        """The rule runs after ``dropna(how='all')``: a row that becomes all-NA
        through it is served, not deleted."""
        idx = pd.MultiIndex.from_tuples([("w1", "a"), ("w1", "b")], names=["t", "v"])
        df = pd.DataFrame({LAT: [0.0, 1.0], LON: [0.0, 2.0]}, index=idx)
        out = _fake_country()._finalize_result(
            df, {"index": "(t, v)", LAT: "float", LON: "float"}, "cluster_features")
        assert len(out) == 2
        assert out.loc[("w1", "a")].isna().all()

    def test_the_call_site_follows_dropna_and_precedes_the_audits(self):
        import inspect
        src = inspect.getsource(CTRY.Country._finalize_result)
        call = src.index("withhold_zero_pairs(")
        assert src.index("df = df.dropna(how='all')") < call
        assert call < src.index("check_declared_columns(")


# ---------------------------------------------------------------------------
# Feature() keeps the record
# ---------------------------------------------------------------------------

class _FakeCountry:
    _WAVE = {"Malawi": "2019-20", "Togo": "2018"}

    def __init__(self, name):
        self.name = name

    def cluster_features(self, **kwargs):
        t = self._WAVE[self.name]
        idx = pd.MultiIndex.from_tuples([(t, "1"), (t, "2")], names=["t", "v"])
        df = pd.DataFrame({"Region": ["R", "R"], LAT: [0.0, -13.0],
                           LON: [0.0, 33.0]}, index=idx)
        return K.withhold_zero_pairs(df, country=self.name, table="cluster_features")


class TestFeatureCarrier:

    def test_the_carrier_is_registered_and_uses_this_modules_merge(self):
        carriers = {c.name: c for c in F._ATTRS_CARRIERS}
        carrier = carriers["coordinates_withheld"]
        assert carrier.keys == (K.ATTRS_KEY,)
        assert K.ATTRS_KEY in F._CARRIED_ATTRS_KEYS
        closed_over = {c.cell_contents for c in carrier.attach.__closure__}
        assert K.merge_attrs in closed_over

    def test_the_record_survives_cross_country_assembly(self, monkeypatch):
        import lsms_library as ll
        monkeypatch.setattr(ll, "Country", lambda name, **kw: _FakeCountry(name))
        f = F.Feature("cluster_features")
        object.__setattr__(f, "_countries", ["Malawi", "Togo"])
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            out = f(["Malawi", "Togo"])
        assert len(out) == 4
        record = out.attrs.get(K.ATTRS_KEY)
        assert set(record) == {"Malawi", "Togo"}
        assert record["Malawi"]["waves"] == {"2019-20": 1}
        assert int(out[LAT].isna().sum()) == 2


# ---------------------------------------------------------------------------
# no cache hash depends on the rule
# ---------------------------------------------------------------------------

def test_the_rule_is_not_folded_into_any_build_fingerprint():
    """A read-path rewrite: no build closure may reach ``lsms_library.coordinates``
    (the measured stash-probe moved 0 of 559 ``_table_cache_hash``, 0 of 2,345
    ``Wave._input_hash`` and 0 of 45 ``build_transforms_fingerprint``)."""
    R = sys.modules["lsms_library._build_registry"]
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    leaked = [p.split("=")[0] for p in parts if "lsms_library.coordinates." in p]
    assert not leaked, leaked
    for name in ("withhold_zero_pairs", "zero_pair_mask", "_wave_counts",
                 "_record", "zero_pair_reports", "merge_attrs"):
        assert f"lsms_library.coordinates.{name}" in R._EXCLUDED_CALLABLES, name
    assert "lsms_library.country.Country._finalize_result" in R._EXCLUDED_CALLABLES
    assert "_ZERO_PAIR_LEDGER" in R._EXCLUDED_CONSTANTS


# ---------------------------------------------------------------------------
# the instance: Malawi 2019-20
# ---------------------------------------------------------------------------

WAVE = "2019-20"
XS_GEO = "Cross_Sectional/householdgeovariables_ihs5.dta"
# IHS5 cross-section EAs are served as `cs-19-<ea_id>` (GH #1136).
XS_EA_PREFIX = "cs-19-"
N_ZERO_EAS = 9          # 144 of 11,434 IHS5 households, 16 per EA


def _source_zero_eas():
    from lsms_library.paths import countries_root
    try:
        geo = get_dataframe(str(countries_root() / "Malawi" / WAVE / "Data" / XS_GEO))
    except FileNotFoundError as exc:  # pragma: no cover
        pytest.skip(f"Malawi/{WAVE} {XS_GEO} unavailable: {exc}")
    lat = pd.to_numeric(geo["ea_lat_mod"], errors="coerce")
    lon = pd.to_numeric(geo["ea_lon_mod"], errors="coerce")
    zero = (lat == 0) & (lon == 0)
    lone = int((((lat == 0) ^ (lon == 0)) & lat.notna() & lon.notna()).sum())
    # Is every EA all-zero or none-zero?  (Then withholding after the
    # household -> cluster collapse loses nothing the build could keep.)
    per_ea = pd.DataFrame({"v": geo["ea_id"].astype(str), "z": zero}).groupby("v")["z"]
    mixed = int((per_ea.any() & ~per_ea.all()).sum())
    return set(geo.loc[zero, "ea_id"].astype(str)), int(zero.sum()), lone, mixed


def _served(bypass, monkeypatch):
    import lsms_library as ll
    if bypass:
        monkeypatch.setattr(CTRY, "withhold_zero_pairs", lambda df, **kw: df)
    try:
        cf = ll.Country("Malawi").cluster_features(waves=[WAVE])
    finally:
        monkeypatch.undo()
    x = cf.xs(WAVE, level="t")
    x.index = x.index.astype(str)
    return cf, x


@requires_s3
class TestMalawiOracle:

    def test_source_has_nine_all_zero_eas_and_no_lone_zero(self):
        eas, n_hh, lone, mixed = _source_zero_eas()
        n_eas = len(eas)
        assert n_eas == N_ZERO_EAS, f"{n_eas} EAs carry (0, 0), expected {N_ZERO_EAS}"
        assert n_hh == 144, f"{n_hh} households carry (0, 0), expected 144"
        assert lone == 0, f"{lone} lone zeros"
        assert mixed == 0, f"{mixed} EAs mix (0, 0) and located households"

    def test_the_nine_go_na_and_everything_else_is_identical(self, monkeypatch):
        eas, *_ = _source_zero_eas()
        # The source is IHS5's cross-section geovariables, so its EAs are served
        # under the households' `cs-19-` prefix (GH #1136, `v` follows `i`).
        eas = {XS_EA_PREFIX + e for e in eas}
        raw_cf, raw = _served(True, monkeypatch)
        cf, served = _served(False, monkeypatch)

        n_raw_zero = int(((raw[LAT] == 0) & (raw[LON] == 0)).sum())
        assert n_raw_zero == N_ZERO_EAS, f"bypass serves {n_raw_zero} (0, 0) clusters"
        raw_zero = set(raw.index[(raw[LAT] == 0) & (raw[LON] == 0)])
        same_eas = raw_zero == eas
        assert same_eas, "the served (0, 0) clusters are not the source's (0, 0) EAs"

        bare = served[LAT].isna() & served[LON].isna()
        n_bare, n_zero = int(bare.sum()), int(((served[LAT] == 0) & (served[LON] == 0)).sum())
        assert n_zero == 0, f"{n_zero} clusters still served at (0, 0)"
        assert n_bare == N_ZERO_EAS, f"{n_bare} clusters bare, expected {N_ZERO_EAS}"
        same_bare = set(served.index[bare]) == eas
        assert same_bare, "the bare clusters are not the source's (0, 0) EAs"

        expected = raw_cf.copy()
        mask = ((expected[LAT] == 0) & (expected[LON] == 0)).to_numpy()
        for col in (LAT, LON):
            expected[col] = expected[col].where(~mask)
        expected.attrs, got = {}, cf.copy()
        got.attrs = {}
        try:
            pd.testing.assert_frame_equal(got, expected, check_exact=True)
            equal = True
        except AssertionError:
            equal = False
        assert equal, "the served frame differs from the bypass beyond the 9 pairs"

        record = cf.attrs.get(K.ATTRS_KEY)
        assert record == {"Malawi": {"table": "cluster_features", "columns": [LAT, LON],
                                     "rows": N_ZERO_EAS, "waves": {WAVE: N_ZERO_EAS}}}
        n_reports = len(K.zero_pair_reports(country="Malawi", table="cluster_features"))
        assert n_reports == 1

    def test_feature_keeps_the_record(self):
        import lsms_library as ll
        out = ll.Feature("cluster_features")(["Malawi"])
        rows = out.attrs.get(K.ATTRS_KEY, {}).get("Malawi", {}).get("rows")
        assert rows == N_ZERO_EAS

    def test_the_wave_api_still_serves_the_released_pair(self):
        """A documented limit, like kinship: ``Country[wave].<table>()`` is not
        finalized."""
        import lsms_library as ll
        w = ll.Country("Malawi")[WAVE].cluster_features()
        n_zero = int(((w[LAT] == 0) & (w[LON] == 0)).sum())
        assert n_zero == N_ZERO_EAS
