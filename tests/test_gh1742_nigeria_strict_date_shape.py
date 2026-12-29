"""Narrow W5 Date selection needs a proved shape and no competing values."""

import pandas as pd
import pytest

from lsms_library import country as C, local_tools as L


PP, PH, W3 = '2023Q3', '2024Q1', '2015Q3'


def _frame(visits, provenance):
    keys = pd.MultiIndex.from_arrays([visits, ['i1'] * len(visits)], names=['t', 'i'])
    result = pd.DataFrame({
        'int_t': pd.to_datetime(['2023-11-05 23:59:59'] * len(visits)),
        'InterviewResult': pd.array([pd.NA] * len(visits), dtype='string'),
        'Derivation': pd.array(provenance, dtype='string'),
    }, index=keys)
    result.attrs['date_owner'] = 'W5 cover'
    return result


@pytest.mark.parametrize('visits', [(PP,), (PH,), (PP, PH)])
def test_w5_projection_keeps_own_all_null_field(visits):
    combined = _frame(visits, [pd.NA] * len(visits))
    actual = C._nigeria_w5_select_date_columns(combined, visits)
    pd.testing.assert_frame_equal(actual, combined[['int_t', 'InterviewResult']])
    assert actual.attrs == combined.attrs
    assert list(combined.columns) == ['int_t', 'InterviewResult', 'Derivation']


@pytest.mark.parametrize('got,wanted,provenance', [
    ((PP,), (PP,), ('recorded',)),
    ((PP, W3), (PP, W3), (pd.NA, 'W3 date-day-imputed')),
    ((PP,), (PP, PH), (pd.NA,)),
])
def test_w5_projection_declines_conflicting_shape(got, wanted, provenance):
    result = _frame(got, provenance)
    assert C._nigeria_w5_select_date_columns(result, wanted) is result


def test_strict_shape_receipt_is_explicit_and_generation_bound(tmp_path):
    path = tmp_path / 'interview_date.parquet'
    frame = _frame([PP, PH], [pd.NA, pd.NA])
    one, two = 'a' * 64, 'b' * 64
    key = L._NIGERIA_W5_DATE_COLUMNS_KEY
    L.to_parquet(frame, path, absolute_path=True)
    assert L.stamp_parquet_hash(path, one, cache_waves=[PP, PH], make_inputs={})

    def read_receipt():
        with path.open('rb') as stream:
            return L._CountryCacheFooter(stream).metadata.get(key)

    assert read_receipt() is None
    assert L.stamp_parquet_hash(
        path, one, _nigeria_w5_date_columns=C._nigeria_w5_date_shape_stamp(one))
    assert read_receipt() == C._nigeria_w5_date_shape_stamp(one)
    # A generic no-op leaves the original proof on the same artifact.
    assert L.stamp_parquet_hash(path, one)
    assert read_receipt() == C._nigeria_w5_date_shape_stamp(one)
    # An actual rewrite without proof cannot transfer it, even if the
    # generation is unchanged.
    assert L.stamp_parquet_hash(path, one, make_inputs={'sources': {}})
    assert read_receipt() is None
    assert L.stamp_parquet_hash(
        path, one, _nigeria_w5_date_columns=C._nigeria_w5_date_shape_stamp(one))
    assert L.stamp_parquet_hash(path, two)
    assert read_receipt() is None

def test_stock_w5_date_owner_tracks_the_reviewed_makefile(tmp_path, monkeypatch):
    """An unrelated recipe addition must not silently retire W5 date evidence."""
    import shutil
    import sys
    from pathlib import Path
    from types import SimpleNamespace

    for name in ("MAKEFLAGS", "MAKEFILES", "MFLAGS", "GNUMAKEFLAGS"):
        monkeypatch.delenv(name, raising=False)
    source = Path(__file__).resolve().parents[1] / "lsms_library/countries/Nigeria"
    for path in ("_/Makefile", "_/interview_date.py", "2023-24/_/interview_date.py"):
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / path, tmp_path / path)
    country = SimpleNamespace(name="Nigeria", file_path=tmp_path)
    ownership = {C._NIGERIA_W5_DATE_PATH: ([PP, PH], False)}
    monkeypatch.setattr(C.shutil, "which", lambda command, path: sys.executable)
    assert C._nigeria_w5_date_shape_owner(country, ownership)
    with (tmp_path / "_/Makefile").open("a") as f:
        f.write("\nextra-rule:\n\t@:\n")
    assert not C._nigeria_w5_date_shape_owner(country, ownership)


def test_w5_date_owner_moves_only_nigeria_interview_date(monkeypatch):
    """GH #2037: the owner's literals version its own key, not every table.

    Through ``Country._aggregate_wave_data`` the owner's Makefile digest was in
    every table's build fingerprint, so a Nigeria recipe edit that renewed it
    moved every country.  It is excluded from that closure and folded
    explicitly into ``Country._table_cache_hash`` for Nigeria/interview_date.
    """
    from lsms_library import _build_registry as R

    owner = C._nigeria_w5_date_shape_owner
    name = f"{owner.__module__}.{owner.__qualname__}"
    parts = R._closure_parts(C.Country._aggregate_wave_data, set())
    assert name in R._EXCLUDED_CALLABLES
    assert name not in {part.split("=", 1)[0] for part in parts}
    nigeria = C.Country("Nigeria", preload_panel_ids=False)
    niger = C.Country("Niger", preload_panel_ids=False)
    keys = {
        "date": lambda: nigeria._table_cache_hash("interview_date", nigeria.waves),
        "date-w5": lambda: nigeria._table_cache_hash("interview_date", [PP]),
        "nigeria-sample": lambda: nigeria._table_cache_hash("sample", nigeria.waves),
        "nigeria-wave": lambda: nigeria[PH]._input_hash("interview_date"),
        "niger-sample": lambda: niger._table_cache_hash("sample", niger.waves),
        "btf-date": lambda: R.build_transforms_fingerprint("interview_date"),
        "btf-all": R.build_transforms_fingerprint,
    }
    try:
        R.clear_caches()
        initial = {key: digest() for key, digest in keys.items()}
        original_norm = R._norm
        with monkeypatch.context() as patch:
            # Stands for a renewed Makefile digest literal in the owner.
            patch.setattr(R, "_norm", lambda fn: original_norm(fn) +
                          ("#renewed-make-digest" if fn is owner else ""))
            R.build_transforms_fingerprint.cache_clear()
            R.explicit_build_dependency_fingerprint.cache_clear()
            changed = {key for key, digest in keys.items() if digest() != initial[key]}
        assert all(initial.values())
        assert changed == {"date", "date-w5"}
    finally:
        R.clear_caches()


@pytest.mark.parametrize("change", ["wave-producer", "country-producer", "wave-makefile",
                                    "makeflags", "makefiles", "symlinked-producer",
                                    "other-python", "ownership"])
def test_w5_date_owner_still_declines_changed_controls(tmp_path, monkeypatch, change):
    """GH #2037 moved where the owner is hashed, not what it accepts."""
    import shutil
    import sys
    from pathlib import Path
    from types import SimpleNamespace

    for name in ("MAKEFLAGS", "MAKEFILES", "MFLAGS", "GNUMAKEFLAGS"):
        monkeypatch.delenv(name, raising=False)
    source = Path(__file__).resolve().parents[1] / "lsms_library/countries/Nigeria"
    for path in ("_/Makefile", "_/interview_date.py", "2023-24/_/interview_date.py"):
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / path, tmp_path / path)
    country = SimpleNamespace(name="Nigeria", file_path=tmp_path)
    ownership = {C._NIGERIA_W5_DATE_PATH: ([PP, PH], False)}
    monkeypatch.setattr(C.shutil, "which", lambda command, path: sys.executable)
    assert C._nigeria_w5_date_shape_owner(country, ownership)
    if change == "wave-producer":
        with (tmp_path / "2023-24/_/interview_date.py").open("a") as f:
            f.write("\n# changed producer\n")
    elif change == "country-producer":
        with (tmp_path / "_/interview_date.py").open("a") as f:
            f.write("\n# changed compiler\n")
    elif change == "wave-makefile":
        (tmp_path / "2023-24/_/Makefile").write_text("all:\n\t@:\n")
    elif change == "makeflags":
        monkeypatch.setenv("MAKEFLAGS", "-k")
    elif change == "makefiles":
        monkeypatch.setenv("MAKEFILES", str(tmp_path / "extra.mk"))
    elif change == "symlinked-producer":
        script = tmp_path / "2023-24/_/interview_date.py"
        real = tmp_path / "real_interview_date.py"
        shutil.move(script, real)
        script.symlink_to(real)
    elif change == "other-python":
        monkeypatch.setattr(C.shutil, "which", lambda command, path: "/usr/bin/true")
    else:
        ownership = {C._NIGERIA_W5_DATE_PATH: ([PP], False)}
    assert not C._nigeria_w5_date_shape_owner(country, ownership)
