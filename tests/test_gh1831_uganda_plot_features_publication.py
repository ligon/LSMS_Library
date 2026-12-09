"""Generated Uganda parcel rows through actual ordinary publisher enrollment."""

from contextvars import Context
from datetime import datetime
import hashlib
from io import BytesIO
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import Country, country, local_tools
from lsms_library.paths import countries_root, data_root
from tests.test_gh1196_parquet_index_policy import _exact
from tests.test_gh1288_uganda_2015_plot_features_named_source import (
    CANONICAL, PARISH, TABLE, VISITS, WAVE, checks, configure, held_sample,
)
from tests.test_gh1288_uganda_seven_plot_wave_sources import IDS, ROLES

EARLY = VISITS[0]
WIDE = [EARLY, WAVE]


@pytest.mark.skipif(sys.platform != "linux" or shutil.which("make") is None,
                    reason="the stock owned ordinary path requires GNU Make on Linux")
def test_uganda_late_plot_subset_preserves_owned_wider_country_file(tmp_path):
    # The canonical reader binds countries_root and its L1 at import. Starting
    # an ordinary subprocess makes both sides use the same generated inputs,
    # without changing those globals or instrumenting the reader.
    checkout = Path(country.__file__).resolve().parent.parent
    env = {
        **os.environ, "LSMS_COUNTRIES_ROOT": str(tmp_path / "countries"),
        "LSMS_DATA_DIR": str(tmp_path / "managed"), "LSMS_SKIP_AUTH": "1",
        "LSMS_OFFLINE": "1", "LSMS_BUILD_WORKERS": "1", "LSMS_MAKE_JOBS": "1",
        "LSMS_BUILD_BACKEND": "dvc",
        "PYTHONPATH": os.pathsep.join(filter(None, (str(checkout), os.getenv("PYTHONPATH")))),
    }
    for name in ("LSMS_NO_CACHE", "LSMS_ALLOW_INTREE_SOURCES", "MAKEFILES",
                 "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS",
                 "_LSMS_WAVE_RESULT", "_LSMS_WAVE_RESULT_PARENT"):
        env.pop(name, None)
    subprocess.run([sys.executable, "-B", __file__, str(tmp_path)],
                   cwd=checkout, env=env, check=True, timeout=95)


def _actor(tmp_path, monkeypatch):
    config, payloads = configure(tmp_path)
    (config.parent / ".dvc").rename(tmp_path / "held-repo")
    for role, (hhid, parcel, gps, reported) in zip("AB", ROLES[EARLY]):
        path = config / EARLY / "Data" / f"AGSEC2{role}.dta"
        fake = BytesIO()
        pd.DataFrame({hhid: [IDS[EARLY]], parcel: [1], gps: [2. if role == "A" else float("nan")],
                      reported: [1.5 if role == "A" else 3.]}).to_stata(
            fake, version=118, write_index=False, time_stamp=datetime(2000, 1, 1))
        payload = fake.getvalue()
        digest = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        payloads[digest] = payload
        path.parent.mkdir(exist_ok=True)
        path.with_suffix(".dta.dvc").write_text(f"outs:\n- md5: {digest}\n  path: {path.name}\n")

    root = tmp_path / "managed"
    for digest, payload in payloads.items():
        address = root / "dvc-cache" / digest[:2] / digest[2:]
        address.parent.mkdir(parents=True, exist_ok=True)
        address.write_bytes(payload)
    assert Path(country.__file__).resolve().parent.parent == Path.cwd()
    assert countries_root() == config.parent and local_tools._COUNTRIES_DIR == config.parent
    assert data_root() == root and local_tools._DVC_CACHE_DIR == root / "dvc-cache"
    admitted = [
        local_tools._dvc_cache_path(sidecar.with_suffix(""), _require_md5=True)
        for sidecar in config.rglob("*.dvc")
    ]
    assert len(admitted) == 6 and set(admitted) == set((root / "dvc-cache").glob("*/*"))

    def receipt(target):
        return (local_tools.read_parquet_cache_hash(target),
                local_tools.read_parquet_cache_waves(target), target.stat().st_ino,
                target.stat().st_mtime_ns, target.read_bytes())

    try:
        def fresh():
            return Country("Uganda", preload_panel_ids=False)

        seed = fresh()
        assert seed.waves == list(VISITS) and seed.file_path == config
        assert not seed._resolve_materialize_stages(TABLE, WIDE)
        # The fixture builds 2015-16 Sample's two covers. Its other Wave
        # labels are explicit generated Sample companions, not a data claim.
        sample = root / "Uganda/var/sample.parquet"
        target = root / f"Uganda/var/{TABLE}.parquet"
        held_sample(seed, sample, seed._table_cache_hash("sample", list(VISITS)))
        companion = receipt(sample)

        narrow, wide = fresh(), fresh()
        key = narrow._table_cache_hash(TABLE, [WAVE])
        assert key and key == wide._table_cache_hash(TABLE, WIDE)
        writes, descriptors, makes = [], [], []
        incumbent = wide_value = None
        write, consume, run_make = country.to_parquet, country._OwnedWaveScope.consumed, country._build_wave_script_target

        def read_retained(scope, wave, table, retained, opened):
            proof = consume(scope, wave, table, retained, opened)
            if proof is not None and table == TABLE:
                descriptors.append((proof.folder, proof.opening_key))
            return proof

        def observe_make(directory, wanted, **kwargs):
            if wanted.name == f"{TABLE}.parquet":
                makes.append(wanted.as_posix())
            return run_make(directory, wanted, **kwargs)

        def submit(frame, output, *args, **kwargs):
            nonlocal incumbent, wide_value
            if Path(output) == target:
                coverage = kwargs["cache_waves"]
                writes.append((kwargs["cache_hash"], coverage, bool(kwargs.get("_publish_prepared_country"))))
                if coverage == [WAVE]:
                    assert not target.exists()
                    wide_value = Context().run(wide.plot_features, waves=WIDE)
                    incumbent = receipt(target)
                    assert incumbent[:2] == (key, WIDE)
            return write(frame, output, *args, **kwargs)

        monkeypatch.setattr(country._OwnedWaveScope, "consumed", read_retained)
        monkeypatch.setattr(country, "_build_wave_script_target", observe_make)
        monkeypatch.setattr(country, "to_parquet", submit)
        late = narrow.plot_features(waves=[WAVE])
        checks(late, public=True)
        expected = [(IDS[EARLY], EARLY, f"invented-parish-{EARLY}", "1_A"),
                    (IDS[EARLY], EARLY, f"invented-parish-{EARLY}", "1_B"),
                    (CANONICAL, WAVE, PARISH, "1_A"), (CANONICAL, WAVE, PARISH, "1_B")]
        assert sorted(wide_value.index) == sorted(expected)
        pd.testing.assert_frame_equal(late, wide_value.xs(WAVE, level="t", drop_level=False),
                                      check_index_type=False, check_names=True)
        assert receipt(target) == incumbent, "late singleton replaced same-generation wider file"
        assert writes == [(key, [WAVE], True), (key, WIDE, True)]
        assert descriptors == [(visit, key) for visit in (WAVE, *WIDE)] and not makes
        assert receipt(sample) == companion

        (root / "dvc-cache").rename(root / "withheld")
        _exact(fresh().plot_features(waves=WIDE), wide_value)
        assert receipt(target) == incumbent and receipt(sample) == companion
        assert len(writes) == 2 and len(descriptors) == 3 and not makes
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()



if __name__ == "__main__":
    with pytest.MonkeyPatch.context() as patch:
        _actor(Path(sys.argv[1]), patch)
