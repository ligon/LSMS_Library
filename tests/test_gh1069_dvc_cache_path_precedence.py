"""GH #1069: ``local_tools._dvc_cache_path`` is out of the build fingerprint
only because its sidecar precedence is pinned here (ruling 2026-12-20).

``_dvc_cache_path`` picks the sidecar whose L1 blob ``get_dataframe`` opens:
for a relative path, the cwd-relative candidate first, then the one under
``_COUNTRIES_DIR``.  The hashes never see that choice.  ``Wave._input_hash``
fingerprints the sidecar beside ``normpath(wave/Data/<declared>)`` and
``Country._table_cache_hash`` the one beside ``normpath(country/_/<ref>)``.
An edit to the precedence therefore moves no hash, which is safe exactly when,
for every source the corpus declares and every spelling a reader passes, the
sidecar it selects is one of the sidecars the hash records.  That is what the
sweep asserts, through the real function, with a blob planted under a private
``_DVC_CACHE_DIR`` for every md5 (``_dvc_cache_path`` returns ``None`` for an
unplanted blob, which would make the check vacuous).

The corpus cannot tell the two candidates' ORDER apart (no declared spelling
reaches two different sidecars), so the order is pinned synthetically.

Reads no data and writes nothing outside ``tmp_path``.
"""
import json
import os
from pathlib import Path

import pytest
import yaml

import lsms_library  # noqa: F401
from lsms_library import local_tools as LT
from lsms_library import country as CM
from lsms_library.country import Country, JSON_CACHE_METHODS
from lsms_library.paths import countries_root


def _side(path) -> Path:
    path = Path(path)
    return path.parent / f"{path.name}.dvc"


def _md5(sidecar) -> str:
    with open(sidecar, encoding="utf-8") as fh:
        return yaml.safe_load(fh)["outs"][0]["md5"]


class _Blobs:
    """A private L1 cache: a planted (empty) blob for every md5 seen."""

    def __init__(self, root: Path):
        self.root = root

    def plant(self, sidecar) -> Path:
        md5 = _md5(sidecar)
        blob = self.root / md5[:2] / md5[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.touch()
        return blob


@pytest.fixture
def blobs(tmp_path, monkeypatch):
    root = tmp_path / "dvc-cache"
    root.mkdir()
    monkeypatch.setattr(LT, "_DVC_CACHE_DIR", root)
    return _Blobs(root)


@pytest.fixture
def selected(monkeypatch):
    """Spy on the sidecar the REAL ``_dvc_cache_path`` opens."""
    opened = []
    real = LT.yaml.safe_load

    def spy(stream, *a, **k):
        opened.append(getattr(stream, "name", None))
        return real(stream, *a, **k)

    monkeypatch.setattr(LT.yaml, "safe_load", spy)

    def call(fn, cwd):
        opened.clear()
        prev = os.getcwd()
        os.chdir(cwd)
        try:
            got = LT._dvc_cache_path(fn)
        finally:
            os.chdir(prev)
        return got, (Path(opened[0]) if opened else None)

    return call


def _real(path) -> str:
    return os.path.realpath(path)


def _check(blobs, selected, hashed: set, fn, cwd, where):
    """The sidecar selected for ``fn`` from ``cwd`` is one the hash records."""
    fp = Path(fn)
    cands = [fp] if fp.is_absolute() else [Path(cwd) / fp, LT._COUNTRIES_DIR / fp]
    for c in cands:
        if _side(c).exists():
            blobs.plant(_side(c))
    got, sidecar = selected(fn, cwd)
    if sidecar is None:
        assert got is None, where
        return "none"
    assert _real(sidecar) in hashed, (
        f"{where}: {fn!r} from {cwd} reads {sidecar}, which the hash does not "
        f"record ({sorted(hashed)[:4]})")
    assert got is not None and got.parent.name + got.name == _md5(sidecar), where
    return "agree"


def _countries():
    root = countries_root()
    return sorted(p.name for p in root.iterdir() if (p / "_" / "data_scheme.yml").exists())


@pytest.mark.parametrize("country", _countries())
def test_every_declared_source_reads_a_sidecar_the_hash_records(country, blobs, selected,
                                                                monkeypatch, tmp_path):
    """Wave sources (YAML ``file:`` entries and wave-script literals) against
    ``Wave._input_hash``; country table-script literals against
    ``Country._table_cache_hash``'s ``csrc:`` parts.  Each spelling is the one
    its reader passes: the three ``grab_data`` candidates from three cwds, a
    wave script's literal from ``<wave>/_``, a country script's from ``_``.
    A bare wave-script literal is hashed under ``Data/``; it is also checked
    as ``../Data/<ref>``, the spelling a script that joins it would read."""
    recorded = []
    real_fp = CM.source_fingerprint

    def rec(path):
        recorded.append(Path(path))
        return real_fp(path)

    monkeypatch.setattr(CM, "source_fingerprint", rec)
    root = countries_root()
    neutral = tmp_path / "elsewhere"
    neutral.mkdir()
    c = Country(country, preload_panel_ids=False, verbose=False)
    scheme = [t for t in c.data_scheme if t not in JSON_CACHE_METHODS]
    verdicts = {"agree": 0, "none": 0}
    hashed_seen = 0
    for w in c.waves:
        wave = c[w]
        wave_dir = wave.file_path / "_"
        if not wave_dir.is_dir():
            continue
        info_path = wave_dir / "data_info.yml"
        info = CM._parse_data_info_cached(info_path, LT.cached_file_hash(info_path))
        for table in scheme:
            recorded.clear()
            wave._input_hash(table)
            hashed = {_real(_side(p)) for p in recorded if _side(p).exists()}
            hashed_seen += len(hashed)
            block = info.get(table) if isinstance(info, dict) else None
            if block:
                for fn in sorted(set(LT._collect_file_paths_from_block(block))):
                    data_path = wave.file_path / "Data" / fn      # as grab_data builds it
                    for cwd in (wave_dir, root, neutral):
                        forms = [os.path.relpath(data_path, cwd),
                                 str(data_path.relative_to(wave.file_path.parents[1])),
                                 str(data_path)]
                        for form in dict.fromkeys(forms):
                            verdicts[_check(blobs, selected, hashed, form, cwd,
                                            f"{country}/{w}/{table} yaml")] += 1
                continue
            script = wave_dir / f"{table}.py"
            if not script.exists():
                continue
            for ref in sorted(set(LT.scan_script_data_refs(script))):
                where = f"{country}/{w}/{table}.py"
                verdicts[_check(blobs, selected, hashed, ref, wave_dir, where)] += 1
                if not ref.startswith("../") and not Path(ref).is_absolute():
                    verdicts[_check(blobs, selected, hashed, "../Data/" + ref, wave_dir, where)] += 1
    cdir = c.file_path
    for table in scheme:
        script = cdir / "_" / f"{table}.py"
        if not script.exists():
            continue
        parts = CM._country_script_dvc_hash_parts(cdir, script)
        # csrc:<json sidecar path relative to the country>=<digest>
        hashed = {_real(cdir / json.loads(p[len("csrc:"):].rsplit("=", 1)[0]))
                  for p in parts}
        hashed_seen += len(hashed)
        for ref in sorted(set(LT.scan_script_data_refs(script))):
            if Path(ref).is_absolute():
                continue
            verdicts[_check(blobs, selected, hashed, ref, cdir / "_",
                            f"{country}/_/{table}.py")] += 1
    # Not vacuous: where the hashes record a sidecar, a spelling must read one.
    assert verdicts["agree"] or not hashed_seen, (country, verdicts)


def test_the_cwd_candidate_outranks_the_countries_root(tmp_path, blobs, selected, monkeypatch):
    """The order, which no declared source can show: two sidecars with
    DIFFERENT md5s under the same relative spelling.  From a cwd holding one,
    that one is read; from a cwd without, the countries-root one; an absolute
    path reads only the sidecar beside it."""
    rel = Path("X") / "1" / "Data" / "f.dta"
    root = tmp_path / "countries"
    cwd = tmp_path / "cwd"
    for base, md5 in ((root, "a" * 32), (cwd, "b" * 32)):
        sidecar = _side(base / rel)
        sidecar.parent.mkdir(parents=True)
        sidecar.write_text(f"outs:\n- md5: {md5}\n  path: f.dta\n", encoding="utf-8")
        blobs.plant(sidecar)
    monkeypatch.setattr(LT, "_COUNTRIES_DIR", root)

    got, sidecar = selected(str(rel), cwd)
    assert _real(sidecar) == _real(_side(cwd / rel))
    assert got.parent.name + got.name == "b" * 32

    neutral = tmp_path / "neutral"
    neutral.mkdir()
    got, sidecar = selected(str(rel), neutral)
    assert _real(sidecar) == _real(_side(root / rel))
    assert got.parent.name + got.name == "a" * 32

    got, sidecar = selected(str(root / rel), cwd)
    assert _real(sidecar) == _real(_side(root / rel))
    assert got.parent.name + got.name == "a" * 32
