"""Typer-powered command-line helpers for lsms_library."""

from __future__ import annotations

from collections import OrderedDict
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import List, Optional, Sequence

import typer
import yaml

from .catalog import _is_registered
from .country import Country, _log_issue
from .crop_expenditures import listed
from .local_tools import _is_polluted_workspace_copy, to_parquet
from .paths import countries_root
from .util.generate_dvc_stages import discover_countries as _discover_dvc_countries
from .util.generate_dvc_stages import generate_country as _generate_dvc_country

app = typer.Typer(help="Command-line tools for interacting with LSMS Library data.")
cache_app = typer.Typer(help="Manage LSMS cache.")
app.add_typer(cache_app, name="cache")


class _OrderedLoader(yaml.SafeLoader):
    pass


class _OrderedDumper(yaml.SafeDumper):
    pass


def _construct_mapping(loader, node):
    loader.flatten_mapping(node)
    return OrderedDict(loader.construct_pairs(node))


_OrderedLoader.add_constructor(  # type: ignore[arg-type]
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping
)
_OrderedDumper.add_representer(  # type: ignore[arg-type]
    OrderedDict, yaml.representer.SafeRepresenter.represent_dict
)


def _load_yaml(path: Path) -> OrderedDict:
    if path.exists():
        data = yaml.load(path.read_text(encoding="utf-8"), Loader=_OrderedLoader)
        if data is None:
            return OrderedDict()
        if not isinstance(data, OrderedDict):
            return OrderedDict(data)  # type: ignore[arg-type]
        return data
    return OrderedDict()


def _dump_yaml(data: OrderedDict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.dump(data, Dumper=_OrderedDumper, sort_keys=False), encoding="utf-8")


# GH #831: raw source files (.dta/.sav/.csv/.dat/.dct/.ssp/.tab/.xls/.xlsx --
# every suffix that carries a ``.dvc`` sidecar in the tree AND sits on the
# ``get_dataframe`` / ``get_data_file`` read chain; ``.pdf``/``.doc``/``.zip``
# documentation and archives are deliberately not on it) inside the config
# tree.  The
# runtime no longer puts them there (every read-path fetch lands under
# data_root() since #917), but a checkout can still hold them -- a manual
# ``dvc pull`` run from the package tree, a WB zip extracted by hand, or a
# pre-#917 install -- and the two classes carry very different risk:
#
#   * BESIDE a ``.dvc`` sidecar: ``get_dataframe`` refuses the workspace copy
#     and reads the blob (one UserWarning per read); costs disk, never
#     correctness.  400 files / 1.31 GB in the 2026-09-08 sweep.
#   * WITHOUT a sidecar: the reader's chain is local -> DVC -> WB, so the
#     copy used to be SERVED in preference to the DVC blob, silently.  33
#     files in the same sweep, in ten ``countries/<wave>/`` dirs with the
#     country segment missing.  This is the class the old cleanup one-liner
#     (``-execdir test -e '{}.dvc' -delete``) cannot find by construction.
#     Since the GH #831 read-policy ruling (option b) ``get_dataframe``
#     REFUSES such a file (``InTreeSourceError``) unless the caller opts in
#     (``LSMS_ALLOW_INTREE_SOURCES=1`` or the acquisition flow), so a stray
#     now breaks the read loudly instead of shadowing the blob.
#
# ``cache clear`` cannot remove them (it does not own the config tree) but it
# is where a user looks when data looks stale, so it names them -- exactly as
# it already names in-tree parquets (#803).
_INTREE_SOURCE_SUFFIXES = frozenset({
    ".dta", ".sav", ".csv", ".dat", ".dct", ".ssp", ".tab", ".xls", ".xlsx",
})


def _git_tracked_files(root: Path) -> "set[str] | None":
    """Paths (relative to *root*, POSIX) that git tracks under it.

    ``None`` when git cannot be consulted.  That is the no-``.git`` case (a
    plain pip install) AND the case where ``ls-files`` answers but tracks
    nothing under *root*: a package installed under an ignored ``venv/`` or
    ``.venv/`` inside the user's own repository makes ``git -C <root>
    ls-files -- .`` succeed with empty output, which says nothing about the
    files there.  An empty set is therefore reported as "not consulted", not
    as "git tracks none of these".  (On this checkout the set is never
    empty: thousands of tracked paths under ``countries/``.)

    Tracked files are *sources* (nine ``.csv`` lookup tables live in-tree,
    all under a ``_/`` directory, e.g. ``Uganda/_/fct_usda.csv`` and
    ``Panama/_/unittable.csv``), never strays.  They are tracked because the
    repo's ``.gitignore`` un-ignores each of them by a negation rule beneath
    the blanket ``*.csv`` -- git considers none of them ignored, so ``git
    check-ignore`` would have worked too.  ``git ls-files`` is used because
    tracked-ness, not ignore status, is the question being asked.
    """
    try:
        out = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-z", "--", "."],
            capture_output=True, check=True, text=False,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    tracked = {p.decode("utf-8", "surrogateescape") for p in out.split(b"\0") if p}
    return tracked or None


def _intree_source_files(
    root: Path,
    countries: Sequence[str],
    tracked: "set[str] | None | object" = ...,
) -> dict:
    """Classify raw data files under ``root`` (GH #831).

    Walks each named country dir plus every root-level dir whose name starts
    with a digit -- a wave dir with the country segment missing, the shape
    the stray extraction produced (``countries/2015-16/Data/...``); those
    are never reachable through a country name.  Returns::

        {"with_sidecar":  [Path, ...],   # refused by get_dataframe; disk only
         "no_sidecar":    [Path, ...],   # refused by get_dataframe unless opted in
         "stray_dirs":    [Path, ...],   # digit-named dirs at the root
         "git_consulted": bool}

    ``tracked`` is the set of git-tracked relative paths to exclude; the
    default consults git, ``None`` means "git unavailable, exclude nothing".
    Files under a ``_/`` component are always excluded: that directory is
    config by definition (``_BUILD_INPUT_SUFFIXES`` hashes its ``.csv``
    files as build inputs), so a data file there is a lookup table, not a
    stray -- and this keeps the no-git fallback from reporting the shipped
    lookup tables on every pip install.  Every tracked lookup table lives
    under ``_/`` (``Panama/_/unittable.csv`` was the last one moved there),
    so the no-git fallback has no false positive on the shipped tree.
    """
    if tracked is ...:
        tracked = _git_tracked_files(root)
    stray_dirs = sorted(
        p for p in root.iterdir()
        if p.is_dir() and p.name[:1].isdigit()
    ) if root.is_dir() else []
    scan = [root / c for c in dict.fromkeys(countries)] + stray_dirs

    with_sidecar: list[Path] = []
    no_sidecar: list[Path] = []
    seen: set[Path] = set()
    for d in scan:
        if not d.is_dir():
            continue
        for p in d.rglob("*"):
            if p in seen or p.suffix.lower() not in _INTREE_SOURCE_SUFFIXES:
                continue
            if not p.is_file():
                continue
            rel = p.relative_to(root)
            if "_" in rel.parts[:-1]:
                continue
            if tracked is not None and rel.as_posix() in tracked:
                continue
            seen.add(p)
            (with_sidecar if _is_polluted_workspace_copy(p) else no_sidecar).append(p)
    return {
        "with_sidecar": sorted(with_sidecar),
        "no_sidecar": sorted(no_sidecar),
        "stray_dirs": stray_dirs,
        "git_consulted": tracked is not None,
    }


def _report_intree_source_files(root: Path, countries: Sequence[str]) -> None:
    """Print the GH #831 audit; silent when the tree is clean."""
    found = _intree_source_files(root, countries)
    if found["stray_dirs"]:
        print(f"WARNING: {len(found['stray_dirs'])} directory(ies) at the root of "
              f"{root} named like a wave, with no country segment (GH #831) "
              f"-- no country name reaches them; delete them:")
        for p in found["stray_dirs"]:
            print(f"  {p}")
    if found["no_sidecar"]:
        print(f"WARNING: {len(found['no_sidecar'])} in-tree source file(s) under "
              f"{root} with NO .dvc sidecar (GH #831) -- get_dataframe REFUSES "
              f"these (InTreeSourceError) unless LSMS_ALLOW_INTREE_SOURCES=1 "
              f"or the read runs inside the acquisition flow (add_wave / "
              f"populate_and_push, under local_tools.allow_intree_sources()); "
              f"delete each unless it is new data awaiting `dvc add`:")
        for p in found["no_sidecar"]:
            print(f"  {p}")
    if found["with_sidecar"]:
        print(f"WARNING: {len(found['with_sidecar'])} in-tree workspace copy(ies) "
              f"of DVC-tracked file(s) under {root} (GH #831) -- refused by "
              f"get_dataframe, so they only cost disk and a warning per read; "
              f"delete them:")
        for p in found["with_sidecar"]:
            print(f"  {p}")
    if not found["git_consulted"] and (found["no_sidecar"] or found["with_sidecar"]):
        print("  (git could not be consulted -- no .git, or it tracks nothing under "
              "this root -- so a tracked source outside a `_/` directory would be "
              "listed above; `git ls-files` is the check)")


def _countries_root() -> Path:
    return countries_root()


def _dvc_cmd(*args: str) -> List[str]:
    return [sys.executable, "-m", "dvc", *args]


def _collect_dvc_status(target: str, cwd: Path) -> dict:
    """Return parsed JSON from `dvc status --json target`."""
    result = subprocess.run(
        _dvc_cmd("status", "--json", target),
        cwd=cwd,
        capture_output=True,
        check=True,
        text=True,
    )
    payload = result.stdout.strip()
    if not payload:
        return {}
    return json.loads(payload)


def _available_country_dirs() -> List[str]:
    """Every non-hidden directory under the config root, registered or not.

    The tree-maintenance set (``cache clear --all``, ``refresh-dvc-locks``):
    staged directories with no ``_/data_scheme.yml`` still hold files those
    commands must see.  Commands that list or load COUNTRIES use
    :func:`_registered_country_dirs` instead (GH #915).
    """
    country_dirs_root = _countries_root()
    names = [
        path.name
        for path in country_dirs_root.iterdir()
        if path.is_dir() and not path.name.startswith(".")
    ]
    return sorted(names)


def _registered_country_dirs() -> List[str]:
    """The names ``Country()`` accepts: ``lsms_library.countries()``, read
    from this CLI's root through the same predicate (GH #915)."""
    root = _countries_root()
    entries = os.listdir(root)
    return sorted(n for n in entries if _is_registered(root, n, entries))


def _country_or_exit(name: str, **kwargs) -> Country:
    """``Country(name, preload_panel_ids=False, **kwargs)`` for a ``--country``
    option, or the refusal printed to stderr and exit 1 -- the message, not a
    traceback.  Catches what ``Country()`` raises for a name it does not accept
    (no such country, an unregistered directory, path traversal: all
    ``ValueError``, GH #915); nothing past construction is guarded."""
    try:
        return Country(name, preload_panel_ids=False, **kwargs)
    except ValueError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(1)


def _print_list(items: Sequence[str], as_csv: bool) -> None:
    if as_csv:
        print(",".join(items))
    else:
        for item in items:
            print(item)


def _load_table(country: str, table: str, waves: Optional[Sequence[str]], trust_cache: bool = False) -> object:
    """Return the requested table, optionally aggregated across multiple waves."""

    country_obj = Country(country, preload_panel_ids=False, trust_cache=trust_cache)

    try:
        if waves is None:
            loader = getattr(country_obj, table)
            return loader()

        wave_list: List[str] = list(waves)
        loader = getattr(country_obj, table)
        return loader(waves=wave_list)
    except KeyError as exc:
        raise ValueError(f"Wave {exc.args[0]!r} is not available for {country}.") from exc
    except AttributeError as exc:
        raise ValueError(
            f"Table '{table}' is not available for {country}."
        ) from exc


def _materialize(
    *,
    country: str,
    waves: Sequence[str] | None,
    table: str,
    output: Path,
    file_format: str = "parquet",
    include_index: bool = True,
    trust_cache: bool = False,
) -> Path:
    """Load a table through the Country/Wave API and persist it."""

    df = _load_table(country, table, waves, trust_cache=trust_cache)

    output.parent.mkdir(parents=True, exist_ok=True)

    if file_format == "parquet":
        to_parquet(df, output, index=include_index)
    elif file_format == "csv":
        df.to_csv(output, index=include_index)
    else:
        raise ValueError(f"Unsupported format '{file_format}'.")

    return output


@cache_app.command("list")
def cache_list(
    country: Optional[str] = typer.Option(None, "--country", help="Country name to inspect."),
) -> None:
    """List cached datasets."""
    if country:
        # One directory's cache is maintenance, like `cache clear --country`:
        # a staged directory with no _/data_scheme.yml is listed (GH #915).
        country_objs = [_country_or_exit(country, allow_unregistered=True)]
    else:
        country_objs = (Country(name, preload_panel_ids=False)
                        for name in _registered_country_dirs())
    for country_obj in country_objs:
        name = country_obj.name
        datasets = country_obj.cached_datasets()
        if datasets:
            print(f"{name}: {', '.join(sorted(datasets))}")
        else:
            print(f"{name}: <no cache>")


@app.command("unpushed")
def unpushed(
    remote: Optional[str] = typer.Option(
        None, "--remote", help="DVC remote to check (default: core.remote)."),
    country: Optional[List[str]] = typer.Option(
        None, "--country", help="Limit the check to a country directory (repeatable)."),
) -> None:
    """Report DVC-tracked files whose blobs are missing from the remote.

    Catches the "dvc add'ed locally but never dvc push'ed" trap, where a
    committed .dvc pointer has no blob on the shared cache — invisible
    until a build needs the file. Exits non-zero when anything is unpushed.
    """
    from .data_access import unpushed_blobs

    targets = list(country) if country else None
    missing = unpushed_blobs(remote=remote, targets=targets)
    if not missing:
        typer.echo("All DVC-tracked blobs are present on the remote.")
        return
    typer.echo(
        f"{len(missing)} path(s) out of sync with the remote "
        f"(need `dvc push`):")
    for p in missing:
        typer.echo(f"  {p}")
    raise typer.Exit(code=1)


@cache_app.command("clear")
def cache_clear(
    country: Optional[List[str]] = typer.Option(None, "--country", help="Country to clear (repeatable)."),
    method: Optional[List[str]] = typer.Option(None, "--method", help="Dataset/method to clear (repeatable)."),
    wave: Optional[List[str]] = typer.Option(None, "--wave", help="Wave identifier (repeatable)."),
    all_countries: bool = typer.Option(False, "--all", help="Clear cache for all countries."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Show files that would be removed without deleting."),
) -> None:
    """Clear cached datasets for one or more countries."""
    if not all_countries and not country:
        raise typer.BadParameter("Provide --country or use --all to target every country.")

    target_countries = (
        _available_country_dirs() if all_countries else list(dict.fromkeys(country))
    )

    any_output = False
    for name in target_countries:
        # Cache maintenance walks the whole tree, staged dirs included, so its
        # in-tree reports below still cover them: the scaffold opt-in (GH #915).
        country_obj = Country(name, preload_panel_ids=False, allow_unregistered=True)
        methods = list(dict.fromkeys(method)) if method else None
        files = country_obj.clear_cache(methods=methods, waves=wave or None, dry_run=dry_run)
        if files:
            any_output = True
            prefix = "[DRY RUN] " if dry_run else ""
            action = "would remove" if dry_run else "removed"
            print(f"{prefix}{name}: {action}")
            for path in files:
                print(f"  {path}")

    if not any_output:
        print("No cached files matched the provided filters.")

    # GH #803: parquets inside the config tree are never read (and cache
    # clear cannot remove what it does not own), but they are the signature
    # of a wave script run from a checkout that is not the imported package
    # (the write-side .pth trap).  Say so, so they get deleted.
    stray = sorted(
        p for name in target_countries
        for p in (_countries_root() / name).rglob("*.parquet")
    )
    if stray:
        print(f"WARNING: {len(stray)} in-tree parquet(s) under {_countries_root()} "
              f"-- never read (GH #803); delete them:")
        for p in stray:
            print(f"  {p}")

    # GH #831: the same report for raw source files (.dta/.sav/.csv), in two
    # classes -- a copy WITHOUT a sidecar is refused by get_dataframe unless
    # opted in (it used to be served over the DVC blob).
    _report_intree_source_files(_countries_root(), target_countries)


def _slug(value: str) -> str:
    return value.lower().replace(" ", "_").replace("-", "_")


def _register_stage(
    *,
    country: str,
    wave: str,
    table: str,
    file_format: str,
    dvc_file: Path,
    lock_file: Path | None,
) -> str:
    data = _load_yaml(dvc_file)
    stages = data.setdefault("stages", OrderedDict())
    materialize = stages.setdefault("materialize", OrderedDict())
    foreach = materialize.setdefault("foreach", OrderedDict())

    has_wave = bool(wave and wave.lower() not in {"", "all_waves"})
    wave_value = wave if has_wave else None

    if has_wave:
        stage_key = f"{_slug(country)}::{_slug(wave_value)}::{_slug(table)}"
        cmd_wave_part = " --wave ${item.wave}"
    else:
        stage_key = f"{_slug(country)}::::{_slug(table)}"
        cmd_wave_part = " --all-waves"
    out_template = "var/${item.table}.${item.format}"

    foreach[stage_key] = OrderedDict(
        (
            ("country", country),
            ("wave", wave_value),
            ("table", table),
            ("format", file_format),
        )
    )

    import os

    module_dir = Path(__file__).resolve().parent
    dvc_parent = dvc_file.parent

    (dvc_parent / "var").mkdir(parents=True, exist_ok=True)

    cli_rel = os.path.relpath(module_dir / "cli.py", dvc_parent)
    country_rel = os.path.relpath(module_dir / "country.py", dvc_parent)
    tools_rel = os.path.relpath(module_dir / "local_tools.py", dvc_parent)

    do = materialize.setdefault("do", OrderedDict())
    cmd = (
        "python3 -m lsms_library.cli materialize"
        f" --country {{item.country}}{cmd_wave_part}"
        " --table ${item.table} --format ${item.format}"
        f" --out {out_template}"
    )
    do["cmd"] = cmd

    deps = do.setdefault("deps", [])
    deps[:] = []
    deps.extend([cli_rel, country_rel, tools_rel, "_"])

    outs = do.setdefault("outs", [])
    outs[:] = []
    outs.append(out_template)

    _dump_yaml(data, dvc_file)

    if lock_file and lock_file.exists():
        lock = _load_yaml(lock_file)
        stages_map = lock.get("stages")
        if isinstance(stages_map, dict):
            removed = False
            for candidate in (
                f"materialize@{stage_key}",
                f"materialize@{stage_key.lower()}",
            ):
                if candidate in stages_map:
                    stages_map.pop(candidate)
                    removed = True
            if removed and not stages_map:
                lock.pop("stages", None)
        _dump_yaml(lock, lock_file)

    return stage_key


@app.command()
def materialize(
    country: str = typer.Option(..., "--country", help="Country name (e.g., Malawi)."),
    table: str = typer.Option(..., "--table", help="Table name to materialize."),
    wave: Optional[List[str]] = typer.Option(
        None,
        "--wave",
        help="Specify one or more waves (repeat flag). If omitted, all waves are aggregated.",
    ),
    all_waves: bool = typer.Option(
        False,
        "--all-waves/--no-all-waves",
        help="Aggregate across every available wave.",
    ),
    format: str = typer.Option(
        "parquet",
        "--format",
        case_sensitive=False,
        help="Serialization format for the output (parquet or csv).",
    ),
    out: Path = typer.Option(
        ...,
        "--out",
        help="Destination file path for the materialized data.",
    ),
    no_index: bool = typer.Option(
        False,
        "--no-index",
        help="Do not include the index when writing the file.",
    ),
    trust_cache: bool = typer.Option(
        False,
        "--trust-cache/--no-trust-cache",
        help="Read existing cached parquet files directly, skipping all validation.",
    ),
) -> None:
    """Persist a table using the YAML-defined API."""

    if wave and all_waves:
        raise typer.BadParameter("Use either --wave or --all-waves, not both.", param_hint=["--wave", "--all-waves"])

    waves: Optional[Sequence[str]]
    if wave:
        waves = wave
    elif all_waves:
        waves = None
    else:
        waves = None  # default: aggregate all available waves

    output_path = _materialize(
        country=country,
        waves=waves,
        table=table,
        output=out,
        file_format=format,
        include_index=not no_index,
        trust_cache=trust_cache,
    )
    typer.echo(output_path)


@app.command()
def register(
    country: str = typer.Argument(..., help="Country name (e.g., Uganda)."),
    wave: str = typer.Option(..., "--wave", help="Wave identifier (e.g., 2023-24)."),
    table: str = typer.Option(..., "--table", help="Table to register."),
    format: str = typer.Option(
        "parquet",
        "--format",
        case_sensitive=False,
        help="Serialization format for the output (parquet or csv).",
    ),
    dvc_file: Path | None = typer.Option(
        None,
        "--dvc-file",
        help="Path to the DVC YAML file (defaults to per-country file).",
    ),
    lock_file: Path | None = typer.Option(
        None,
        "--lock-file",
        help="Path to the DVC lock file (defaults to per-country file).",
    ),
) -> None:
    """Register a DVC materialization stage for a table."""

    base_dir = _countries_root() / country
    has_wave = bool(wave and wave.lower() not in {"", "all_waves"})

    if dvc_file is None:
        dvc_file = base_dir / (f"{wave}/dvc.yaml" if has_wave else "dvc.yaml")
    if lock_file is None:
        lock_file = dvc_file.with_name("dvc.lock")

    dvc_file.parent.mkdir(parents=True, exist_ok=True)

    stage_key = _register_stage(
        country=country,
        wave=wave,
        table=table,
        file_format=format,
        dvc_file=dvc_file,
        lock_file=lock_file,
    )
    typer.echo(
        f"Registered stage materialize@{stage_key}.\n"
        f"Run 'dvc repro {dvc_file}:materialize@{stage_key}' to materialize."
    )


@app.command("generate-dvc")
def generate_dvc(
    country: Optional[List[str]] = typer.Option(
        None,
        "--country",
        help="Country to process (repeatable). Omit with --all to regenerate every country.",
    ),
    all_countries: bool = typer.Option(
        False,
        "--all/--no-all",
        help="Regenerate DVC configs for every known country.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run/--write",
        help="Show pending changes without touching files.",
    ),
) -> None:
    """Regenerate DVC stage definitions for one or more countries."""

    if not country and not all_countries:
        raise typer.BadParameter(
            "Provide --country (repeatable) or use --all.", param_hint=["--country", "--all"]
        )

    targets = sorted(set(country)) if country else _discover_dvc_countries()
    changed_any = False

    for name in targets:
        changed = _generate_dvc_country(name, dry_run)
        changed_any |= changed
        verb = "Updated" if changed else "Unchanged"
        typer.echo(f"{verb} {name}")

    if dry_run:
        typer.echo("[DRY] No files were written.")
    elif not changed_any:
        typer.echo("[INFO] All dvc.yaml files already up to date.")


@app.command("refresh-dvc-locks")
def refresh_dvc_locks(
    country: Optional[List[str]] = typer.Option(
        None,
        "--country",
        help="Country to process (repeatable). Omit with --all to touch every DVC-enabled country.",
    ),
    all_countries: bool = typer.Option(
        False,
        "--all/--no-all",
        help="Regenerate lockfiles for every country that has a dvc.yaml.",
    ),
    check: bool = typer.Option(
        False,
        "--check/--update",
        help="Only verify that lockfiles are up to date (no repro runs).",
    ),
    commit_only: bool = typer.Option(
        False,
        "--commit-only",
        help="Update lockfile hashes with `dvc commit` (no pipeline re-run). "
        "Use when deps changed but outputs are still valid.",
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run/--execute",
        help="Print the DVC commands that would run without executing them.",
    ),
    force: bool = typer.Option(
        False,
        "--force/--no-force",
        help="Pass --force to dvc repro to rebuild even if nothing changed.",
    ),
) -> None:
    """Regenerate (or validate) DVC lockfiles for one or more countries."""

    if not country and not all_countries:
        raise typer.BadParameter(
            "Provide --country (repeatable) or use --all.", param_hint=["--country", "--all"]
        )

    requested = sorted(set(country)) if country else _available_country_dirs()
    countries_dir = _countries_root()

    targets = []
    missing = []
    for name in requested:
        dvc_file = countries_dir / name / "dvc.yaml"
        if dvc_file.exists():
            targets.append((name, dvc_file))
        else:
            missing.append(name)

    if country and missing:
        raise typer.BadParameter(
            f"No dvc.yaml found for: {', '.join(missing)}", param_hint=["--country"]
        )

    if not targets:
        typer.echo("No DVC-enabled countries matched the provided filters.")
        raise typer.Exit(0)

    if check:
        dirty = {}
        for name, dvc_file in targets:
            rel = dvc_file.relative_to(countries_dir).as_posix()
            status = _collect_dvc_status(rel, countries_dir)
            if status:
                stages = list(status.keys())
                preview = ", ".join(stages[:3])
                extra = f", +{len(stages) - 3} more" if len(stages) > 3 else ""
                typer.echo(f"[DIRTY] {name}: {preview}{extra}")
                dirty[name] = stages
            else:
                typer.echo(f"[CLEAN] {name}")
        if dirty:
            raise typer.Exit(1)
        typer.echo("All requested lockfiles are up to date.")
        return

    if commit_only:
        for name, dvc_file in targets:
            rel = dvc_file.relative_to(countries_dir).as_posix()
            status = _collect_dvc_status(rel, countries_dir)
            if not status:
                typer.echo(f"[CLEAN] {name}")
                continue
            stage_ref = f"{rel}:materialize"
            cmd = ["commit", "--force", stage_ref]
            preview = " ".join(["dvc", *cmd])
            typer.echo(f"[COMMIT] {name}: {preview}")
            if dry_run:
                continue
            try:
                subprocess.run(
                    _dvc_cmd(*cmd),
                    cwd=countries_dir,
                    check=True,
                    stdout=sys.stderr,
                    stderr=sys.stderr,
                )
            except subprocess.CalledProcessError:
                typer.echo(f"[SKIP] {name}: dvc commit failed (missing outputs?)", err=True)
                continue
            typer.echo(f"[DONE] {name}")
        return

    for name, dvc_file in targets:
        rel = dvc_file.relative_to(countries_dir).as_posix()
        stage_ref = f"{rel}:materialize"
        cmd = ["repro"]
        if force:
            cmd.append("--force")
        cmd.append(stage_ref)
        preview = " ".join(["dvc", *cmd])
        typer.echo(f"[RUN] {name}: {preview}")
        if dry_run:
            continue
        subprocess.run(
            _dvc_cmd(*cmd),
            cwd=countries_dir,
            check=True,
            stdout=sys.stderr,
            stderr=sys.stderr,
        )
        typer.echo(f"[DONE] {name}")


@app.command()
def countries(as_csv: bool = typer.Option(False, "--as-csv", help="Emit comma-separated list.")) -> None:
    """List supported countries (``lsms_library.countries()``)."""

    _print_list(_registered_country_dirs(), as_csv)


@app.command()
def waves(
    country: Optional[str] = typer.Option(
        None,
        "--country",
        help="Country name (e.g., Malawi). Omit to list waves for every country.",
    ),
    all_countries: bool = typer.Option(
        False,
        "--all-countries/--no-all-countries",
        help="List all country/wave combinations.",
    ),
    as_csv: bool = typer.Option(False, "--as-csv", help="Emit comma-separated list."),
) -> None:
    """List waves available for a country."""

    if not country and not all_countries:
        raise typer.BadParameter(
            "Provide --country or --all-countries.", param_hint=["--country", "--all-countries"]
        )

    if all_countries:
        pairs = []
        for name in _registered_country_dirs():
            waves = Country(name, preload_panel_ids=False).waves
            pairs.extend(f"{name},{wave}" for wave in waves)
        _print_list(pairs, as_csv)
    else:
        country_obj = _country_or_exit(country)  # type: ignore[arg-type]
        _print_list(country_obj.waves, as_csv)


@app.command()
def tables(
    country: Optional[str] = typer.Option(
        None,
        "--country",
        help="Country name (e.g., Malawi). Omit to list tables for every country.",
    ),
    all_countries: bool = typer.Option(
        False,
        "--all-countries/--no-all-countries",
        help="List all country/table combinations.",
    ),
    as_csv: bool = typer.Option(False, "--as-csv", help="Emit comma-separated list."),
) -> None:
    """List data tables (data scheme) for a country."""

    if not country and not all_countries:
        raise typer.BadParameter(
            "Provide --country or --all-countries.", param_hint=["--country", "--all-countries"]
        )

    if all_countries:
        pairs = []
        for name in _registered_country_dirs():
            tables = [*Country(name, preload_panel_ids=False).data_scheme, *listed(name)]
            if not tables:
                _log_issue(name, "tables", None, ValueError("No tables defined in data scheme"))
            pairs.extend(f"{name},{table}" for table in tables)
        _print_list(pairs, as_csv)
    else:
        country_obj = _country_or_exit(country)  # type: ignore[arg-type]
        tables = [*country_obj.data_scheme, *listed(country_obj.name)]
        if not tables:
            _log_issue(country, "tables", None, ValueError("No tables defined in data scheme"))
            typer.echo(f"No tables available for {country}.")
            raise typer.Exit(1)
        _print_list(tables, as_csv)


def main() -> None:  # pragma: no cover - Typer handles CLI invocation
    app()


if __name__ == "__main__":  # pragma: no cover
    main()
