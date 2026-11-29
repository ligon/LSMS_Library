"""Opt-in access to the native files behind a wave's harmonized tables."""

import hashlib
import os
from pathlib import Path, PurePosixPath
import re
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import pandas as pd
import yaml

from . import local_tools as lt
from .datetime_parse import is_datetime_spec, spec_source_vars

if TYPE_CHECKING:
    from .country import Wave


# Include the reader's SAS transport and compressed SPSS files, which the
# (more limited) literal script-reference scanner does not recognize.
_TABULAR_SUFFIXES = frozenset((*lt._DATA_SUFFIXES, '.ssp', '.zsav', '.feather', '.tsv'))
_PINNED_SUFFIXES = frozenset({'.dta', '.csv'})
_USE_COLUMNS = ('source_wave', 'file', 'variable', 'feature_wave', 'feature',
                'output', 'role')


def _file_query(file):
    """(spelling, basename search), without consulting the host filesystem."""
    if not isinstance(file, str) or not file or '\\' in file:
        raise ValueError('Use a filename or a slash-separated Data/... path')
    parts = file.split('/')
    if any(part in {'', '.', '..'} for part in parts) or ':' in parts[0]:
        raise ValueError(f'Invalid source filename or Data/... path: {file!r}')
    if len(parts) == 1:
        return file, True
    return (f'Data/{file}' if parts[0].casefold() != 'data' else
            f'Data/{"/".join(parts[1:])}'), False


def _matching_files(paths, file, *, exact_path=False):
    query, basename = _file_query(file)
    if exact_path and not basename and query in paths:
        return [query]
    return [path for path in paths
            if (PurePosixPath(path).name if basename else path).casefold()
            == query.casefold()]


def _columns_in(value, output):
    if is_datetime_spec(value):
        yield from spec_source_vars(output, value).values()
    elif isinstance(value, str):
        yield value
    elif isinstance(value, list):
        # The optional final mapping descriptor is not an input name.
        yield from (name for name in value if isinstance(name, str))


def _provider_columns(provider):
    """Project the per-file variable declarations without loading formatters.

    Match Wave.column_mapping()'s first-key and per-file override rules,
    including the special case where a t override is a constant, not a
    replacement name for the original index input.
    """
    files = provider.get('file')
    entries = files if isinstance(files, list) else [files]
    index = provider.get('idxvars') or {}
    data = provider.get('myvars') or {}
    by_file = {}
    for entry in entries:
        if isinstance(entry, str):
            path, overrides = entry, {}
        elif isinstance(entry, dict) and entry:
            path, overrides = next(iter(entry.items()))
        else:
            continue
        if not isinstance(path, str):
            continue
        index_vars, data_vars = dict(index), dict(data)
        for output, value in (overrides or {}).items():
            if output not in {'t', 'stata_missing_map'}:
                (index_vars if output in index else data_vars)[output] = value
        by_file[path] = [
            (variable, output, role)
            for role, variables in (('index', index_vars), ('column', data_vars))
            for output, value in variables.items()
            for variable in _columns_in(value, output)
        ]
    return by_file


def _providers(block):
    subframes = block.get('dfs')
    if isinstance(subframes, (list, dict)) and subframes:
        for name in subframes:
            child = block.get(name, subframes[name] if isinstance(subframes, dict) else None)
            if isinstance(child, dict):
                yield from _providers(child)
    else:
        yield block


def _declared_uses(block):
    # Reuse the existing inventory of declared file dependencies, including
    # file-only declarations for hooks. Only provider mappings add variables.
    declared = dict.fromkeys(lt._collect_file_paths_from_block(block))
    mapped = set()
    for provider in _providers(block):
        for path, columns in _provider_columns(provider).items():
            if columns and path in declared:
                mapped.add(path)
                for variable, output, role in columns:
                    yield path, variable, output, role
    for path in declared.keys() - mapped:
        yield path, None, None, 'file'


def _select_columns(frame, columns):
    if columns is None:
        return frame
    names = [name for name in frame.columns if isinstance(name, str)]
    selected = []
    for query in [columns] if isinstance(columns, str) else columns:
        if not isinstance(query, str):
            raise TypeError('Source column names must be strings')
        matches = [name for name in names if name == query]
        if not matches:
            matches = [name for name in names if name.casefold() == query.casefold()]
        if not matches:
            raise KeyError(f'No source column matches {query!r}')
        if len(matches) > 1:
            raise ValueError(f'Ambiguous source column {query!r}: {matches}')
        selected.append(matches[0])
    return frame.loc[:, selected]


def _read_pinned(path, checksum):
    """Decode only a private snapshot of the byte-verified DVC blob."""
    lt._ensure_dvc_pulled(path)
    blob = lt._dvc_cache_path(path)
    stream = (blob.open('rb') if blob is not None else
              lt.DVCFS.open(str(path), mode='rb'))
    with stream, TemporaryDirectory(prefix='lsms-source-') as directory:
        snapshot = Path(directory) / path.name
        digest = hashlib.md5(usedforsecurity=False)
        with snapshot.open('wb') as copy:
            for chunk in iter(lambda: stream.read(1 << 20), b''):
                digest.update(chunk)
                copy.write(chunk)
        if digest.hexdigest() != checksum:
            raise ValueError(f'Byte checksum mismatch for {path.name!r}')
        return lt.get_dataframe(snapshot, convert_categoricals=False)


class WaveSources:
    """The tracked native files and declared feature inputs of one survey wave."""

    def __init__(self, wave: 'Wave'):
        self._wave = wave

    def _inventory(self):
        wave_dir = Path(os.path.abspath(self._wave.file_path))
        data_dir = wave_dir / 'Data'
        if data_dir.is_symlink():
            return {}
        paths = {}
        for sidecar in sorted(data_dir.rglob('*.dvc')):
            if (sidecar.with_suffix('').suffix.lower() not in _TABULAR_SUFFIXES
                    or sidecar.is_symlink() or not sidecar.is_file()):
                continue
            path = sidecar.with_suffix('').relative_to(wave_dir).as_posix()
            paths[path] = sidecar
        return paths

    @staticmethod
    def _checksum(sidecar):
        try:
            output, = yaml.safe_load(sidecar.read_text(encoding='utf-8'))['outs']
            checksum = output['md5']
        except (KeyError, TypeError, ValueError, yaml.YAMLError) as exc:
            raise ValueError(f'No DVC file checksum in {sidecar}') from exc
        if not isinstance(checksum, str) or not re.fullmatch('[0-9a-f]{32}', checksum):
            raise ValueError(f'Invalid DVC file checksum in {sidecar}')
        return checksum

    def files(self) -> pd.DataFrame:
        """List tracked tabular files and DVC checksums without reading data."""
        return pd.DataFrame(
            [(path, self._checksum(sidecar)) for path, sidecar in self._inventory().items()],
            columns=['file', 'checksum'],
        )

    def uses(self, file=None, variable=None) -> pd.DataFrame:
        """Find declared uses of this wave's inputs under Data/ in the country.

        File and variable filters are case-insensitive. A result with role
        'file' has no declared variable mapping. No match means no indexed
        declaration, not that the file or column is unused or absent.
        """
        if variable is not None and not isinstance(variable, str):
            raise TypeError('Source variable name must be a string')
        if file is not None:
            _file_query(file)
        wave = self._wave
        country = wave.country
        data_dir = Path(os.path.abspath(wave.file_path / 'Data'))
        years = country.waves
        folders = country.wave_folder_map
        configs = {}
        rows = set()
        for year in years:
            folder = folders.get(year, year)
            consumer = type(wave)(year, folder, country)
            if folder not in configs:
                configs[folder] = consumer.resources
            for feature, block in configs[folder].items():
                if feature in {'Country', 'Wave'} or not isinstance(block, dict):
                    continue
                for source, name, output, role in _declared_uses(block):
                    path = Path(os.path.abspath(consumer.file_path / 'Data' / source))
                    if path == data_dir or not path.is_relative_to(data_dir):
                        continue
                    relative = 'Data/' + path.relative_to(data_dir).as_posix()
                    if file is not None and not _matching_files([relative], file):
                        continue
                    if variable is not None and (name is None or name.casefold() != variable.casefold()):
                        continue
                    rows.add((wave.year, relative, name, year, feature, output, role))
        return pd.DataFrame(sorted(rows, key=lambda row: tuple(
            '' if value is None else value for value in row)), columns=_USE_COLUMNS)

    def read(self, file, columns=None, *, checksum=None) -> pd.DataFrame:
        """Read a tracked file at native grain, optionally verifying its MD5.

        An ambiguous bare filename must be replaced by an explicit Data/...
        path. A checksum requests byte-verified replay for .dta and .csv only.
        """
        _file_query(file)
        inventory = self._inventory()
        matches = _matching_files(inventory, file, exact_path=True)
        if not matches:
            raise FileNotFoundError(f'No tracked source matches {file!r} in {self._wave.name}')
        if len(matches) > 1:
            raise ValueError(f'Ambiguous source filename {file!r}. Use one of {matches}')
        sidecar = inventory[matches[0]]
        path = sidecar.with_suffix('')
        expected = self._checksum(sidecar)
        if checksum is None:
            # The reader checks the resolved path for a colocated sidecar.
            # Do not let a workspace symlink steer it to untracked bytes.
            if path.is_symlink():
                raise ValueError(f'Refusing a workspace symlink for {matches[0]!r}')
            frame = lt.get_dataframe(path, convert_categoricals=False)
        else:
            if path.suffix.lower() not in _PINNED_SUFFIXES:
                raise ValueError('Checksum-verified reads support .dta and .csv only')
            if not isinstance(checksum, str) or checksum.lower() != expected:
                raise ValueError(f'Recorded checksum mismatch for {matches[0]!r}')
            frame = _read_pinned(path, expected)
        return _select_columns(frame, columns)
