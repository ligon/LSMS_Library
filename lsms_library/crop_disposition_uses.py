"""Which uses each wave's ``crop_disposition`` asks, and ships (GH #2264).

A use the instrument does not ask has no row in ``crop_disposition`` ("not
asked" is not a row, design note ``SkunkWorks/crop_disposition.org`` section
3).  Without this record a missing use cannot be told from a use nobody
answered.  Each country that serves the table records, per wave, in
``countries/{C}/_/crop_disposition_uses.yml`` (a sibling of ``population.yml``,
never a block in ``data_scheme.yml``):

.. code-block:: yaml

    '2021-22':
      instrument: EHCVM-2 section 16D (s16d), one record per household and crop
      source: mli_ehcvm2_qnr_men_excel_vague1.pdf, section 16D
      uses:
        consumed: {question: s16dq02, shipped: true}
        sold: {question: s16dq05, gate: s16dq04, shipped: true}

``shipped: false`` is a use the questionnaire asks and the released file does
not carry (``asked-not-distributed``).  Every ``use`` must be a token of the
canonical vocabulary (``data_info.yml``, ``crop_disposition.use``).  A wave that asks
some of its uses in a second section of the form lists it under ``also``, a list of
``{instrument, source, uses}`` in the same shape.

It is served as ``attrs['crop_disposition_uses'] = {country: {wave: record}}``
on every ``crop_disposition`` frame, for the waves the frame carries, and
carried through ``Feature()`` by one ``feature._ATTRS_CARRIERS`` entry.  Read
path only: the ``.yml`` is not a build input, and the attach runs in
``Country._finalize_result``, which is in no build fingerprint.
"""
from __future__ import annotations

import warnings
from collections.abc import Iterable, Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

#: ``attrs`` key, ``{country: {wave: record}}``.
ATTRS_KEY = 'crop_disposition_uses'
#: The table it describes.
TABLE = 'crop_disposition'

#: The uses that are asked as a SHARE (GH #2125; rulings @ligon 2026-12-21 and
#: 2026-12-23): "what proportion of your crop product have you used for ...".  Their rows
#: hold ``Percent``, with ``percent_of`` saying what it is a share of, and no amount.  They are
#: use names of their own, so a sum over a use such as ``consumed`` can never include one.
#: Whatever adds up or values ``crop_disposition`` leaves these rows out by
#: :func:`is_share`.  Kept here, not in ``crop_disposition.USES``, so that the countries
#: that serve no share do not rebuild.
SHARE_USES = ('share_consumed', 'share_sold', 'share_seed', 'share_paid_in_kind',
              'share_animal_feed', 'share_other')

#: ``percent_of``: a share of what was produced, or of what is in storage now.
PERCENT_OF_PRODUCTION = 'production'
PERCENT_OF_STOCK = 'stock'
PERCENT_OF = (PERCENT_OF_PRODUCTION, PERCENT_OF_STOCK)

#: ``use_timing``: what the question covers.  Something done, or so at the interview;
#: something the household will do; or both in one answer ("was (or will be)").
TIMING_REALISED = 'realised'
TIMING_BOTH = 'realised-or-planned'
TIMING_PLANNED = 'planned'
USE_TIMINGS = (TIMING_REALISED, TIMING_BOTH, TIMING_PLANNED)


def is_share(use: Any) -> Any:
    """A boolean array: which entries of *use* are :data:`SHARE_USES`."""
    import numpy as np
    return np.isin(np.asarray(use, dtype=object).astype(str), SHARE_USES)


FILENAME = 'crop_disposition_uses.yml'

_WAVE_FIELDS = {'instrument', 'source', 'uses', 'note', 'also'}
_ALSO_FIELDS = {'instrument', 'source', 'uses'}
_USE_FIELDS = {'question', 'gate', 'shipped', 'note'}


class CropDispositionUsesError(Exception):
    """A ``crop_disposition_uses.yml`` the loader refuses.

    An ``Exception``, not a ``ValueError``: a configuration error must never be
    read as a failed build (CLAUDE.md, "A Failure Must Not Read as Absence").
    """


def uses_path(country: str) -> Path:
    from .paths import countries_root
    return Path(countries_root()) / country / '_' / FILENAME


@lru_cache(maxsize=None)
def vocabulary() -> tuple[str, ...]:
    """The canonical ``use`` tokens, in ``data_info.yml`` order."""
    from importlib.resources import files

    import yaml
    with open(files('lsms_library') / 'data_info.yml', encoding='utf-8') as f:
        info = yaml.safe_load(f)
    return tuple(info['Columns'][TABLE]['use']['spellings'])


def _refuse(path: Path, what: str) -> None:
    raise CropDispositionUsesError(f'{path}: {what}')


def _section_record(path: Path, where: str, entry: Any, vocab: tuple[str, ...],
                    fields: set[str]) -> dict[str, Any]:
    """One section of a wave's form, validated: what it asks, and from which question."""
    if not isinstance(entry, Mapping):
        _refuse(path, f'{where}: expected a mapping')
    extra = set(entry) - fields
    if extra:
        _refuse(path, f'{where}: unknown fields {sorted(extra)}')
    for field in ('instrument', 'source'):
        if not isinstance(entry.get(field), str) or not entry[field].strip():
            _refuse(path, f'{where}: {field!r} is required (a non-empty string)')
    uses = entry.get('uses')
    if not isinstance(uses, Mapping) or not uses:
        _refuse(path, f'{where}: uses is required (a non-empty mapping)')
    for use, spec in uses.items():
        if use not in vocab:
            _refuse(path, f'{where}: use {use!r} is not in the canonical vocabulary {list(vocab)}')
        if not isinstance(spec, Mapping):
            _refuse(path, f'{where}/{use}: expected a mapping')
        extra = set(spec) - _USE_FIELDS
        if extra:
            _refuse(path, f'{where}/{use}: unknown fields {sorted(extra)}')
        if not isinstance(spec.get('question'), str) or not spec['question'].strip():
            _refuse(path, f'{where}/{use}: question is required')
        if not isinstance(spec.get('shipped'), bool):
            _refuse(path, f'{where}/{use}: shipped must be true or false')
        if 'gate' in spec and not isinstance(spec['gate'], str):
            _refuse(path, f'{where}/{use}: gate must be a variable name')
    asked = [u for u in vocab if u in uses]
    return {
        'instrument': entry['instrument'],
        'source': entry['source'],
        'asked': asked,
        'shipped': [u for u in asked if uses[u]['shipped']],
        'asked_not_shipped': [u for u in asked if not uses[u]['shipped']],
        'questions': {u: uses[u]['question'] for u in asked},
        'gates': {u: uses[u]['gate'] for u in asked if 'gate' in uses[u]},
    }


@lru_cache(maxsize=None)
def uses_records(country: str) -> dict[str, dict[str, Any]]:
    """``{wave: record}`` for *country*, validated; ``{}`` where it has no file.

    A record is ``{'instrument', 'source', 'asked', 'shipped',
    'asked_not_shipped', 'questions', 'gates'}`` (plus ``note`` where given, and
    ``also``, a list of the same for further sections), with the use lists in
    vocabulary order.  Returned records are shared:
    callers copy before changing one.
    """
    import yaml
    path = uses_path(country)
    if not path.exists():
        return {}
    with open(path, encoding='utf-8') as f:
        raw = yaml.safe_load(f) or {}
    if not isinstance(raw, Mapping):
        _refuse(path, 'expected a mapping of wave -> record')
    vocab = vocabulary()
    out: dict[str, dict[str, Any]] = {}
    for wave, entry in raw.items():
        if not isinstance(wave, str):
            _refuse(path, f'wave {wave!r} must be a quoted string')
        record = _section_record(path, wave, entry, vocab, _WAVE_FIELDS)
        also = entry.get('also')
        if also is not None:
            if not isinstance(also, list) or not also:
                _refuse(path, f'{wave}: also must be a non-empty list')
            record['also'] = [_section_record(path, f'{wave}/also', x, vocab, _ALSO_FIELDS)
                              for x in also]
        if entry.get('note'):
            record['note'] = str(entry['note'])
        out[wave] = record
    return out


def attach(df: Any, country: str) -> None:
    """``df.attrs[ATTRS_KEY] = {country: {wave: record}}`` for the frame's waves.

    Never raises (the rule ``population.attach`` follows): a refused file warns,
    and the data are served unannotated.
    ``tests/test_gh2264_crop_disposition_uses.py`` loads every file, so a
    refusal fails there first.
    """
    try:
        records = uses_records(country)
        if not records or not hasattr(df, 'index'):
            return
        names = list(df.index.names or [])
        if 't' in names:
            waves = {str(w) for w in df.index.get_level_values('t').unique()}
        elif 't' in getattr(df, 'columns', ()):
            waves = {str(w) for w in df['t'].unique()}
        else:
            waves = set(records)
        served = {w: dict(records[w]) for w in sorted(waves) if w in records}
        if served:
            merged = dict(df.attrs.get(ATTRS_KEY) or {})
            merged[country] = served
            df.attrs[ATTRS_KEY] = merged
    except Exception as exc:                                   # noqa: BLE001
        warnings.warn(f'{country}/{TABLE}: could not attach the uses record '
                      f'({type(exc).__name__}: {exc}); the data are unaffected.',
                      stacklevel=2)


def merge_attrs(frames: Iterable[Any]) -> dict[str, Any]:
    """Union of the ``crop_disposition_uses`` records of *frames*, by country."""
    merged: dict[str, Any] = {}
    for item in frames:
        attrs = getattr(item, 'attrs', item)
        record = attrs.get(ATTRS_KEY) if isinstance(attrs, Mapping) else None
        if isinstance(record, Mapping):
            merged.update(record)
    return merged
