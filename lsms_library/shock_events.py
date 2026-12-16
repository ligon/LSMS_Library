"""Membership evidence and calendar components for reported shocks (GH #1957).

The survey adapters decide which questions are follow-ups, the exact labels
they admit, and whether the instrument supplies a recall window.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import re
import warnings

import numpy as np
import pandas as pd

from . import datetime_parse as _dates


class ShockMembershipError(Exception):
    """An answer or key cannot be represented without losing evidence.

    This has a stable import path for workers. Ordinary build fallbacks
    catch ValueError, RuntimeError and KeyError and must never swallow it.
    """


class ShockDateWarning(UserWarning):
    """A reported date component is impossible or outside the recall window."""


def recorded(values):
    """Positionally aligned mask. False, zero and fillers are recorded answers."""
    cells = pd.Series(values).astype(object)
    return (cells.notna() & ~cells.map(
        lambda value: isinstance(value, str) and not value.strip()
    )).to_numpy(dtype=bool)


def any_recorded(frame):
    """Test each question independently, retaining repeated row keys."""
    seen = np.zeros(len(frame), dtype=bool)
    for _, values in frame.items():
        seen |= recorded(values)
    return seen


_MONTHS = {name: number for number, name in enumerate(
    ('january', 'february', 'march', 'april', 'may', 'june', 'july', 'august',
     'september', 'october', 'november', 'december'), start=1)}
_DONT_KNOW = frozenset({"don't know", 'dont know', 'do not know'})


def _last_year(label):
    """Latest possible interview year in a YYYY or YYYY-YY survey wave."""
    text = str(label)
    if re.fullmatch(r'[0-9]{4}', text):
        return int(text)
    if re.fullmatch(r'[0-9]{4}-[0-9]{2}', text):
        start = int(text[:4])
        if int(text[-2:]) == (start + 1) % 100:
            return start + 1
    raise ValueError(f'Shock date needs a calendar year for wave {label!r}')


# A cold subset may read the same Wave in the proven-empty check and the
# actual build. It may also build unrequested waves for the cache union.
_SHOCK_CONSUMER = ContextVar('lsms_shock_consumer', default=None)


@contextmanager
def _shock_date_consumer(country, waves):
    """Publish all reports with the cache, then warn once in the caller.

    Forked workers inherit this scope and return reports through the normal
    date ledger. Standalone Wave calls still warn directly.
    """
    key = (country, 'shocks')
    keep = set(map(str, waves))
    _dates._DATETIME_LEDGER.pop(key, None)
    token = _SHOCK_CONSUMER.set(country)
    try:
        yield
    finally:
        _SHOCK_CONSUMER.reset(token)
    reports = _dates._DATETIME_LEDGER.get(key)
    if reports:
        # Country has finished writing any wider #891 coverage at this point.
        reports[:] = [r for r in reports if r.get('site') != 'shock_date'
                      or str(r.get('wave')) in keep]
        for report in reports:
            if report.get('site') == 'shock_date':
                _warn_shock_date(report)


def _record_shock_date(report, *, emit=True):
    """Use the date ledger for cache and worker transport and retain the filter.

    A bundled wave script files all rounds. Only the consuming process knows
    which logical rounds to re-emit. Nonanswers are counted but stay quiet.
    """
    _dates._file_datetime_report(report)
    if emit and _SHOCK_CONSUMER.get() != report['country']:
        _warn_shock_date(report)


def _warn_shock_date(report):
    bad = report['out_of_range']
    early = report['outside_window']
    if not (bad or early):
        return
    kind = report['kind']
    message = []
    if bad:
        message.append(f'{bad} recorded {kind}(s) cannot be one and are served NA')
    if early:
        message.append(f'{early} recorded {kind}(s) precede the recall window '
                       f"starting in {report['window_start']} and are kept")
    if report['sentinel']:
        message.append(f"{report['sentinel']} don't-know answer(s) are NA")
    warnings.warn(f"{report['country']} shocks {report['wave']} (GH #1957). "
                  + '. '.join(message) + '.', ShockDateWarning, stacklevel=3)


def shock_component(values, *, country, wave, column, month_labels=None,
                    unknown_labels=None, sentinels=None, earliest=None,
                    wave_folder=None, error=ValueError, emit=True):
    """Parse one Year or Month without rolling, imputing or losing its sibling.

    ``wave`` is one wave label or a sequence with one label per value.
    ``earliest`` maps waves with sourced recall windows to the first possible
    calendar year. Dates before it remain in the series. A survey can supply
    its own month vocabulary (None as a value indicates a known nonanswer).
    """
    if column not in ('Year', 'Month'):
        raise ValueError(f'Unknown shock calendar component {column!r}')
    kind = column.lower()
    labels = _MONTHS if month_labels is None else month_labels
    # Keep this vocabulary visible to the build fingerprint. Some instruments
    # supply an empty set and use only their own month labels.
    if unknown_labels is None:
        unknown_labels = _DONT_KNOW
    if sentinels is None:
        sentinels = (9999,) if column == 'Year' else ()
    waves = [wave] * len(values) if isinstance(wave, str) else wave
    reports = {}
    limits = {}
    result = []
    for value, w in zip(values, waves, strict=True):
        if w not in reports:
            start = (earliest or {}).get(w) if column == 'Year' else None
            limits[w] = (1000, _last_year(w)) if column == 'Year' else (1, 12)
            reports[w] = dict(
                country=country, table='shocks', site='shock_date', column=column,
                kind=kind, calendar='gregorian', wave=str(w), wave_folder=wave_folder or str(w),
                n=0, parsed=0, missing=0, sentinel=0, out_of_range=0, unparsed=0,
                ambiguous=0, incomplete=0, imputed_day=0, imputed_month=0,
                outside_window=0, window_start=start, examples={})
        report = reports[w]
        report['n'] += 1
        result.append(pd.NA)
        if pd.isna(value) or (isinstance(value, str) and not value.strip()):
            report['missing'] += 1
            continue
        raw = value
        if isinstance(value, str):
            key = value.strip().lower()
            if key in unknown_labels:
                report['sentinel'] += 1
                continue
            if column == 'Month' and key in labels:
                value = labels[key]
                if value is None:
                    report['sentinel'] += 1
                    continue
        try:
            if pd.api.types.is_bool(value) or (isinstance(value, str) and not re.fullmatch(
                    r'[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?',
                    value.strip())):
                raise ValueError
            number = float(value)
        except (ValueError, TypeError):
            raise error(f'{country} shocks: unrecognised {kind} value {raw!r} '
                        '(GH #1957)') from None
        if number in sentinels:
            report['sentinel'] += 1
            continue
        low, high = limits[w]
        if not number.is_integer() or not low <= number <= high:
            report['out_of_range'] += 1
            continue
        result[-1] = int(number)
        report['parsed'] += 1
        if report['window_start'] is not None and number < report['window_start']:
            report['outside_window'] += 1
    for report in reports.values():
        _record_shock_date(report, emit=emit)
    return pd.array(result, dtype='Int64')


def serve_shock_dates(frame, country, *, earliest=None, wave_folder=None, emit=True):
    """Parse the English month and year questions in Malawi and Tanzania."""
    for column in ('Year', 'Month'):
        if column not in frame:
            continue
        if 't' in frame.index.names:
            waves = frame.index.get_level_values('t')
        elif 't' in frame:
            waves = frame['t']
        else:
            raise ValueError(f'{country} shocks: a shock date needs its wave')
        frame[column] = shock_component(
            frame[column], country=country, wave=waves, column=column,
            earliest=earliest, wave_folder=wave_folder, emit=emit)
    return frame
