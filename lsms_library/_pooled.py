"""One country at a time, for a transform called on a pooled ``Feature()`` frame.

Household, plot and cluster ids, round labels, units and prices are local to a
country.  A transform that groups on ``(t, i)``, or takes a median over a frame,
therefore merges countries when the frame carries several.  :func:`per_country`
runs the unchanged function on each country's rows, so the result is the separate
calls' by construction; :func:`refuse_pooled` is for a result with no place for a
country.  A frame with no ``country`` never reaches either.

Ledger: ``.coder/ledger/pooled-country-transforms.md``.
"""
from __future__ import annotations

import warnings
from collections.abc import Mapping
from numbers import Number

import numpy as np
import pandas as pd


class UnmatchedCountryWarning(UserWarning):
    """A ``{country: declaration}`` names a country the frame has no row of.

    That entry declares nothing, so a misspelt name would leave its country without
    its declaration and say nothing.  A record for more countries than the frame
    holds (a slice of a ``Feature`` frame) lands here too, and is harmless.
    """


def has_country(frame) -> bool:
    """Does *frame* say which country each row is from (index level or column)?"""
    return ('country' in (frame.index.names or [])
            or 'country' in getattr(frame, 'columns', ()))


def country_codes(frame, what):
    """``(codes, labels)`` of the rows' countries, labels sorted; null or blank raises."""
    values = (frame.index.get_level_values('country')
              if 'country' in (frame.index.names or []) else frame['country'])
    codes, labels = pd.factorize(values, sort=True)
    if (codes < 0).any() or any(not str(c).strip() for c in labels):
        raise ValueError(f"{what}: country labels must be non-null and non-blank; "
                         "supply each row's country or split into country-less frames")
    return codes, [str(c) for c in labels]


def is_pooled(frame, what) -> bool:
    """Does *frame* hold the rows of more than one country?"""
    return has_country(frame) and len(country_codes(frame, what)[1]) > 1


def refuse_pooled(frame, what, why) -> None:
    """Raise on a frame of several countries: the result cannot name one."""
    if has_country(frame):
        labels = country_codes(frame, what)[1]
        if len(labels) > 1:
            raise ValueError(f"{what}: the frame holds {len(labels)} countries "
                             f"({', '.join(labels[:5])}{', ...' if len(labels) > 5 else ''}), "
                             f"and {why}.  Select one country first, e.g. "
                             f"frame.xs({labels[0]!r}, level='country').")


def one_country_input(value, country, labels, name, what, *, required=True):
    """*country*'s share of a side input (a table, a price list, a definition).

    Keyed by country (a ``country`` index level, or a mapping whose keys are the
    frame's countries), its own entry is returned.  A plain one passes through for
    a single country.  For several, a plain one is refused where it holds one
    country's data (*required*), and applied to each where it is a definition.
    """
    if value is None:
        return None
    if isinstance(value, (pd.DataFrame, pd.Series)):
        if 'country' in (value.index.names or []):
            held = value.index.get_level_values('country').astype(str)
            if country not in set(held):
                raise ValueError(f"{what}: {name}= has no rows for {country!r}")
            out = value[np.asarray(held == country)]
            return (out.droplevel('country') if out.index.nlevels > 1
                    else out.reset_index(drop=True))
    elif isinstance(value, Mapping) and labels and set(labels) <= {str(k) for k in value}:
        return {str(k): v for k, v in value.items()}[country]
    if required and len(labels) > 1:
        raise ValueError(_whose(labels, name, what))
    return value


def _carried(value, inherited) -> bool:
    try:
        return type(value) is type(inherited) and bool(value == inherited)
    except (TypeError, ValueError):
        return False


def is_record(value) -> bool:
    """Is *value* a declared record of the form ``{country: declaration}``?

    A plain unit table maps labels to numbers and plain no-kg cells are a list of
    pairs, so a mapping to anything but numbers can only be keyed by country,
    whatever the labels are.  ``None`` for a country declares nothing.
    """
    return (isinstance(value, Mapping) and bool(value)
            and not any(isinstance(v, (Number, str)) for v in value.values()))


def _check_record(value, labels, name, what):
    """Refuse a plain declaration for several countries; report names not in the frame."""
    if is_record(value):
        absent = [str(c) for c in value if c not in labels]
        if absent and labels:
            warnings.warn(
                f"{what}: {name}= names {', '.join(map(repr, absent))}, but the frame has no "
                f"rows for that name (it holds {', '.join(labels)}).  "
                "Such an entry declares nothing; check the spelling.",
                UnmatchedCountryWarning, stacklevel=4)
    elif value and len(labels) > 1:
        raise ValueError(_whose(labels, name, what))


def _whose(labels, name, what):
    return (f"{what}: the frame holds {len(labels)} countries and {name}= does not say "
            "which one it is for; key it by country, or call one country at a time")


def per_country(fn, frame, *, rows=False, data=(), definitions=(),
                records=(), absent=(), served=None, what=None, **kwargs):
    """``fn(frame, **kwargs)`` for each country of *frame*, put back together.

    ``rows=False``: *fn* reduces.  It sees a country-less frame, and the results
    are concatenated in country order with ``country`` as the first index level.
    ``rows=True``: *fn* returns one row per input row.  It sees the rows with
    their country, and the result keeps the input's row order and index.

    *data* and *definitions* name the *kwargs* that :func:`one_country_input`
    resolves (refused, or shared, when they name no country).  ``attrs`` that *fn*
    wrote become ``{country: value}``; those it only passed on stay as they were.
    *records* names those that declare something for some countries only
    (:func:`is_record`); a country the record does not name has none.
    *served* masks the rows *fn* returns, with ``rows=True``, when it leaves some out.
    *absent* names columns whose presence *fn* branches on: one that is all NA for a
    country, which is how ``Feature`` fills a column its table lacks, is taken out
    of that country's rows.
    A country for which *fn* returns no row contributes none.  An error names the
    country it arose in.
    """
    what = what or fn.__name__.lstrip('_')
    codes, labels = country_codes(frame, what)
    named = 'country' in (frame.index.names or [])
    inherited = dict(frame.attrs)
    if not rows:
        if 'country' in getattr(frame, 'columns', ()):
            frame = frame.drop(columns='country')
        if named:
            frame = (frame.droplevel('country') if frame.index.nlevels > 1
                     else frame.reset_index(drop=True))
    for name in records:
        _check_record(kwargs[name], labels, name, what)
    parts, places, written = {}, [], {}
    for k, country in enumerate(labels):
        place = np.flatnonzero(codes == k)
        contiguous = place[-1] - place[0] + 1 == len(place)
        part = frame.iloc[slice(place[0], place[-1] + 1) if contiguous else place]
        part = part.drop(columns=[c for c in absent
                                  if c in part.columns and part[c].isna().all()])
        part.attrs = {**inherited, 'country': country}
        given = dict(kwargs)
        for name in records:
            given[name] = (given[name].get(country) if is_record(given[name])
                           else given[name] or None)
        for name in (*data, *definitions):
            given[name] = one_country_input(given[name], country, labels, name, what,
                                            required=name in data)
        try:
            got = fn(part, **given)
        except Exception as exc:
            exc.add_note(f"{what}: raised for country {country!r}")
            raise
        for key, value in got.attrs.items():
            if key != 'country' and not (key in inherited and _carried(value, inherited[key])):
                written.setdefault(key, {})[country] = value
        got = got.copy(deep=False)
        got.attrs = {}
        parts[country] = got
        places.append(place if served is None else place[served[place]])
    if not labels:
        # Run once for the empty schema. There is no country to select from a
        # record or a pooled side table. Passing either back to a row-wise
        # function with the country level intact would dispatch here again.
        for name in records:
            if is_record(kwargs[name]):
                kwargs[name] = None
        if rows:
            for name in data:
                side = kwargs[name]
                if isinstance(side, (pd.DataFrame, pd.Series)) and has_country(side):
                    country_codes(side, what)
                    kwargs[name] = None
        else:
            # Reducers already dropped the country level. Pass an empty
            # country-dropped slice of each country-bearing side table so
            # schema metadata such as valuation_geo_levels survives even when
            # the side table carries multiple countries.
            for name in data:
                side = kwargs[name]
                if isinstance(side, (pd.DataFrame, pd.Series)) and has_country(side):
                    country_codes(side, what)
                    empty_side = side.iloc[0:0]
                    if isinstance(empty_side, pd.DataFrame) and 'country' in empty_side.columns:
                        empty_side = empty_side.drop(columns='country')
                    if 'country' in (empty_side.index.names or []):
                        empty_side = (
                            empty_side.droplevel('country')
                            if empty_side.index.nlevels > 1
                            else empty_side.reset_index(drop=True)
                        )
                    kwargs[name] = empty_side
        out = fn(frame, **kwargs)
        return out if rows else _under_country(out)
    if rows:
        out = pd.concat(list(parts.values()))
        order = np.concatenate(places)
        if not (order[1:] > order[:-1]).all():
            out = out.iloc[np.argsort(order)]
    else:
        held = {c: p for c, p in parts.items() if len(p)}
        out = (pd.concat(held, names=['country']) if held
               else _under_country(next(iter(parts.values()))))
    out.attrs = {k: v for k, v in inherited.items() if k != 'country' and k not in written}
    out.attrs.update(written)
    return out


def _under_country(empty):
    """A 0-row result with ``country`` as its first index level."""
    index = empty.index
    levels = [index.get_level_values(n) for n in range(index.nlevels)]
    out = empty.copy(deep=False)
    out.index = pd.MultiIndex.from_arrays([pd.Index([], dtype='str'), *levels],
                                          names=['country', *index.names])
    return out
