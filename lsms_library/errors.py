"""Shared exception types for lsms_library.

Kept dependency-free (a leaf module) so both ``country`` and ``feature`` can
import it without a circular reference.
"""
from __future__ import annotations


class CrosswalkFormatError(RuntimeError):
    """A present crosswalk JSON cannot safely represent its identifier maps."""


class DeclaredWaveConfigError(RuntimeError):
    """A declared wave's table build failed with a configuration KeyError.

    Retains RuntimeError compatibility without treating this contextual
    failure as a bare RuntimeError eligible for legacy derived fallback.
    """


class LabelUnavailableError(KeyError):
    """A country cannot honour a ``labels=X`` relabeling request.

    Raised by :meth:`Country._relabel_j` when the country has no food-label
    table, or its table lacks the requested column (e.g. ``labels='Aggregate'``
    against an EHCVM country that only curates ``Original Label``).

    Subclasses :class:`KeyError` so existing ``except KeyError`` handlers -- and
    direct ``Country(...).food_*(labels=...)`` callers -- keep catching it
    unchanged.  ``Feature`` catches it *specifically* to degrade gracefully:
    drop the country with one aggregated warning plus a ``df.attrs`` marker,
    rather than conflating a country that simply never curated the label with a
    genuine per-country build failure (a malformed table, a real bug, ...).
    """


class UnitsUnavailableError(ValueError):
    """A country cannot honour a ``units=X`` request on a derived food table.

    Raised by :func:`lsms_library.transformations.food_prices_from_acquired`
    when the requested basis needs a column the country's ``food_acquired``
    does not carry -- ``Price`` for ``units='kgprice'`` / ``'unitprice'`` (the
    instrument records no unit price), ``Expenditure`` / ``Quantity`` for the
    ``*value`` modes.  Before GH #828 the ``*price`` case returned an empty
    ``(0, 1)`` frame silently, so "the survey never asks a price" looked
    exactly like "a filter dropped every row", and ``Feature`` concatenated
    the empties.

    The twin of :class:`LabelUnavailableError` for ``units=``: ``Feature``
    catches it *specifically* and drops the country with one aggregated
    warning plus ``df.attrs['units_unavailable']`` (Contract B), rather than
    conflating it with a genuine build failure.  Subclasses :class:`ValueError`
    -- what the ``*value`` modes raised for a missing column before -- so
    existing ``except ValueError`` handlers keep catching it.

    Attributes: ``country`` (``None`` until :class:`~lsms_library.Country`
    names it), ``units``, ``missing`` (the absent column names) and
    ``table``.
    """

    def __init__(self, *, units: str, missing, country: str | None = None,
                 table: str = 'food_prices'):
        self.units = units
        self.missing = list(missing)
        self.country = country
        self.table = table
        who = f"{country}: " if country else ""
        super().__init__(
            f"{who}{table}(units={units!r}) needs {self.missing} on "
            f"food_acquired, which {country or 'this country'} does not carry "
            f"-- the survey records no such column, so this basis cannot be "
            f"served (not an empty result: there is nothing to compute it "
            f"from).  Use a mode whose inputs are present."
        )

    def for_country(self, country: str) -> "UnitsUnavailableError":
        """The same error, naming *country* (raised by ``Country``)."""
        return type(self)(units=self.units, missing=self.missing,
                          country=country, table=self.table)


class PeriodUnavailableError(ValueError):
    """A country cannot honour a ``period=`` request for some of its waves.

    Raised by :func:`lsms_library.recall.to_period` (and so by
    ``Country(...).food_expenditures(period=...)`` /
    ``food_quantities(period=...)``) when the frame holds a wave ``t`` whose
    recall window is not established: no record, ``basis='not-recorded'`` or
    another weak rung, a window that varies inside the wave
    (``within_wave_variation``), or a record missing ``recall_days`` /
    ``n_asks``.  GH #851 Phase II.

    The third member of the Contract B family, after
    :class:`LabelUnavailableError` and :class:`UnitsUnavailableError`:
    ``Country`` raises, ``Feature`` catches it *specifically* and degrades --
    at the grain of the WAVE, not the country: it consumes the same call's
    private continuation for the full unconverted postprocessed result,
    converts the rows of the ``convertible`` waves and drops unknown cells, with one
    aggregated warning and ``df.attrs['period_unavailable']``.  Subclasses
    :class:`ValueError` for the same reason ``UnitsUnavailableError`` does.

    Attributes: ``country``, ``period``, ``table``, ``unavailable`` (a
    ``{t: reason}`` dict) and ``convertible`` (the sorted ``t`` values in the
    same frame whose window IS established -- pass them as ``waves=`` to get
    the converted subset).
    """

    def __init__(self, *, country: str, period: str, table: str,
                 unavailable: dict, convertible):
        self.country = country
        self.period = period
        self.table = table
        self.unavailable = dict(unavailable)
        self.convertible = sorted(convertible)
        why = "; ".join(f"{t}: {r}" for t, r in sorted(self.unavailable.items()))
        hint = (f"Pass waves={self.convertible!r} to convert those, or omit "
                f"period= to get the recorded window."
                if self.convertible else
                "No wave of this frame converts; omit period= to get the "
                "recorded window.")
        super().__init__(
            f"{country}: {table}(period={period!r}) needs each wave's recall "
            f"window, and it is not established for "
            f"{len(self.unavailable)} wave(s) -- {why}.  Nothing was "
            f"converted: scaling only the known waves would return one "
            f"column on two clocks.  {hint}  See ll.recall({country!r}).")


class UnregisteredCountryError(ValueError):
    """``Country(name)`` named a directory that is not a registered country.

    A country is REGISTERED when its directory under ``countries_root()``
    carries a ``_/data_scheme.yml`` -- exactly the set
    :func:`lsms_library.countries` returns.  A directory without one is staged
    microdata nobody has wired up yet (Bulgaria, Nicaragua, ... -- GH #915): it
    declares no tables, so a ``Country`` built on it could only fail later and
    further from the cause.  ``Country()`` therefore refuses it here, by
    decision (@ligon, 2026-10-18).

    Code that legitimately operates on a directory *being built* --
    acquisition (``data_access.discover_waves``), provenance stamping
    (``scripts/backfill_wave_provenance.py``), cache maintenance and other
    scaffolding -- passes ``Country(name, allow_unregistered=True)``.

    Subclasses :class:`ValueError` -- what ``Country()`` raises for a name with
    no directory at all -- so existing ``except ValueError`` handlers keep
    catching it.  Attributes: ``country`` (the name) and ``path`` (the
    directory, whose ``_/data_scheme.yml`` is missing).
    """

    def __init__(self, country: str, path):
        self.country = country
        self.path = path
        super().__init__(
            f"{country!r} is a directory under {path.parent} but not a "
            f"registered country: it has no _/data_scheme.yml, so it declares "
            f"no tables and is not in lsms_library.countries().  (Staged "
            f"microdata that has not been wired up yet; see the add-feature "
            f"skill.)  Code operating on a directory being built -- "
            f"acquisition, provenance stamping, scaffolding -- may pass "
            f"Country({country!r}, allow_unregistered=True)."
        )


class CountryInputGenerationError(Exception):
    """An ordinary Country result could not be bound to its starting inputs.

    A refusal to publish is not a missing source or an invitation to try a
    legacy producer.
    """


class WaveInputGenerationError(Exception):
    """A YAML Wave build could not stay bound to its starting inputs.

    Not a RuntimeError, ValueError or OSError: a build refusal must not be
    taken as a cache-write warning, missing source or legacy-fallback cue.
    """


class WaveWorkerError(Exception):
    """A wave's build failed in a parallel worker and its exception could not cross back.

    ``_parallel_waves`` carries pickled bytes and reconstructs the exception in the
    parent relay.  A class in a by-path or child-only module may not load there
    (GH #1524 / #1591), and a worker the OOM killer took has none to return.
    This carries the original class
    name and the text instead; the worker's traceback is in the exception's notes.

    Subclasses ``Exception``, not ``RuntimeError``: it stands for a failure of unknown kind,
    so nothing may read it as "this wave has no table" or retry it as a legacy build.
    ``original_type`` is the name of the class that was raised.
    """

    def __init__(self, message, original_type=None):
        super().__init__(message)
        self.original_type = original_type


class LostWaveError(Exception):
    """A rebuild ended without an answer for a requested wave that declares the table.

    The wave is neither in the recorded coverage nor in the frame, so nobody
    knows whether it has rows: its file was removed while this process was
    building (another process on the same data root), or its script succeeded
    without writing it.  Serving the table without it would read as "the survey
    has no rows here" (GH #1748).

    Subclasses ``Exception``, not a builtin the derived-table paths take for a
    failed build (GH #1532).  Attributes: ``country``, ``table``, ``waves``.
    """

    def __init__(self, message, country=None, table=None, waves=()):
        super().__init__(message)
        self.country = country
        self.table = table
        self.waves = tuple(waves)


class FoodExpenditureCoverageWarning(UserWarning):
    """Explicit total-basis expenditures still lack values for observed acquisitions."""
