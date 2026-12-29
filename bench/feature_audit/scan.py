#!/usr/bin/env python
"""Deterministic wide-net scanner for the cross-country Feature() audit.

Phases 0-2 of the Feature-audit workflow (see ``bench/feature_audit/README.md``).
This script does *no* agentic judgement: it builds every ``Feature('foo')`` (and
a per-feature grid of ``Feature('foo')(**kwargs)``), runs the existing
``diagnostics.is_this_feature_sane`` per country plus a set of cross-country
*assembly invariants*, and writes one JSON record per check to ``results.jsonl``.

The warn/fail/error subset of that file is the candidate-finding list that the
agentic triage + red-team phases (the Workflow script) consume.  Every record
carries a stable ``fingerprint`` so the filing phase can dedup against GitHub.

Design notes
------------
* **No silent caps.**  Every (feature, country, kwargs) cell we *skip* is logged
  with a reason, so "covered everything" never reads as a lie.
* **Flag, don't judge.**  Row-count mismatches, ~100% NaN under a units mode,
  and reaggregation total drift are emitted as ``warn`` with the numbers
  attached.  Whether each is a real bug or by-design (units' documented
  "no silent fallback", the GH#501 additive-collapse, no-microdata countries)
  is the red-team's call, not ours.
* Couples to a few private helpers in ``lsms_library.feature`` /
  ``lsms_library.diagnostics`` (canonical index levels, property-feature set).
  Acceptable for an internal bench tool; they are stable within the repo.

Usage
-----
    # smoke test: one feature, two countries, warm cache
    python bench/feature_audit/scan.py --features food_prices \
        --countries Uganda Malawi --out /tmp/fa_smoke.jsonl

    # full deterministic sweep (heavy; cold for authority -> from a neutral CWD)
    LSMS_NO_CACHE=1 python bench/feature_audit/scan.py --features canonical \
        --out bench/feature_audit/results/$(date +%F)/results.jsonl
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import sys
import time
import traceback
import warnings
from collections import Counter
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from multiprocessing import TimeoutError as MPTimeoutError, get_context
from typing import Any, Callable

# Pin per-process numerical thread pools to 1 BEFORE importing numpy/pandas.
# With N parallel build workers we want N cores doing N independent country
# builds, NOT one country fanning a BLAS op across all cores (oversubscription).
# setdefault: respect an explicit override from the environment.
for _v in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
           "NUMEXPR_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"):
    os.environ.setdefault(_v, "1")
# Same reasoning one level up (GH #797, eca580d6): a cold country build now
# fans its WAVES out over a fork pool by default, sized per process from the
# cgroup-visible CPU count -- so N scan workers would each open up to N
# wave workers.  This pool already uses the cores across countries; keep
# each country's build serial unless the caller says otherwise.
os.environ.setdefault("LSMS_BUILD_WORKERS", "1")

import numpy as np
import pandas as pd

import lsms_library as ll
import lsms_library.country as _country_module
from lsms_library import diagnostics, quantity_audit
from lsms_library.diagnostics import (
    is_this_feature_sane,
    load_feature,
    _PROPERTY_FEATURES,
)
from lsms_library.feature import (
    _ADDITIVE_MEASURE_COLUMNS,
    _all_known_features,
    _canonical_index_levels,
    _level_aliases,
    _DERIVED_SOURCE,
)
from lsms_library.quantity_audit import (QuantityImplausibleWarning, ReportedKgFactorPriceWarning,
                                         SurveyKgPriceWarning)
from lsms_library.errors import FoodExpenditureCoverageWarning
from lsms_library.missing_codes import SuspectCodeWarning, ValueLabelWarning
from lsms_library.build_transforms import GrainConflict, GrainConflictWarning
from lsms_library.country import (GrainCollapseError, GrainCollapseWarning, LabelAmbiguousWarning,
                                  grain_reports)
from lsms_library.null_index_audit import NullIndexKeyWarning, null_index_reports
from lsms_library.sampling import ClusterIdentityWarning, sampling_reports
from lsms_library.transformations import VALUATION_GEO_LEVELS, ValuationLadderWarning
from lsms_library.unknown_age_audit import UnknownAgeWarning

# ---------------------------------------------------------------------------
# Scope: which features, and which kwargs to vary per feature
# ---------------------------------------------------------------------------

# Curated canonical set (registered tables in data_info.yml Index Info + the
# runtime-derived tables).  `--features all` widens to _all_known_features().
CANONICAL_FEATURES = [
    "household_roster",
    "household_characteristics",
    "cluster_features",
    "sample",
    "food_acquired",
    "food_expenditures",
    "food_prices",
    "food_quantities",
    "plot_features",
    "crop_production",
    "plot_labor",
    "plot_inputs",
    "interview_date",
    "shocks",
    "assets",
    "individual_education",
]

# Per-feature kwarg grid for Phase 2.  Each entry is ONE forwarded-kwarg call;
# the no-kwarg baseline is always exercised in Phase 1b.  Kept deliberately
# narrow to the documented "interesting" axes (units modes, Aggregate relabel,
# market widening, an age-cut) rather than a full Cartesian product.
#
# Which kwargs a table takes (GH #1906).  `Feature.__call__` forwards a kwarg
# when `inspect.signature` of the country's method names it, but every
# generated table method has the SAME signature -- (waves, market, labels,
# age_cuts, units, volume_as_mass, currency, numeraire, basis, valuation,
# period), measured on all 29 non-property tables -- so the signature alone
# cannot tell where an option applies. Country and Feature share
# `_check_table_kwargs` for table-gated options and their values (GH #1911).
# The API gates include `age_cuts` only on roster-derived
# tables; `units` / `volume_as_mass` only food_prices / food_quantities;
# `basis` / `valuation` only food_expenditures (valuation needs
# basis='total'); `period` only recall.PERIOD_TABLES (food_expenditures,
# food_quantities); `currency` / `numeraire` only monetary tables; scalar
# `labels` relabels `j` from the FOOD crosswalk (`_relabel_j`); `market` on
# any table carrying (i, t) or (t, v). Feature refuses shared-gate violations
# before building a country; Phase 2 records the error as `kwarg_build`.
# The entries marked GH #1906 stay inside those gates and exercise code
# paths no earlier entry reached.
KWARG_GRID: dict[str, list[dict[str, Any]]] = {
    "food_prices": (
        [{"units": u} for u in ("kgvalue", "unitvalue", "kgprice", "unitprice")]
        + [{"labels": "Aggregate"}, {"market": "Region"}]
    ),
    "food_quantities": (
        [{"units": u} for u in ("kgs", "units")]
        + [{"labels": "Aggregate"}, {"market": "Region"}]
        # GH #1906: recall-window conversion (GH #851) -- PeriodUnavailableError
        # Contract-B degrade, attrs['period'].  One PERIOD_TABLES member per
        # derivation transform; food_expenditures has the other.
        + [{"period": "week"}]
        # GH #1906: volume units left in their own unit instead of read as
        # mass.  The default True is what every other food entry runs; the
        # flag feeds food_kg_factors, which food_prices shares, so one table
        # suffices.
        + [{"volume_as_mass": False}]
    ),
    "food_expenditures": [
        {"labels": "Aggregate"}, {"market": "Region"},
        # GH #1906: basis='total' serves produced / in-kind rows the default
        # basis='purchased' drops; valuation= then values them (median-price
        # rung, the geographic ladder via cluster_features).  Neither ran.
        {"basis": "total"},
        {"basis": "total", "valuation": "median_price"},
        # GH #2147: the opt-in purchase-gap rung, under the default basis
        # (it values purchased rows, which basis='purchased' keeps).
        {"valuation": "purchase_gap_median"},
        # GH #1906: see food_quantities.
        {"period": "week"},
        # GH #1906: currency conversion (conversion.convert via interview
        # dates); every other entry runs the LCU default.  A missing factor
        # surfaces as kwarg_all_nan.
        {"numeraire": "PPP-2017"},
    ],
    "food_acquired": [{"labels": "Aggregate"}],
    "assets": [
        {"labels": "Aggregate"},
        # GH #1906: numeraire on a NON-food monetary registry (Value,
        # Purchase Price), where food_expenditures exercises the derived-food
        # seed in currency._DEFAULT_MONETARY.
        {"numeraire": "PPP-2017"},
    ],
    # no leading 0 in age_cuts: a leading 0 is deprecated and just emits a
    # warning for every country (565-sweep cluster C023, a harness artifact).
    "household_characteristics": [{"age_cuts": [5, 15, 60]}, {"market": "Region"}],
    "household_roster": [{"market": "Region"}],
    # GH #1906: market= on a table with no `i`: only the cluster-level (t, v)
    # fallback of _add_market_index can label it.
    "cluster_features": [{"market": "Region"}],
    # GH #1906: market= on a tall household table whose canonical index omits
    # `v` -- the path that must v-join and drop_duplicates on (i, t) before
    # the cluster merge (the k^2 Cartesian guard in _add_market_index).
    "shocks": [{"market": "Region"}],
    # The remaining canonical household/plot tables previously had no grid
    # entry. Use the common geographic option, not FOOD labels on crop codes.
    **{table: [{"market": "Region"}] for table in (
        "sample", "crop_production", "plot_features", "plot_inputs", "plot_labor",
        "interview_date", "individual_education",
    )},
    # GH #1906: scalar labels= on a registered (non-derived) table without
    # `i`.  Its `j` is the food vocabulary (harmonize_food in the Niger and
    # Malawi scripts), so the food crosswalk applies; crop-coded items pass
    # through and are reported as labels_unmatched.  Not added to
    # crop_production / plot_inputs / nonfood_expenditures, whose `j` is not
    # the food crosswalk's (a harness artifact).
    "community_prices": [{"labels": "Aggregate"}, {"market": "Region"}],
}

# Kwargs that transform VALUES (not just labels or shape): a column that goes
# ~100% NaN under one of them is the "no silent fallback" contract or a bug.
_VALUE_KWARGS = ("units", "numeraire", "period", "basis", "valuation", "volume_as_mass")

# GH #1986. Follow the registered additive contracts. The derived food
# tables each carry one of the source measures. Prices are never additive.
_LABEL_MEASURES = {
    **_ADDITIVE_MEASURE_COLUMNS,
    "food_quantities": ("Quantity",),
    "food_expenditures": ("Expenditure",),
}

# Countries with no source microdata in the repo (CLAUDE.md "Countries Without
# Microdata").  Their per-feature builds don't fail fast -- they spin in
# fallback paths (Armenia's "manual aggregation", Nepal's make loop) -- so one
# of them stalls the whole feature.  Skipped up front and logged transparently.
# Override with --include-no-microdata.
NO_MICRODATA = {"Nepal", "Armenia"}

# Hard ceiling on a single country build (seconds).  A legitimate cold
# food_acquired build for a big country is minutes, so this is generous; it only
# trips on a genuine hang, after which the straggler worker is force-killed.
DEFAULT_BUILD_TIMEOUT = 600

# Substrings that classify a captured warning into an issue class + a quick
# "expected?" hint for triage.  (severity, expected_by_default)
WARNING_TAXONOMY: list[tuple[str, str, bool]] = [
    ("cross-country index collapsed", "B", False),   # GH#325 assembly defect
    ("does not accept", "A", True),                  # kwarg not supported by a country
    ("No data for", "A", True),                      # empty per-country frame
    ("Failed to load", "A", True),                   # per-country build error (often no-microdata)
    ("duplicate", "B", False),                       # GH#323 dup-collapse
    # Null-content audit (lsms_library.null_read_audit).  Class C: nothing
    # throws, the shape is right, and only a human can say whether the emptiness
    # is a mis-parse, an unwired column, or a survey that genuinely never asked.
    ("100% NULL", "C", False),
    ("are 100% NULL", "C", False),
]


# Most specific class first: price warnings are also quantity warnings.
# Site Q messages can contain survey row identities. Do not pass their text to
# Finding.detail, which cluster.py forwards as an example for issue filing.
# Either class can also mean that its screen failed to run.
# The warning itself gives counts only (GH #2354), so say which call has the rows.
_SITE_Q_ROWS = ("For the rows, repeat the read and call "
                "lsms_library.quantity_audit.quantity_reports() in the same process.")
# No report is filed when the screen itself failed, so that call returns nothing.
_SITE_Q_FAILED = ("This Site Q screen could not run, so quantity_reports() has no rows "
                  "from it and nothing is known about the values it checks. For the "
                  "full error, repeat the read with LSMS_QUANTITY_DETAIL=1.")
_SITE_Q_WARNING_TAXONOMY: tuple[tuple[type[Warning], str, str], ...] = (
    # GH #1970: a subclass of SurveyKgPriceWarning (GH #1755), so it must sit
    # ahead of its parent or it is filed as survey_kg_price.
    (ReportedKgFactorPriceWarning, "reported_kg_factor_price",
     "Site Q reported crop KgFactor versus sale-price screen warned (GH #1755). "
     + _SITE_Q_ROWS),
    (SurveyKgPriceWarning, "survey_kg_price",
     "Site Q survey-kilogram versus sale-price screen warned. " + _SITE_Q_ROWS),
    (QuantityImplausibleWarning, "quantity_implausible",
     "Site Q quantity plausibility screen warned. " + _SITE_Q_ROWS),
)

# GH #1906: the other report-ledger guards' warnings, classified by TYPE the
# same way, in every phase: (class, check, severity, fixed detail).  Their
# text never reaches Finding.detail.  Two of them can carry survey row
# identities: a GrainConflictWarning names "Offending groups e.g. [...]", and
# a replayed reduce_to_agreed report reaches the reader as a
# GrainCollapseWarning with the same examples.  The other two are routed the
# same way so that one rule covers the family and their long prose does not
# fragment clusters.  The structured numbers come from the ledger drains
# below (`*_report` checks), where a report was filed for the cell.  The
# warning finding is kept unconditionally, because the warning is the only
# signal for a NESTED table (household_roster's v-join reads sample()), a
# derived table whose reports are filed under its source, or an audit that
# could not run.
#
# Severities keep what WARNING_TAXONOMY gave the same text: a grain collapse
# message says "Duplicates on a declared index" -> B; Site I and Site C
# matched no needle -> C.
_LEDGER_WARNING_TAXONOMY: tuple[tuple[type[Warning], str, str, str], ...] = (
    (NullIndexKeyWarning, "null_index_key", "C",
     "Site I declared-index NaN-key screen (or the market= m-label screen) "
     "warned. Counts are in a null_index_report record where a report was "
     "filed for this cell; otherwise inspect the local warning."),
    (ClusterIdentityWarning, "cluster_identity", "C",
     "Site C cluster-identity screen warned: `v` crosses a wave boundary where "
     "it is not the same cluster id. Boundaries are in a cluster_identity_report "
     "record where a report was filed for this cell; otherwise inspect the "
     "local warning."),
    (GrainCollapseWarning, "grain_collapse", "B",
     "Grain-collapse audit warned (GH #323). Counts are in a grain_report "
     "record where a report was filed for this cell; otherwise inspect the "
     "local warning. Its text is withheld: it can name offending index groups."),
    (GrainConflictWarning, "grain_conflict", "C",
     "reduce_to_agreed(on_conflict='na') blanked conflicted cells (GH #868). "
     "Inspect the local warning; its text is withheld because it names "
     "offending index groups."),
    # Not a ledger guard, but its text can quote an exception verbatim:
    # Country._valuation_geo warns "cluster_features is unavailable ({exc!r})".
    # Since GH #2157 only an absence reaches that warning (FileNotFoundError,
    # or an undeclared cluster_features); a GrainConflict from Benin/Togo's
    # reduce_to_agreed(on_conflict='raise') now propagates, and _build
    # withholds it.  The text stays withheld in case a path names a cell.
    # Reached by the food_expenditures(basis='total', valuation=...) grid entry.
    (ValuationLadderWarning, "valuation_ladder", "C",
     "food_expenditures(valuation=...) ran its geographic price ladder on fewer "
     "rungs than v -> District -> Region -> national (see metrics.variant). "
     "Inspect the local warning; its text is withheld because it can quote an "
     "exception that names offending index groups."),
    # GH #1970: the missing-value code guard (GH #1983, #2155).  A tier-C code
    # was counted, not decoded; its message is "<C>/<table>/<wave>/<file>/<var>:
    # ...", so the table is read from the prefix.  The counts are in the
    # missing_codes_report record drained from the frame's attrs.
    (SuspectCodeWarning, "suspect_code", "C",
     "A suspect (tier C) missing-value code reached a read and was counted, not "
     "decoded (GH #1983). Counts are in a missing_codes_report record where the "
     "frame carries one; otherwise inspect the local warning."),
)

# GH #1970: warnings that DISCLOSE a documented behaviour rather than report a
# defect, classified by type like the families above: (class, check,
# severity, expected, fixed detail).  `expected=True` is the by-design hint.
# A decision file's stated value label that matches no cell is a config
# finding (expected=False).
_DISCLOSURE_WARNING_TAXONOMY: tuple[tuple[type[Warning], str, str, bool, str], ...] = (
    (FoodExpenditureCoverageWarning, "food_expenditure_coverage", "C", True,
     "food_expenditures(basis='total') served observed acquisitions that still "
     "have no value (GH #828; values unchanged). Counts by wave and role are in "
     "a food_expenditure_coverage_report record."),
    (UnknownAgeWarning, "unknown_age_members", "C", True,
     "household_characteristics left out members whose age is unknown (GH #2023; "
     "no count changed). Counts by wave are in attrs['unknown_age_members']."),
    (LabelAmbiguousWarning, "labels_ambiguous", "C", True,
     "labels= renamed j values whose Preferred Label has more than one target in "
     "the crosswalk; each is served the last row's target (GH #787, ruling R15 "
     "a). Counts are in a labels_ambiguous_report record."),
    (ValueLabelWarning, "value_label", "C", False,
     "A missing-code decision's stated value label matched no cell while the "
     "column holds label text nothing explains (GH #1983). Inspect the local "
     "warning."),
)

# Fixed library phrases that say WHICH ValuationLadderWarning fired, read
# from the message (never copied): (phrase, variant).
_VALUATION_VARIANTS: tuple[tuple[str, str], ...] = (
    ("cluster_features is unavailable", "geo_unavailable"),
    ("price ladder degraded", "ladder_degraded"),
    ("resolved to nothing", "rung_unresolved"),
)


def _valuation_metrics(msg: str) -> dict[str, Any]:
    """Variant, the missing rungs (library vocabulary only) and, for an
    unavailable cluster_features, the exception's CLASS name."""
    out: dict[str, Any] = {"variant": next(
        (v for phrase, v in _VALUATION_VARIANTS if phrase in msg), None)}
    m = re.search(r"not available in cluster_features: (\[[^\]]*\])", msg)
    if m:
        out["missing_rungs"] = [r for r in VALUATION_GEO_LEVELS if repr(r) in m.group(1)]
    m = re.search(r"cluster_features is unavailable \(([A-Za-z_][A-Za-z0-9_]*)\(", msg)
    if m:
        out["exception"] = m.group(1)
    return out

#: Marker the Site I, Site C and Site Q screens put in the warning they issue when
#: the audit itself failed (no report is filed then).
_AUDIT_FAILED_MARKER = "could not run"

#: GH #2039: the fixed phrase ``country._format_grain_report`` opens a
#: ``kind='cells_blanked'`` report with.  A cold ``reduce_to_agreed(
#: on_conflict='na')`` warns ``GrainConflictWarning``; the SAME report replayed
#: from a parquet stamp warns ``GrainCollapseWarning`` (both classes pinned by
#: tests/test_gh868_reduce_to_agreed_ledger.py).  The harness grades by the
#: report's kind, so a blanked cell is ``grain_conflict`` C on both paths, and a
#: destructive collapse stays ``grain_collapse`` B.
_GRAIN_BLANKED_PHRASE = "reduce_to_agreed(on_conflict='na') on ("


def _classify_warning(msg: str) -> tuple[str, bool]:
    for needle, sev, expected in WARNING_TAXONOMY:
        if needle.lower() in msg.lower():
            return sev, expected
    return "C", False  # unknown warning -> treat as a silent-corruption candidate


# ---------------------------------------------------------------------------
# Finding record
# ---------------------------------------------------------------------------

@dataclass
class Finding:
    phase: str
    feature: str
    check: str
    status: str                       # pass | warn | fail | error
    country: str | None = None        # None => cross-country assembly
    kwargs: dict[str, Any] = field(default_factory=dict)
    severity: str | None = None       # A (loud) | B (assembly) | C (silent semantic)
    expected: bool | None = None      # provisional "by-design?" hint for triage
    detail: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def fingerprint(self) -> str:
        kw = ",".join(f"{k}={self.kwargs[k]}" for k in sorted(self.kwargs))
        return f"{self.feature}|{self.country or 'ALL'}|{kw}|{self.check}"

    def to_record(self) -> dict[str, Any]:
        rec = asdict(self)
        rec["fingerprint"] = self.fingerprint
        return rec


# ---------------------------------------------------------------------------
# Warning-capturing build helper
# ---------------------------------------------------------------------------

class _CellDeadlineExpired(BaseException):
    """Unwind a timed-out cell without entering data-error fallbacks."""


@contextmanager
def _cell_deadline(seconds):
    """Bound a sequential audit cell on POSIX, including in a feature worker."""
    if not hasattr(signal, "setitimer"):
        yield
        return

    def expired(_signum, _frame):
        raise _CellDeadlineExpired

    previous_handler = signal.signal(signal.SIGALRM, expired)
    previous_delay, previous_interval = signal.setitimer(signal.ITIMER_REAL, seconds)
    started = time.monotonic()
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if previous_delay:
            elapsed = time.monotonic() - started
            signal.setitimer(signal.ITIMER_REAL, max(1e-6, previous_delay - elapsed),
                             previous_interval)


def _build(fn: Callable[[], Any]) -> tuple[Any, list[warnings.WarningMessage], str | None, float]:
    """Run *fn*, returning (result, warnings, error_repr, seconds).

    Keep warning classes through classification, but don't serialize the raw
    capture. A build exception is returned as ``error_repr`` so one bad cell
    can't abort the sweep.
    """
    t0 = time.perf_counter()
    result = None
    err = None
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        try:
            with quantity_audit._site_q_strict_audit_summary():
                result = fn()
        except Exception as e:  # noqa: BLE001 - sweep must continue
            if isinstance(e, _WITHHELD_ERRORS):
                err = f"{type(e).__name__}: {_WITHHELD_NOTE}"
            else:
                err = _withhold_guard_text(f"{type(e).__name__}: {e}")
    return result, captured, err, time.perf_counter() - t0


# Guard exceptions whose message can name survey row identities ("Offending
# groups e.g. [...]"), so their text never reaches a result file (GH #1906).
# GrainConflict is raised BY DEFAULT -- reduce_to_agreed(on_conflict='raise')
# -- not only under a strict lever; GrainCollapseError is LSMS_GRAIN_STRICT's,
# and a replayed cells_blanked report carries the same examples.  Matched by
# class in `_build`, and by name in a warning that quotes one (Feature's
# "Failed to load <t> for <C>: GrainConflict: ...") or quotes its repr
# (`Country._valuation_geo`: "cluster_features is unavailable
# (GrainConflict('...Offending groups e.g. [...]'))").  Either form is cut from
# the class name to the end of the message.  The strict errors of Sites I and
# C carry counts and curated notes only, and stay verbatim.
_WITHHELD_ERRORS = (GrainConflict, GrainCollapseError)
_WITHHELD_NOTE = ("message withheld by the audit harness (it can name offending "
                  "index groups); rerun the call locally")
_WITHHELD_RE = re.compile(
    r"\b(" + "|".join(c.__name__ for c in _WITHHELD_ERRORS) + r")(?:: |\().*", re.S)


def _withhold_guard_text(text: str) -> str:
    """*text* cut after any withheld guard exception's class name, whether it
    is quoted as ``Class: message`` or as ``Class('message')``."""
    return _WITHHELD_RE.sub(lambda m: f"{m.group(1)}: {_WITHHELD_NOTE}", text)


def _country_pattern(country: str) -> re.Pattern:
    """Where a library warning names the country it is about.

    Every form is anchored on a delimiter, because country names share
    prefixes (Ethiopia / EthiopiaRHS, Tanzania / Tanzania_Kegera, Serbia /
    Serbia and Montenegro):

    * ``Country/table...`` and ``Country: ...`` -- the audit sites (Sites
      B/R/I/C, grain, market-index) and the v-join warnings; ``Country/wave``
      after a space anywhere ("Data scheme does not contain <t> for
      Albania/2008");
    * ``Failed to load <table> for Country: ...`` and ``No data for <table>
      in Country`` -- ``Feature.__call__``'s per-country catch;
    * ``<table>: Country's method does not accept ...`` -- its kwarg filter;
    * ``.../countries/Country/...`` -- a path, e.g. "Makefile not found".
    """
    e = re.escape(country)
    return re.compile(
        rf"^{e}:|(?:^|\s){e}/|\bfor {e}:|\bin {e}\s*$|: {e}'s method does not accept"
        rf"|/countries/{e}/")


def _attribute_country(msg: str, candidates: list[str] | None) -> str | None:
    """The one candidate country *msg* names, else None.

    Used for the Phase 1b/2 assembly warnings, where several countries are
    built in one call.  Ambiguity (two candidates named) is left None rather
    than guessed.  Only the country NAME is taken from the message, never any
    of its text, so this is safe for the Site Q / grain warnings whose text
    may carry survey row identities.
    """
    if not candidates or not msg:
        return None
    hits = {c for c in candidates if _country_pattern(c).search(msg)}
    return hits.pop() if len(hits) == 1 else None


def _warnings_to_findings(
    phase: str, feature: str, captured: list[warnings.WarningMessage],
    kwargs: dict[str, Any], *, country: str | None = None,
    candidates: list[str] | None = None,
) -> list[Finding]:
    """Turn captured warnings into findings.

    ``country`` -- the country being built (Phase 1a, one country per build):
    every finding is attributed to it.  ``candidates`` -- the countries an
    assembly call built (Phases 1b/2): a finding is attributed to the one
    country its message names (:func:`_attribute_country`), else left None.
    Cross-country warnings (the pooled-population warning, the aggregated
    ``labels=`` / ``units=`` unavailability warnings) name no single country
    and stay None.
    """
    out = []
    for warning in captured:
        msg = str(warning.message)
        who = country if country is not None else _attribute_country(msg, candidates)
        typed = _typed_warning_finding(phase, feature, warning.category, msg, who, kwargs)
        if typed is not None:
            out.append(typed)
            continue
        sev, expected = _classify_warning(msg)
        out.append(Finding(
            phase=phase, feature=feature, country=who, check="runtime_warning",
            status="warn", kwargs=dict(kwargs), severity=sev,
            expected=expected, detail=_withhold_guard_text(msg),
        ))
    return out


def _warned_table(msg: str, who: str | None) -> str | None:
    """The table a ``Country/table...`` warning is about, read from its prefix
    only when that prefix names the attributed country (else None)."""
    if who is None:
        return None
    m = re.match(rf"{re.escape(who)}/([A-Za-z_][A-Za-z0-9_]*)", msg)
    return m.group(1) if m else None


def _typed_warning_finding(phase: str, feature: str, category: type, msg: str,
                           who: str | None, kwargs: dict[str, Any]) -> Finding | None:
    """A Site Q or ledger-guard warning as its own check, or None.

    Classified by the warning's TYPE, never its text, and its text is never
    copied: see ``_SITE_Q_WARNING_TAXONOMY`` / ``_LEDGER_WARNING_TAXONOMY``.
    A ledger-guard finding records, in ``metrics``, the table its message
    prefix names and whether the message says the audit could not run --
    a table name and a fixed library phrase, nothing from the survey.
    """
    for cls, check, detail in _SITE_Q_WARNING_TAXONOMY:
        if issubclass(category, cls):
            failed = _AUDIT_FAILED_MARKER in msg
            return Finding(
                phase=phase, feature=feature, country=who, check=check,
                status="warn", kwargs=dict(kwargs), severity="C",
                expected=False, detail=_SITE_Q_FAILED if failed else detail,
                metrics={"audit_failed": True} if failed else {},
            )
    if issubclass(category, GrainCollapseWarning) and _GRAIN_BLANKED_PHRASE in msg:
        category = GrainConflictWarning         # GH #2039: a replayed blanked cell
    for cls, check, severity, detail in _LEDGER_WARNING_TAXONOMY:
        if issubclass(category, cls):
            metrics: dict[str, Any] = {"table": _warned_table(msg, who)}
            if check == "grain_conflict":
                metrics["kind"] = "cells_blanked"
            if _AUDIT_FAILED_MARKER in msg:
                metrics["audit_failed"] = True
            if check == "valuation_ladder":
                metrics.update(_valuation_metrics(msg))
            return Finding(
                phase=phase, feature=feature, country=who, check=check,
                status="warn", kwargs=dict(kwargs), severity=severity,
                expected=False, detail=detail, metrics=metrics,
            )
    for cls, check, severity, expected, detail in _DISCLOSURE_WARNING_TAXONOMY:
        if issubclass(category, cls):
            if _AUDIT_FAILED_MARKER in msg:     # not a disclosure: nothing was counted
                return Finding(
                    phase=phase, feature=feature, country=who, check=check,
                    status="warn", kwargs=dict(kwargs), severity=severity,
                    expected=False, metrics={"audit_failed": True},
                    detail="The count this check reports could not run; nothing is "
                           "known about it here. Inspect the local warning.")
            return Finding(
                phase=phase, feature=feature, country=who, check=check,
                status="warn", kwargs=dict(kwargs), severity=severity,
                expected=expected, detail=detail,
            )
    return None


# ---------------------------------------------------------------------------
# Report-ledger drains (GH #1906): Site I, Site C and grain collapse.
#
# The structured twins of the typed warnings above, the same pattern as
# `_null_read_findings` for Site B.  Each ledger is process-wide and keyed by
# (country, table); every value copied out is WHITELISTED -- counts, wave
# labels, level/column names, vocabulary words -- so a report field that
# holds survey row identities (a grain report's `examples`) or exception text
# (`unauditable`) can never reach a result file.
#
# Where to drain:
# * Phase 1a -- the cell's own (country, feature) reports, minus the two
#   assembly-only sites below (a Feature-level collapse, a market= m label).
# * Phases 1b/2 -- ONLY the assembly-only sites, and only reports whose
#   content was not already in the ledger before the build: the per-country
#   reports re-filed by every warm read were drained in 1a, and a Feature-level
#   report identical to the baseline's is not repeated under every kwarg.
# ---------------------------------------------------------------------------

_ASSEMBLY_SITES: dict[str, frozenset[str]] = {
    "grain": frozenset({"Feature._harmonize_country_frame"}),
    "null_index": frozenset({"market-index"}),
}

_REPORT_CHECKS: dict[str, tuple[str, str]] = {      # kind -> (check, severity)
    "null_index": ("null_index_report", "C"),
    "cluster_identity": ("cluster_identity_report", "C"),
    "grain": ("grain_report", "B"),
}


def _ledger_reports(country: str | None = None,
                    table: str | None = None) -> list[tuple[str, dict]]:
    """``(kind, report)`` from the three ledgers; a failing accessor gives []."""
    out: list[tuple[str, dict]] = []
    for kind, accessor in (("null_index", null_index_reports),
                           ("cluster_identity", sampling_reports),
                           ("grain", grain_reports)):
        try:
            out += [(kind, r) for r in accessor(country=country, table=table)
                    if isinstance(r, dict)]
        except Exception:                               # noqa: BLE001
            continue
    return out


def _blanked_reports() -> list[dict]:
    """The grain ledger's ``kind='cells_blanked'`` reports (GH #2039)."""
    try:
        return [r for r in grain_reports()
                if isinstance(r, dict) and r.get("kind") == "cells_blanked"]
    except Exception:                                   # noqa: BLE001
        return []


def _blanked_snapshot() -> set[int]:
    return {id(r) for r in _blanked_reports()}


def _attribute_blanked(findings: list[Finding], snapshot: set[int]) -> None:
    """GH #2039: a cold ``grain_conflict`` finding takes the (country, table) of
    the ``cells_blanked`` report its reducer filed during the same build -- the
    pair the replayed warning names in its prefix.  The reports considered are
    those filed during the build (``snapshot`` was taken before it), else, for a
    finding already attributed to a country, that country's reports in the
    ledger (an identical report filed earlier is not filed twice).  Left
    unattributed unless they name exactly one pair.  Only the country and table
    names are copied.
    """
    pending = [f for f in findings if f.check == "grain_conflict" and not f.metrics.get("table")]
    if not pending:
        return
    every = _blanked_reports()
    new = [r for r in every if id(r) not in snapshot]
    for f in pending:
        pool = [r for r in new if f.country is None or r.get("country") == f.country]
        if not pool and f.country is not None:
            pool = [r for r in every if r.get("country") == f.country]
        pairs = {(r.get("country"), r.get("table")) for r in pool}
        if len(pairs) == 1:
            c, t = pairs.pop()
            f.country = f.country or (None if c is None else str(c))
            f.metrics["table"] = None if t is None else str(t)


def _is_assembly_report(kind: str, report: dict) -> bool:
    return report.get("site") in _ASSEMBLY_SITES.get(kind, ())


def _report_key(kind: str, report: dict) -> str:
    return kind + "|" + json.dumps(report, sort_keys=True, default=str)


def _ledger_snapshot() -> set[str]:
    """Content keys of the assembly-site reports already filed."""
    return {_report_key(k, r) for k, r in _ledger_reports() if _is_assembly_report(k, r)}


def _int(x: Any) -> int | None:
    try:
        return None if x is None else int(x)
    except (TypeError, ValueError):
        return None


def _quantity_records(country: str | None) -> list[dict]:
    try:
        return quantity_audit.quantity_reports(country=country)
    except Exception:                                   # noqa: BLE001
        return []


def _quantity_snapshot(country: str | None = None) -> set[int]:
    # The accessor returns the live, deduplicated ledger entries. Do not
    # serialize their potentially large, restricted offender lists to diff them.
    return {id(report) for report in _quantity_records(country)}


def _quantity_findings(phase: str, feature: str, snapshot: set[int], *,
                       country: str | None = None,
                       kwargs: dict[str, Any] | None = None) -> list[Finding]:
    """Export only summaries of Site Q reports first filed during this build."""
    findings = []
    for r in _quantity_records(country):
        if id(r) in snapshot:
            continue
        # The called feature and the screened source table may differ (for
        # example food_prices reading food_acquired). Keep both scopes.
        metrics = {k: r[k] for k in ("site", "table", "column", "direction", "wave")
                   if k in r}
        metrics.update({k: _int(r[k]) for k in ("rows", "n_judged", "n_implausible")
                        if k in r})
        detail = (f"Site Q {metrics.get('table')}/{metrics.get('column')} "
                  f"({metrics.get('wave')}, {metrics.get('direction')}): "
                  f"{metrics.get('n_implausible')} flagged of {metrics.get('rows')} rows")
        findings.append(Finding(
            phase=phase, feature=feature, country=r.get("country") or country,
            check="quantity_report", status="warn", severity="C",
            expected=False, kwargs=dict(kwargs or {}), detail=detail, metrics=metrics,
        ))
    return findings


def _wave_counts(d: Any) -> dict[str, int] | None:
    if not isinstance(d, dict):
        return None
    return {str(w): _int(n) for w, n in d.items()}


def _str_list(xs: Any) -> list[str] | None:
    if not isinstance(xs, (list, tuple)):
        return None
    return [str(x) for x in xs]


def _null_index_metrics(r: dict) -> dict[str, Any]:
    levels = [{"level": str(f.get("level")), "n_nan": _int(f.get("n_nan")),
               "waves": _wave_counts(f.get("waves")),
               "households": _wave_counts(f.get("households"))}
              for f in (r.get("findings") or []) if isinstance(f, dict)]
    m = {"site": r.get("site"), "table": r.get("table"), "rows": _int(r.get("rows")),
         "levels": levels}
    if r.get("column") is not None:
        m["column"] = str(r.get("column"))
    return m


def _null_index_detail(m: dict) -> str:
    total = sum(f["n_nan"] or 0 for f in m["levels"])
    names = [f["level"] for f in m["levels"]]
    waves = sorted({w for f in m["levels"] for w in (f["waves"] or {})})
    if m["site"] == "market-index":
        return (f"{m['table']}(market={m.get('column')!r}): {total:,} of "
                f"{m['rows'] or 0:,} row(s) kept with m NA (no market label) in "
                f"{len(waves)} wave(s) (site market-index)")
    return (f"{m['table']}: declared index level(s) {names} carried {total:,} "
            f"NaN key(s) in {len(waves)} wave(s), of {m['rows'] or 0:,} row(s) "
            f"(site {m['site']})")


_MEASUREMENT_KEYS = ("linked_households", "households_changed",
                     "households_changed_net_of_movers", "clusters_renumbered")


def _cluster_metrics(r: dict) -> dict[str, Any]:
    bounds = []
    for b in r.get("boundaries") or []:
        if not isinstance(b, dict):
            continue
        meas = b.get("measurement")
        if isinstance(meas, dict):
            meas = {**{k: _int(meas.get(k)) for k in _MEASUREMENT_KEYS if k in meas},
                    "not_applicable": _str_list(meas.get("not_applicable")),
                    "source_type": meas.get("source_type"),
                    "confidence": meas.get("confidence")}
        else:
            meas = None
        bounds.append({k: (str(b.get(k)) if b.get(k) is not None else None)
                       for k in ("from", "to", "cluster_id_continuity",
                                 "household_continuity", "source_type", "confidence")}
                      | {"in_frame": bool(b.get("in_frame")), "measurement": meas})
    return {"table": r.get("table"), "waves": _str_list(r.get("waves")),
            "boundaries": bounds}


def _cluster_detail(m: dict) -> str:
    waves = m["waves"] or []
    span = f"{waves[0]} .. {waves[-1]}" if waves else "?"
    bounds = "; ".join(f"{b['from']} -> {b['to']}: {b['cluster_id_continuity']}"
                       for b in m["boundaries"])
    return (f"{m['table']}: `v` is not a comparable cluster id across "
            f"{len(m['boundaries'])} wave boundary(ies) in waves {span} ({bounds})")


def _grain_metrics(r: dict) -> dict[str, Any]:
    m: dict[str, Any] = {
        "site": r.get("site"), "table": r.get("table"),
        "wave": None if r.get("wave") is None else str(r.get("wave")),
        "kind": r.get("kind"), "levels": _str_list(r.get("levels")),
        "rows": _int(r.get("rows")), "dropped": _int(r.get("dropped")),
        "destroyed": _int(r.get("destroyed")),
        "conflicting_groups": _int(r.get("conflicting_groups")),
        "nan_key_rows": _int(r.get("nan_key_rows")),
        "missing_levels": _str_list(r.get("missing_levels")),
        "unauditable": bool(r.get("unauditable")),
        "from_cache": bool(r.get("from_cache")),
    }
    if r.get("kind") == "cells_blanked":
        cols = r.get("columns")
        m.update(cells_blanked=_int(r.get("cells_blanked")), groups=_int(r.get("groups")),
                 collapsed_rows=_int(r.get("collapsed_rows")),
                 columns={str(c): _int(n) for c, n in cols.items()}
                 if isinstance(cols, dict) else None)
    if "additive" in r:
        m["additive"] = bool(r.get("additive"))
    if r.get("additive_reconciled") is not None:
        m["additive_reconciled"] = _str_list(r.get("additive_reconciled"))
    return m


def _grain_detail(m: dict) -> str:
    where = m["table"] + (f"/{m['wave']}" if m["wave"] else "")
    levels = ", ".join(m["levels"] or [])
    if m["kind"] == "cells_blanked":
        return (f"{where}: reduce_to_agreed blanked {m.get('cells_blanked') or 0:,} "
                f"cell(s) in {m['conflicting_groups'] or 0:,} of "
                f"{m.get('groups') or 0:,} group(s) on ({levels})")
    bits = [f"{where}: collapse on ({levels}) destroyed {m['destroyed'] or 0:,} of "
            f"{m['rows'] or 0:,} row(s) ({m['conflicting_groups'] or 0:,} "
            f"conflicting tuple(s)); {m['nan_key_rows'] or 0:,} NaN-key row(s) "
            f"deleted"]
    if m["unauditable"]:
        bits.append(f"UNAUDITABLE, {m['dropped'] or 0:,} row(s) dropped")
    if m["missing_levels"]:
        bits.append(f"declared level(s) {m['missing_levels']} absent")
    bits.append(f"site {m['site']}")
    return "; ".join(bits)


_REPORT_FORMATTERS = {
    "null_index": (_null_index_metrics, _null_index_detail),
    "cluster_identity": (_cluster_metrics, _cluster_detail),
    "grain": (_grain_metrics, _grain_detail),
}


def _ledger_findings(phase: str, feature: str, *, country: str | None = None,
                     snapshot: set[str] | None = None,
                     kwargs: dict[str, Any] | None = None) -> list[Finding]:
    """Structured findings from the Site I / Site C / grain ledgers.

    ``snapshot is None`` (Phase 1a): every report filed for (``country``,
    ``feature``) except the assembly-only sites.  Otherwise (Phases 1b/2):
    every assembly-site report not in ``snapshot`` (``_ledger_snapshot()``
    taken before the build), attributed to the report's own country.
    """
    if snapshot is None:
        if country is None:
            return []
        pairs = [(k, r) for k, r in _ledger_reports(country, feature)
                 if not _is_assembly_report(k, r)]
    else:
        pairs = [(k, r) for k, r in _ledger_reports()
                 if _is_assembly_report(k, r) and _report_key(k, r) not in snapshot]
    out = []
    for kind, r in pairs:
        to_metrics, to_detail = _REPORT_FORMATTERS[kind]
        try:
            metrics = to_metrics(r)
            detail = to_detail(metrics)
        except Exception as e:                          # noqa: BLE001
            metrics, detail = {}, f"{kind} report could not be summarised: {type(e).__name__}"
        check, severity = _REPORT_CHECKS[kind]
        if kind == "grain" and r.get("kind") == "cells_blanked":
            # GH #2039: a blanked cell is not row loss; the same grade as the
            # cold GrainConflictWarning, from a cold or a replayed report.
            check, severity = "grain_conflict_report", "C"
        out.append(Finding(
            phase=phase, feature=feature, country=r.get("country") or country,
            check=check, status="warn", kwargs=dict(kwargs or {}),
            severity=severity, expected=False, detail=detail, metrics=metrics,
        ))
    return out


# ---------------------------------------------------------------------------
# GH #1970: reports a served frame carries in its attrs, drained into
# structured findings beside the typed warnings above.  Every value copied out
# is WHITELISTED -- counts, wave labels, vocabulary words -- so the
# labels_ambiguous example dict and the coverage source locators never reach a
# result file.  Phase 1a drains the Country frame's own source reads
# (missing_codes); Phase 2 the reports a kwarg produces.
# ---------------------------------------------------------------------------

_COVERAGE_COUNTS = ("acquisition_rows", "input_value_present", "input_zero",
                    "observed_missing_input", "imputed", "imputed_from_input_zero",
                    "remaining_unvalued")
_AMBIGUITY_COUNTS = ("n_ambiguous", "n_values", "rows", "n_table_ambiguous")
PHASE_1A_ATTRS = ("missing_codes",)
PHASE_2_ATTRS = ("food_expenditure_coverage", "labels_ambiguous", "units_unavailable")


def _word(x: Any) -> str | None:
    return None if x is None else str(x)


def _coverage_metrics(waves: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for wave, cell in (waves.items() if isinstance(waves, dict) else ()):
        if not isinstance(cell, dict):
            continue
        roles = {}
        for role, rec in (cell.get("roles") or {}).items():
            if not isinstance(rec, dict):
                continue
            source = rec.get("source") if isinstance(rec.get("source"), dict) else {}
            roles[str(role)] = ({k: _int(rec.get(k)) for k in _COVERAGE_COUNTS}
                                | {"value_question": _word(source.get("value_question"))})
        out[str(wave)] = {"result": _word(cell.get("result")), "roles": roles}
    return out


def _ambiguity_metrics(r: dict) -> dict[str, Any]:
    m: dict[str, Any] = {"labels": _word(r.get("labels")), "column": _word(r.get("column"))}
    m.update({k: _int(r.get(k)) for k in _AMBIGUITY_COUNTS})
    try:
        m["row_share"] = float(r.get("row_share"))
    except (TypeError, ValueError):
        m["row_share"] = None
    return m


def _attrs_findings(phase: str, feature: str, result: Any, keys: tuple[str, ...], *,
                    country: str | None = None,
                    kwargs: dict[str, Any] | None = None) -> list[Finding]:
    """Structured findings from the ``attrs`` reports named in *keys*."""
    attrs = getattr(result, "attrs", None)
    if not isinstance(attrs, dict):
        return []
    out: list[Finding] = []

    def add(check, who, detail, metrics, *, status="warn", severity="C", expected=True):
        out.append(Finding(phase=phase, feature=feature, country=who, check=check,
                           status=status, kwargs=dict(kwargs or {}), severity=severity,
                           expected=expected, detail=detail, metrics=metrics))

    if "food_expenditure_coverage" in keys:
        for who, waves in (attrs.get("food_expenditure_coverage") or {}).items():
            m = {"waves": _coverage_metrics(waves)}
            roles = sorted({r for c in m["waves"].values() for r in c["roles"]})
            left = sum(rec["remaining_unvalued"] or 0 for c in m["waves"].values()
                       for rec in c["roles"].values())
            add("food_expenditure_coverage_report", str(who),
                f"basis='total': {left:,} served acquisition(s) with a positive quantity "
                f"remain unvalued in {len(m['waves'])} wave(s), role(s) {roles} "
                f"(GH #828 disclosure)", m)
    if "labels_ambiguous" in keys:
        report = attrs.get("labels_ambiguous") or {}
        # Flat on a Country frame, {country: report} on a Feature frame.
        per = ({country: report} if isinstance(report, dict) and "n_ambiguous" in report
               else report)
        for who, r in (per.items() if isinstance(per, dict) else ()):
            if not isinstance(r, dict):
                continue
            m = _ambiguity_metrics(r)
            share = "?" if m["row_share"] is None else f"{m['row_share']:.1%}"
            add("labels_ambiguous_report", _word(who),
                f"labels={m['labels']!r} (column {m['column']!r}): {m['n_ambiguous']} of "
                f"{m['n_values']} j value(s) have more than one crosswalk target, on "
                f"{m['rows'] or 0:,} row(s) ({share}); served by row order (R15 a)", m)
    if "units_unavailable" in keys:
        names = attrs.get("units_unavailable")
        if isinstance(names, (list, tuple)) and names:
            add("units_unavailable", None,
                "Feature reported countries without the food_acquired column this "
                "units= mode needs (GH #828 Contract B; dropped from the assembly)",
                {"countries": sorted(str(n) for n in names)})
    if "missing_codes" in keys:
        for who, r in (attrs.get("missing_codes") or {}).items():
            if not isinstance(r, dict):
                continue
            by_tier = {str(k): _int(v) for k, v in (r.get("by_tier") or {}).items()}
            by_meaning = {str(k): _int(v) for k, v in (r.get("by_meaning") or {}).items()}
            m = {"cells": _int(r.get("cells")), "variables": _int(r.get("variables")),
                 "by_tier": by_tier, "by_meaning": by_meaning, "scope": _word(r.get("scope"))}
            suspect = bool(by_tier.get("C"))
            add("missing_codes_report", str(who),
                f"{m['cells'] or 0:,} source cell(s) held missing-value codes in "
                f"{m['variables'] or 0} variable(s) of the files read (by tier "
                f"{by_tier}; tier C counted, not decoded; GH #1983)", m,
                status="warn" if suspect else "pass",
                severity="C" if suspect else None, expected=not suspect)
    return out


def _null_read_findings(feature: str, country: str) -> list[Finding]:
    """Drain the null-content ledger for this (country, feature) into findings.

    The structured twin of the warning capture above.  ``null_read_audit`` files
    every finding in a process-wide ledger as well as warning, for exactly this
    reason: a warning is a string a downstream consumer has to re-parse, whereas
    a report dict carries the column, the scope and the wave list already
    separated.  Same pattern ``country.grain_reports()`` exists for.

    Only Site-B reports are drained here -- they are keyed by (country, table)
    and so attributable to this cell.  Site-R reports name a FILE, not a table,
    and are already captured as ``runtime_warning`` by ``_build``.
    """
    try:
        from lsms_library.null_read_audit import null_read_reports
        reports = null_read_reports(country=country, table=feature)
    except Exception:                                   # noqa: BLE001
        return []
    out = []
    for r in reports:
        waves = r.get("waves")
        out.append(Finding(
            phase="1a-sanity", feature=feature, country=country,
            check="null_content", status="warn", severity="C", expected=False,
            detail=(f"required declared column {r.get('column')!r} is 100% "
                    f"null " + (f"in wave(s) {waves}" if waves
                                else "across every wave")),
            metrics={"column": r.get("column"), "scope": r.get("scope"),
                     "waves": waves, "rows": r.get("rows")},
        ))
    return out


def _scale_findings(feature: str, country: str, df) -> list[Finding]:
    """GH #830: a wave whose monetary medians sit on another SCALE than its
    neighbours'.  Same machinery the coverage grader attaches as a
    ``warn: scale_ratio[...]`` note (``coverage_matrix.monetary_scale_breaks``);
    here it is a structured ``scale`` finding so it clusters by column and wave
    rather than being re-parsed out of the detail string.  Warn-only, severity
    C: the per-slice sanity checks are shape checks and grade such a wave
    `sane` (Uganda 2015-16 `Value_sold` / 100, GH #829).
    """
    try:
        from lsms_library.coverage_matrix import monetary_scale_breaks
        breaks = monetary_scale_breaks(df, country, feature)
    except Exception as e:                              # noqa: BLE001
        return [Finding(
            phase="1a-sanity", feature=feature, country=country, check="scale",
            status="error", severity="A", expected=False,
            detail=f"scale check failed: {type(e).__name__}: {e}",
        )]
    out = []
    for b in breaks:
        nbs = ", ".join(
            f"{nb}={m:,.0f} ({b['neighbour_forms'][nb]})"
            for nb, m, _ in b["neighbours"])
        out.append(Finding(
            phase="1a-sanity", feature=feature, country=country,
            check="scale", status="warn", severity="C", expected=False,
            detail=(f"{b['column']} median in wave {b['wave']} is {b['median']:,.0f} "
                    f"(n={b['n']}), {b['ratio']:.3g}x its comparable neighbour(s) "
                    f"{nbs} ({b['form']}; GH #830)"),
            metrics={"column": b["column"], "wave": b["wave"],
                     "median": b["median"], "n": b["n"], "ratio": b["ratio"],
                     "neighbours": b["neighbours"], "form": b["form"],
                     "neighbour_forms": b["neighbour_forms"]},
        ))
    return out


def _index_levels_excusing_joined_v(df, country: str, feature: str) -> dict | None:
    """Re-grade ``index_levels_match_scheme`` for a frame the framework v-joined.

    ``diagnostics._check_index_levels`` compares the served index with the
    country's ``data_scheme.yml``, which by rule does NOT declare ``v`` (CLAUDE.md
    "sample() and Cluster Identity"); ``Country._finalize_result`` then joins
    ``v`` from ``sample()``.  So every v-joined table warned "Extra index levels
    not in scheme: ['v']" (both phase-1a sanity records of the 2026-12-01
    household_roster smoke).

    Returns ``None`` when ``v`` is NOT excusable, leaving the check as
    diagnostics graded it.  Otherwise returns ``{"extra", "expected",
    "actual", "v_source"}`` with ``v`` removed from ``extra``; an empty
    ``extra`` means the warning was ``v`` alone.  ``v`` is excused only under
    the gate ``_finalize_result`` itself applies before joining: the frame
    carries ``i`` and ``t``, the table is not in ``_no_v_join_tables()``, the
    country declares ``sample``, and the scheme does not declare ``v``.  A
    ``v`` on a table the framework would NOT join it to (one baked into a wave
    parquet of a ``skip_extra`` table, say) still warns, as does any other
    extra level.

    Inside that gate a ``v`` BAKED into the parquet looks the same on the
    served frame, because ``_join_v_from_sample`` skips a frame that already
    carries ``v``.  The L2-country parquet tells them apart: it is written
    before ``_finalize_result``, so a joined ``v`` is absent from it and a
    baked one present (footer-only read, :func:`_v_in_l2_cache`).
    ``v_source`` is ``"joined"`` (the parquet has no ``v``: excused),
    ``"cached"`` (it has one: baked in, so the caller does NOT excuse it) or
    ``"unverified"`` (no readable parquet, e.g. a make-backend table: excused
    on the gate alone, and the record says so).

    Fixed here rather than in ``diagnostics``, whose check the coverage grader
    also runs on the same finalized frames.  There a warn changes no tier
    (``SanityReport.ok`` counts only ``fail``) but it is written into each
    cell's ``detail``.
    """
    names = list(df.index.names) if isinstance(df, pd.DataFrame) else []
    if "v" not in names:
        return None
    try:
        scheme = diagnostics._load_scheme(country)
        no_join = _country_module._no_v_join_tables()
    except Exception:                                   # noqa: BLE001
        return None
    expected = list(scheme.get(feature, {}).get("index", []) or [])
    joined = ("v" not in expected and "i" in names and "t" in names
              and feature not in no_join and "sample" in scheme)
    if not joined or any(e not in names for e in expected):
        return None
    cached = _v_in_l2_cache(country, feature)
    extra = [n for n in names if n not in expected and n != "v"]
    return {"extra": extra, "expected": expected, "actual": names,
            "v_source": {True: "cached", False: "joined", None: "unverified"}[cached]}


def _l2_cache_path(country: str, feature: str):
    from lsms_library.paths import data_root
    return data_root(country) / "var" / f"{feature}.parquet"


def _v_in_l2_cache(country: str, feature: str) -> bool | None:
    """Whether the L2-country parquet carries ``v`` (index or column), or None
    when there is no readable one.  Reads the footer only."""
    try:
        import pyarrow.parquet as pq
        return "v" in pq.read_schema(_l2_cache_path(country, feature)).names
    except Exception:                                   # noqa: BLE001
        return None


# ---------------------------------------------------------------------------
# Phase 1a -- per-country sanity (no kwargs)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _CountryRows:
    raw: int
    canonical: int | None


def _country_rows(result: pd.DataFrame, feature: str) -> _CountryRows:
    """Count native rows and observed canonical keys, including null keys."""
    index = result.index
    canonical = set(_canonical_index_levels(feature))
    if not canonical:
        return _CountryRows(len(index), len(index))

    names = list(index.names)
    if not canonical.issubset(names):
        aliases = _level_aliases(feature)
        names = [aliases.get(name, name) for name in names]
    if not canonical.issubset(names) or len(set(names)) != len(names):
        # The canonical view may need data from a value column, or the
        # country may have a legitimately reduced grain. Leave shape
        # diagnostics to the assembly checks rather than guessing a count.
        return _CountryRows(len(index), None)

    extra = [pos for pos, name in enumerate(names) if name not in canonical]
    keys = index.droplevel(extra) if extra else index
    return _CountryRows(len(index), len(keys.unique()))


def _scan_one_country(
    feature: str, name: str,
) -> tuple[list[Finding], str, _CountryRows | None]:
    """Build ONE (country, feature), run sanity, return (findings, name, rows).

    Module-level and never-raising so it is safe to ship to a ProcessPoolExecutor
    worker.  ``rows`` is None unless a non-empty DataFrame was built (it feeds the
    Phase-1b row-conservation invariant).  Side effect: populates the country's
    L2 cache, which is exactly the parallel cache-warming we want.
    """
    findings: list[Finding] = []
    try:
        quantity_before = _quantity_snapshot(name)
        blanked_before = _blanked_snapshot()
        result, captured, err, secs = _build(lambda: load_feature(ll.Country(name), feature))
        findings += _warnings_to_findings("1a-sanity", feature, captured, {}, country=name)
        _attribute_blanked(findings, blanked_before)
        findings += _quantity_findings("1a-sanity", feature, quantity_before, country=name)

        if err is not None:
            findings.append(Finding(
                phase="1a-sanity", feature=feature, country=name, check="build",
                status="error", severity="A", expected=False, detail=err,
                metrics={"seconds": round(secs, 2)},
            ))
            return findings, name, None

        if feature in _PROPERTY_FEATURES:
            # panel_ids / updated_ids return dicts -> record load, skip df checks.
            n = len(result) if hasattr(result, "__len__") else 0
            findings.append(Finding(
                phase="1a-sanity", feature=feature, country=name,
                check="build", status="pass", detail=f"property loaded ({n} entries)",
                metrics={"entries": n, "seconds": round(secs, 2)},
            ))
            return findings, name, None

        if not isinstance(result, pd.DataFrame) or result.empty:
            findings.append(Finding(
                phase="1a-sanity", feature=feature, country=name, check="build",
                status="fail", severity="A", expected=False,
                detail="empty / non-DataFrame result",
            ))
            return findings, name, None

        findings += _null_read_findings(feature, name)
        findings += _ledger_findings("1a-sanity", feature, country=name)
        findings += _attrs_findings("1a-sanity", feature, result, PHASE_1A_ATTRS, country=name)
        findings += _scale_findings(feature, name, result)

        report = is_this_feature_sane(result, name, feature, stage="finalized")
        for c in report.checks:
            if c.status == "pass":
                continue
            detail, metrics = c.message, {}
            if c.name == "index_levels_match_scheme" and c.status == "warn":
                excused = _index_levels_excusing_joined_v(result, name, feature)
                if excused is not None and excused["v_source"] == "cached":
                    # Baked into the parquet: diagnostics' warn stands.
                    detail = (f"{c.message} (`v` is in the cached L2 parquet: "
                              f"baked in by the build, not joined from sample())")
                    metrics = {"v_source": "cached"}
                elif excused is not None:
                    # Kept visible as an info record rather than dropped.
                    findings.append(Finding(
                        phase="1a-sanity", feature=feature, country=name,
                        check="index_levels_v_joined", status="pass",
                        detail=(f"`v` joined from sample() by _finalize_result "
                                f"(v_source={excused['v_source']}); not an extra "
                                f"index level"),
                        metrics={"v_source": excused["v_source"]},
                    ))
                    if not excused["extra"]:
                        continue        # `v` alone, joined by the framework
                    detail = (f"Extra index levels not in scheme: {excused['extra']}; "
                              f"expected: {excused['expected']}, actual: "
                              f"{excused['actual']} (`v` excused: joined from "
                              f"sample() by design)")
                    metrics = {"extra": excused["extra"], "v_joined": True,
                               "v_source": excused["v_source"]}
            findings.append(Finding(
                phase="1a-sanity", feature=feature, country=name, check=c.name,
                status=c.status, severity="B" if c.status == "fail" else "C",
                expected=False, detail=detail, metrics=metrics,
            ))
        return findings, name, _country_rows(result, feature)
    except Exception as e:  # noqa: BLE001 - a worker must never crash the pool
        findings.append(Finding(
            phase="1a-sanity", feature=feature, country=name, check="worker",
            status="error", severity="A", expected=False,
            detail=f"worker crashed: {type(e).__name__}: {e}",
        ))
        return findings, name, None


def phase1a_country_sanity(
    feature: str, countries: list[str], jobs: int = 1,
    build_timeout: int = DEFAULT_BUILD_TIMEOUT,
) -> tuple[list[Finding], dict[str, _CountryRows]]:
    """Build each country's table alone and run is_this_feature_sane.

    ``countries`` is assumed already filtered of no-microdata countries by the
    caller (``run``), since Phase 1b/2 share that filter.  With ``jobs > 1`` the
    per-country builds fan out across a ``multiprocessing`` pool — safe because
    v0.7.3 reads are lock-free (direct S3) and each country writes a distinct L2
    cache path, so concurrent builds of different countries don't contend.  Each
    build is bounded by ``build_timeout``: pool workers are terminated at
    cleanup, while a sequential cell is interrupted by an interval timer.

    Returns (findings, per_country_rowcount); the row counts feed the Phase-1b
    conservation invariant.
    """
    findings: list[Finding] = []
    rows: dict[str, _CountryRows] = {}
    targets = countries

    if jobs > 1 and len(targets) > 1:
        # fork: workers inherit the already-imported package + the BLAS=1 env,
        # so no re-import cost and no thread oversubscription.
        pool = get_context("fork").Pool(processes=min(jobs, len(targets)))
        try:
            ars = {c: pool.apply_async(_scan_one_country, (feature, c)) for c in targets}
            for c, ar in ars.items():
                try:
                    f_list, name, n = ar.get(timeout=build_timeout)
                    findings += f_list
                    if n is not None:
                        rows[name] = n
                except MPTimeoutError:
                    findings.append(Finding(
                        phase="1a-sanity", feature=feature, country=c,
                        check="build_timeout", status="error", severity="A",
                        expected=False,
                        detail=f"build exceeded {build_timeout}s — killed (likely hang)",
                    ))
                except Exception as e:  # noqa: BLE001 - worker died unexpectedly
                    findings.append(Finding(
                        phase="1a-sanity", feature=feature, country=c,
                        check="worker", status="error", severity="A", expected=False,
                        detail=f"worker died: {type(e).__name__}: {e}",
                    ))
        finally:
            pool.terminate()   # force-kill any straggler still spinning
            pool.join()
    else:
        for name in targets:
            try:
                with _cell_deadline(build_timeout):
                    f_list, _, n = _scan_one_country(feature, name)
            except _CellDeadlineExpired:
                findings.append(Finding(
                    phase="1a-sanity", feature=feature, country=name,
                    check="build_timeout", status="error", severity="A",
                    expected=False,
                    detail=f"country build interrupted after {build_timeout}s",
                ))
                continue
            findings += f_list
            if n is not None:
                rows[name] = n
    return findings, rows


# ---------------------------------------------------------------------------
# Phase 1b -- cross-country assembly invariants (no kwargs)
# ---------------------------------------------------------------------------

def _ambiguous_names(frame: pd.DataFrame) -> set:
    """Names that cannot identify one axis or column (GH #1986, ledger §4)."""
    counts = Counter([*frame.index.names, *frame.columns])
    return {key for key, count in counts.items() if count > 1}


def _assembly_invariants(
    phase: str, feature: str, result: Any, per_country_rows: dict[str, _CountryRows],
    kwargs: dict[str, Any], check_rows: bool = True,
) -> list[Finding]:
    """Cross-country assembly invariants.

    We deliberately do NOT assert exact index-name equality: ``Feature``
    legitimately widens the canonical index (a ``currency`` level for monetary
    tables under the default ``currency='index'``, an ``m`` level under
    ``market=``) and ``market`` drops ``v``.  Reproducing that logic here would
    just re-implement ``__call__``.  Instead we check the two things that are
    unambiguously wrong: an UNNAMED level (full or partial GH#325 collapse) and
    a MISSING canonical core level.
    """
    findings: list[Finding] = []
    canon = _canonical_index_levels(feature)

    # A positive Country build disappearing whole differs from a collapse
    # inside retained countries (ledger 1124-1125-feature-audit §3/§4).
    # An empty frame has no participants; a malformed nonempty index cannot
    # tell us which countries survived, so leave attribution unknown there.
    present = None
    if isinstance(result, pd.DataFrame):
        ambiguous = _ambiguous_names(result)
        if result.empty:
            present = set()
        elif "country" in result.index.names and "country" not in ambiguous:
            present = set(result.index.get_level_values("country"))
    if check_rows and not kwargs and present is not None:
        for country, rows in per_country_rows.items():
            if rows.raw > 0 and country not in present:
                findings.append(Finding(
                    phase=phase, feature=feature, country=country,
                    check="country_exclusion", status="warn", severity="B",
                    expected=False, kwargs=dict(kwargs),
                    detail=(f"{country} built {rows.raw} rows but is absent from "
                            "the baseline Feature() assembly"),
                    metrics={"country_rows": rows.raw, "dropped": rows.raw},
                ))

    if not isinstance(result, pd.DataFrame) or result.empty:
        findings.append(Finding(
            phase=phase, feature=feature, check="assembly_nonempty",
            status="fail", severity="B", expected=False, kwargs=dict(kwargs),
            detail="Feature() returned empty / non-DataFrame",
        ))
        return findings

    names = list(result.index.names)

    if "country" not in names:
        findings.append(Finding(
            phase=phase, feature=feature, check="missing_country_level",
            status="fail", severity="B", expected=False, kwargs=dict(kwargs),
            detail=f"Feature() index lacks required country level: {names}",
            metrics={"names": names, "nrows": len(result)},
        ))

    # (1) any unnamed index level -> full (GH#325) or partial collapse
    if None in names:
        findings.append(Finding(
            phase=phase, feature=feature, check="index_unnamed_level",
            status="fail", severity="B", expected=False, kwargs=dict(kwargs),
            detail=f"cross-country index has unnamed level(s): {names}",
            metrics={"names": names, "nrows": len(result)},
        ))

    # (2) a canonical core level went missing.  market= replaces `v` with `m`
    # on a HOUSEHOLD table only (`i` still identifies the row); on a
    # cluster-grain table (`v` without `i`) `v` is the unit and must survive
    # (GH #1909), so it is not excused there.
    core = set(canon)
    if kwargs.get("market") is not None and "i" in core:
        core.discard("v")
    missing = core - set(names)
    if missing:
        findings.append(Finding(
            phase=phase, feature=feature, check="missing_canonical_level",
            status="warn", severity="B", expected=False, kwargs=dict(kwargs),
            detail=f"canonical level(s) {sorted(missing)} absent from index {names}",
            metrics={"missing": sorted(missing), "names": names},
        ))

    # (3) market widening actually added m
    if kwargs.get("market") is not None:
        ok_m = "m" in names
        findings.append(Finding(
            phase=phase, feature=feature, check="market_adds_m",
            status="pass" if ok_m else "fail",
            severity=None if ok_m else "B", expected=None if ok_m else False,
            kwargs=dict(kwargs),
            detail=f"m in index = {ok_m}; index = {names}",
        ))

    # (4) Compare kept countries with their own distinct canonical keys.
    # A Country can serve visit detail that Feature deliberately collapses.
    if check_rows and not kwargs and per_country_rows and present is not None:
        counts = result.index.get_level_values("country").value_counts()
        for country, rows in per_country_rows.items():
            if country not in present or rows.canonical is None:
                continue
            got = int(counts[country])
            if got < rows.canonical:
                findings.append(Finding(
                    phase=phase, feature=feature, country=country,
                    check="row_conservation", status="warn", severity="B",
                    expected=False, kwargs=dict(kwargs),
                    detail=(f"assembled {got} rows < {rows.canonical} distinct "
                            f"canonical keys from {rows.raw} country rows"),
                    metrics={"assembled": got, "canonical_keys": rows.canonical,
                             "country_rows": rows.raw, "dropped": rows.canonical - got},
                ))

    # (5) columns that went entirely NaN after the concat
    for col in result.columns:
        if col not in ambiguous and result[col].isna().all():
            findings.append(Finding(
                phase=phase, feature=feature, country=None, check="all_nan_column",
                status="warn", severity="B", expected=False, kwargs=dict(kwargs),
                detail=f"column {col!r} is entirely NaN after assembly",
                metrics={"column": col},
            ))
    return findings


def _build_baseline(feature: str, countries: list[str], build_timeout: int):
    with _cell_deadline(build_timeout):
        return _build(lambda: ll.Feature(feature)(countries))


def _baseline_timeout(phase: str, feature: str, build_timeout: int) -> Finding:
    return Finding(
        phase=phase, feature=feature, check="assembly_timeout",
        status="error", severity="B", expected=False,
        detail=f"baseline Feature build interrupted after {build_timeout}s",
    )


def phase1b_assembly(
    feature: str, countries: list[str], per_country_rows: dict[str, _CountryRows],
    build_timeout: int = DEFAULT_BUILD_TIMEOUT,
) -> tuple[list[Finding], Any]:
    if feature in _PROPERTY_FEATURES:
        return [], None  # properties don't assemble cross-country
    snapshot = _ledger_snapshot()
    quantity_before = _quantity_snapshot()
    blanked_before = _blanked_snapshot()
    try:
        result, captured, err, _ = _build_baseline(feature, countries, build_timeout)
    except _CellDeadlineExpired:
        findings = [_baseline_timeout("1b-assembly", feature, build_timeout)]
        findings += _ledger_findings("1b-assembly", feature, snapshot=snapshot)
        findings += _quantity_findings("1b-assembly", feature, quantity_before)
        return findings, None
    findings = _warnings_to_findings("1b-assembly", feature, captured, {},
                                    candidates=countries)
    _attribute_blanked(findings, blanked_before)
    findings += _ledger_findings("1b-assembly", feature, snapshot=snapshot)
    findings += _quantity_findings("1b-assembly", feature, quantity_before)
    if err is not None:
        findings.append(Finding(
            phase="1b-assembly", feature=feature, check="assembly_build",
            status="error", severity="B", expected=False, detail=err,
        ))
        return findings, None
    findings += _assembly_invariants("1b-assembly", feature, result, per_country_rows, {})
    return findings, result


# ---------------------------------------------------------------------------
# Phase 1c -- cross-country comparability (GH #1906)
#
# On the Phase-1b baseline frame, with no extra build.  Flag only; the numbers
# go in `detail` / `metrics`.  Two checks, each its own `check` name so
# cluster.py groups them:
#
# * comparability_vocabulary -- per country, values of a column with a
#   canonical vocabulary (data_info.yml `spellings` keys, read through the same
#   diagnostics._DECLARED_VOCABULARIES the Phase-1a `declared_spellings` check
#   uses) that fall outside it after its variant map.  Overlaps 1a's
#   declared_spellings in content, on purpose: this runs on the ASSEMBLED
#   frame, after Feature's harmonisation, and reports per country side by side.
# * comparability_scale -- per numeric column, each country's median of
#   strictly positive values against the median of those medians; a deviation
#   above COMPARABILITY_SCALE_RATIO is a units or scale smell (GH #879:
#   plot_features.Area is declared hectares and some countries serve other
#   units).
#
# Both consider only a column carried by >= 2 countries.  Cost is a handful of
# integer-code passes per column: factorize + np.unique for the vocabulary,
# a cython groupby median on the country level's codes for the scale (no
# Python-level groupby callables: pandas deep-copies `attrs` per group).
# ---------------------------------------------------------------------------

COMPARABILITY_SCALE_RATIO = 10.0

# Monetary columns are excluded from the scale check: the baseline is in each
# country's own currency (Feature's default currency='index'), so every one
# would flag.  Coordinates are excluded because a median of the POSITIVE
# latitudes/longitudes is a location, not a scale (Uganda straddles the
# equator).
_SCALE_EXCLUDED = frozenset({"Latitude", "Longitude"})

# Unit-native measures (GH #1906 review): in a frame keyed by a unit `u`
# (food_acquired, crop_production, plot_inputs, food_quantities), a value
# such as Quantity or KgFactor is denominated in that row's `u`, and `u` is a
# per-country vocabulary ('Tas (Petit)', 'Heap (Small)', 'Piece'), so a
# country's median of it describes its unit mix, not a scale.  Such a frame's
# columns are left out, EXCEPT those whose name states the unit (Quantity_kg,
# Quantity_sold_kg), which mean the same thing in every country.  Comparing
# per `u` was the alternative; it was not taken because a shared native label
# ('Piece', 'Bunch') is not a shared size either.
_UNIT_STATED_SUFFIXES = ("_kg",)


def _country_codes(df: pd.DataFrame):
    """(codes, labels) of the `country` index level, without materialising it."""
    names = list(df.index.names)
    if "country" not in names or "country" in _ambiguous_names(df):
        return None, None
    if isinstance(df.index, pd.MultiIndex):
        pos = names.index("country")
        return np.asarray(df.index.codes[pos]), df.index.levels[pos]
    codes, labels = pd.factorize(df.index)
    return codes, labels


def _column_or_level(df: pd.DataFrame, name: str):
    if name in _ambiguous_names(df):
        return None
    if name in df.columns:
        return df[name]
    if name in (df.index.names or []):
        return pd.Series(df.index.get_level_values(name))
    return None


def _label_codes(df: pd.DataFrame, name: str):
    """Read wave/currency labels without expanding a MultiIndex to strings."""
    if name in df.columns:
        return pd.factorize(df[name])
    if isinstance(df.index, pd.MultiIndex) and name in df.index.names:
        pos = df.index.names.index(name)
        return np.asarray(df.index.codes[pos]), df.index.levels[pos]
    if df.index.name == name:
        return pd.factorize(df.index)
    return np.full(len(df), -1, dtype=np.int8), ()


def _currency_comparability_findings(feature: str, df: pd.DataFrame, codes,
                                     countries: list[str]) -> list[Finding]:
    """Check local currency labels, never compare nominal magnitudes."""
    from lsms_library.currency import currency_for, is_monetary_table

    if _ambiguous_names(df).intersection({"t", "currency"}):
        return []
    monetary = {i: c for i, c in enumerate(countries) if is_monetary_table(feature, c)}
    if not monetary:
        return []
    wave_codes, waves = _label_codes(df, "t")
    currency_codes, currencies = _label_codes(df, "currency")
    counts = pd.DataFrame(
        {"country": codes, "wave": wave_codes, "currency": currency_codes}, copy=False,
    ).value_counts(sort=False)
    totals: dict[tuple[str, str | None, str], list[int]] = {}
    for (ic, iw, ia), n in counts.items():
        if ic not in monetary:
            continue
        country = monetary[ic]
        wave = str(waves[iw]) if iw >= 0 else None
        expected = currency_for(country, wave)
        if pd.isna(expected):
            continue  # unknown metadata is not a contradictory label
        summary = totals.setdefault((country, wave, expected), [0, 0, 0])
        summary[0] += int(n)
        if ia < 0:
            summary[1] += int(n)
        elif currencies[ia] != expected:
            summary[2] += int(n)
    return [
        Finding(
            phase="1c-comparability", feature=feature, country=country,
            check="comparability_currency", status="warn", severity="C", expected=False,
            detail=(f"{wave or 'default'}: expected currency {expected}; "
                    f"{missing:,} missing and {wrong:,} different of {rows:,} rows"),
            metrics={"wave": wave, "expected_currency": expected, "rows": rows,
                     "missing_currency_rows": missing, "wrong_currency_rows": wrong},
        )
        for (country, wave, expected), (rows, missing, wrong) in totals.items()
        if missing or wrong
    ]


def _vocabulary_findings(feature: str, df: pd.DataFrame, codes, labels) -> list[Finding]:
    out: list[Finding] = []
    for col, (vocab, variant_map) in diagnostics._DECLARED_VOCABULARIES.get(feature, {}).items():
        values = _column_or_level(df, col)
        if values is None:
            continue
        v_codes, v_uni = pd.factorize(values, use_na_sentinel=True)
        keep = (v_codes >= 0) & (codes >= 0)
        if not keep.any():
            continue
        width = len(v_uni) + 1
        pair, n = np.unique(codes[keep].astype(np.int64) * width + v_codes[keep],
                            return_counts=True)
        per_country: dict[str, dict[Any, int]] = {}
        for p, cnt in zip(pair.tolist(), n.tolist()):
            per_country.setdefault(str(labels[p // width]), {})[v_uni[p % width]] = cnt
        if len(per_country) < 2:
            continue
        for country, counts in per_country.items():
            off = {v: c for v, c in counts.items() if variant_map.get(v, v) not in vocab}
            if not off:
                continue
            n_off, n_all = sum(off.values()), sum(counts.values())
            top = sorted(off.items(), key=lambda kv: -kv[1])[:5]
            shown = ", ".join(f"{str(v)!r} ({c:,})" for v, c in top)
            more = f", +{len(off) - 5} more" if len(off) > 5 else ""
            out.append(Finding(
                phase="1c-comparability", feature=feature, country=country,
                check="comparability_vocabulary", status="warn", severity="C",
                expected=False,
                detail=(f"{col!r}: {n_off:,} of {n_all:,} non-null value(s) outside "
                        f"the canonical vocabulary {sorted(vocab)}: {shown}{more}"),
                metrics={"column": col, "n_offending": n_off, "n_nonnull": n_all,
                         "offending": {str(v): c for v, c in top},
                         "n_offending_values": len(off),
                         "vocabulary": sorted(vocab),
                         "n_countries": len(per_country)},
            ))
    return out


def _scale_comparability_findings(feature: str, df: pd.DataFrame, codes, labels,
                                  countries: list[str]) -> list[Finding]:
    try:
        from lsms_library.currency import _monetary_columns
        monetary = set(_monetary_columns(feature))
        for c in countries:
            monetary |= set(_monetary_columns(feature, c))
    except Exception:                                   # noqa: BLE001
        monetary = set()
    out: list[Finding] = []
    valid = codes >= 0
    unit_native = "u" in (df.index.names or []) or "u" in df.columns
    ambiguous = _ambiguous_names(df)
    for col in df.columns:
        if col in ambiguous or col in monetary or col in _SCALE_EXCLUDED:
            continue
        if unit_native and not str(col).endswith(_UNIT_STATED_SUFFIXES):
            continue
        s = df[col]
        if not pd.api.types.is_numeric_dtype(s) or pd.api.types.is_bool_dtype(s):
            continue
        vals = pd.to_numeric(s, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
        mask = valid & (vals > 0)
        if not mask.any():
            continue
        grouped = pd.Series(vals[mask]).groupby(codes[mask])
        med, n = grouped.median(), grouped.count()
        if len(med) < 2:
            continue
        medians = {str(labels[k]): float(m) for k, m in med.items()}
        counts = {str(labels[k]): int(c) for k, c in n.items()}
        base = {"column": col, "medians": medians, "n_positive": counts,
                "n_countries": len(medians), "threshold": COMPARABILITY_SCALE_RATIO}
        if len(medians) == 2:
            # With two countries the median of medians is their midpoint, and
            # only the low side could ever clear the bar: compare the pair.
            (a, ma), (b, mb) = sorted(medians.items(), key=lambda kv: kv[1])
            ratio = mb / ma
            if ratio > COMPARABILITY_SCALE_RATIO:
                out.append(Finding(
                    phase="1c-comparability", feature=feature, country=None,
                    check="comparability_scale", status="warn", severity="C",
                    expected=False,
                    detail=(f"{col!r}: median of positive values differs {ratio:.3g}x "
                            f"between the only two countries carrying it ({a} "
                            f"{ma:.4g}, {b} {mb:.4g}); which one is off cannot be "
                            f"told from two (units or scale smell; cf. GH #879)"),
                    metrics={**base, "ratio": ratio},
                ))
            continue
        ref = float(np.median(list(medians.values())))
        for country, m in medians.items():
            dev = max(m / ref, ref / m)
            if dev > COMPARABILITY_SCALE_RATIO:
                out.append(Finding(
                    phase="1c-comparability", feature=feature, country=country,
                    check="comparability_scale", status="warn", severity="C",
                    expected=False,
                    detail=(f"{col!r}: median of positive values is {m:.4g} "
                            f"(n={counts[country]:,}), {dev:.3g}x "
                            f"{'above' if m > ref else 'below'} the cross-country "
                            f"median of medians {ref:.4g} over {len(medians)} "
                            f"countries (units or scale smell; cf. GH #879)"),
                    metrics={**base, "country_median": m, "reference": ref,
                             "ratio": dev, "direction": "high" if m > ref else "low"},
                ))
    return out


def phase1c_comparability(feature: str, baseline: Any) -> list[Finding]:
    """Cross-country comparability flags on the Phase-1b baseline (no build)."""
    if not isinstance(baseline, pd.DataFrame) or baseline.empty:
        return []
    try:
        codes, labels = _country_codes(baseline)
        if codes is None:
            return []
        countries = [str(c) for c in labels]
        return (_vocabulary_findings(feature, baseline, codes, labels)
                + _scale_comparability_findings(feature, baseline, codes, labels,
                                                countries)
                + _currency_comparability_findings(feature, baseline, codes, countries))
    except Exception as e:                              # noqa: BLE001
        return [Finding(
            phase="1c-comparability", feature=feature, check="comparability",
            status="error", severity="C", expected=False,
            detail=f"comparability check failed: {type(e).__name__}",
        )]


# ---------------------------------------------------------------------------
# Phase 2 -- kwarg cross-product
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _LabelGroups:
    """Per-key sums and counts, private to the Aggregate worker.

    Empty axes signal ambiguous keys. With usable axes, ambiguous names
    are skipped measures and ignored names lie outside the comparison.
    """
    axes: list[str]
    cells: pd.DataFrame
    ambiguous: tuple[str, ...] = ()
    ignored: frozenset = frozenset()


# Above this boundary some consecutive integers share one float32 value.
_SINGLE_INTEGER_LIMIT = 2**24


def _single_roundtrip(values: np.ndarray) -> np.ndarray:
    """Round once to single precision, then compare in double precision."""
    with np.errstate(over="ignore", invalid="ignore"):
        return values.astype(np.float32).astype(np.float64)


def _label_groups(feature: str, frame: Any, *, baseline: bool = True) -> _LabelGroups | None:
    """Group the additive operands and row counts, without respondent output."""
    if not isinstance(frame, pd.DataFrame):
        return None
    names = list(frame.index.names)
    if "country" not in names or None in names:
        return None
    columns = [c for c in _LABEL_MEASURES.get(feature, ()) if c in frame.columns]
    # Only the item changes. Keep all other levels and explicit comparison
    # dimensions even when carried as columns (GH #1986, ledger §§2–4).
    keys = [k for k in names if k != "j"]
    keys.extend(k for k in ("currency", "u", "period", "recall_days", "visit",
                            "size", "UnitSize", "t", "v", "i", "s", "m")
                if k in frame.columns)
    ambiguous = _ambiguous_names(frame)
    blocked = ambiguous.intersection(names + keys)
    if blocked:
        return _LabelGroups([], pd.DataFrame(), ambiguous=tuple(sorted(map(str, blocked))))
    # A repeated amount blocks that measure alone. Independent amounts
    # and cardinality still have valid keys (e.g. Quantity on food_acquired).
    repeated = ambiguous.intersection(columns)
    # Like metrology._food, group integer codes. Both groupby(level=...)
    # and reset_index() can round integer IDs beyond 2**53 when a key
    # is missing. Restore exact object labels only after reducing the rows.
    values = pd.DataFrame(index=pd.RangeIndex(len(frame)))
    levels = {}
    for key in keys:
        codes, labels = _label_codes(frame, key)
        values[key] = codes
        levels[key] = np.asarray(labels, dtype=object)
    values["_rows"] = 1
    # Numeric strings are legal. Never let a failed parse masquerade as
    # missing data or an all-null group turn into a reported zero. Cast
    # before addition so signed integer sums cannot wrap silently.
    for column in columns:
        if column in repeated:
            continue
        raw = frame[column]
        amount = pd.to_numeric(raw, errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        values[column] = amount
        values["_invalid_" + column] = raw.notna().to_numpy() & ~np.isfinite(amount)
        if baseline and pd.api.types.is_float_dtype(raw.dtype):
            # Country can sum float32 before Feature widens the pooled data.
            # Test every component, including those now in a double column.
            values["_wide_" + column] = np.isfinite(amount) & (
                (amount != _single_roundtrip(amount)) | (np.abs(amount) >= _SINGLE_INTEGER_LIMIT))
    cells = values.groupby(keys, as_index=False, sort=False).sum(min_count=1)
    for key in keys:
        # Code -1 refers to the appended missing label.
        labels = np.append(levels[key], None)[cells[key].to_numpy()]
        cells[key] = pd.Series(labels, dtype=object)
    return _LabelGroups(keys, cells, ambiguous=tuple(sorted(repeated)),
                        ignored=frozenset(ambiguous - repeated))


def _label_comparison(feature: str, kwargs: dict[str, Any], base: _LabelGroups | None,
                      result: pd.DataFrame, declared: set[str]) -> list[Finding]:
    """Compare one label option on observed keys. Only counts leave this check."""
    def finding(check, detail, metrics, *, status="warn", severity="B", expected=False):
        return Finding(phase="2-kwargs", feature=feature, check=check,
                       kwargs=dict(kwargs), detail=detail, metrics=metrics,
                       status=status, severity=severity, expected=expected)

    out = []
    have_base = isinstance(base, _LabelGroups) and not base.cells.empty
    served = (set(result.index.get_level_values("country"))
              if "country" in result.index.names and "country" not in _ambiguous_names(result)
              else set())
    if declared:
        excluded = None
        if have_base:
            mask = base.cells["country"].isin(declared - served)
            excluded = int(base.cells.loc[mask, "_rows"].sum())
        out.append(finding(
            "labels_unavailable", "Feature reported unavailable Aggregate labels",
            {"countries": sorted(declared), "excluded_rows": excluded},
            severity="C", expected=True))
    if not have_base:
        if isinstance(base, _LabelGroups) and base.ambiguous:
            return out + [finding(
                "reaggregate_coverage", "Duplicate names prevent a unique baseline comparison",
                {"common_keys": 0, "ambiguous_baseline": list(base.ambiguous)})]
        return out + [finding("reaggregate_coverage", "Missing or ambiguous Aggregate baseline",
                              {"common_keys": 0})]

    # A zero-row Feature answer may have no index at all. Count missing
    # keys against the baseline even then, unless explicitly excused by #550.
    after = (_LabelGroups(base.axes, base.cells.iloc[:0]) if result.empty
             else _label_groups(feature, result, baseline=False))
    if after is not None and not after.axes and after.ambiguous:
        return out + [finding(
            "reaggregate_coverage", "Duplicate names prevent a unique Aggregate comparison",
            {"common_keys": 0, "ambiguous_result": list(after.ambiguous)})]
    if after is None or set(base.axes) != set(after.axes):
        return out + [finding(
            "reaggregate_coverage", "Aggregate changed the comparison axes",
            {"baseline_axes": base.axes,
             "result_axes": after.axes if after is not None else []})]

    axes = base.axes
    countries = base.cells["country"]
    # Never discard a country still present in the variant even if the
    # declaration contradicts it.
    lhs = base.cells.loc[~countries.isin(declared - served)]
    rhs = after.cells
    expected = set(lhs["country"])
    left, right = set(lhs.columns), set(rhs.columns)
    relevant = _LABEL_MEASURES.get(feature, ())
    columns = [c for c in relevant if c in left & right]
    missing = [c for c in relevant if c in left ^ right]
    # Match by named dimensions, not position. This also counts *extra*
    # cells and separates a missing key from a present null amount.
    aligned = lhs.merge(
        rhs, on=axes, how="outer", sort=False, validate="1:1",
        suffixes=("_base", "_label"))
    lost = aligned["_rows_label"].isna()
    added = aligned["_rows_base"].isna()
    both = aligned.loc[~(lost | added)]
    metrics = {
        "axes": axes, "columns": columns, "unpaired_columns": missing,
        "missing_countries": sorted(expected - served),
        "extra_countries": sorted(served - expected),
        "declared_but_present": sorted(declared & served),
        "missing_keys": int(lost.sum()), "extra_keys": int(added.sum()),
        "common_keys": len(both), "common_countries": int(both["country"].nunique(dropna=False)),
        "baseline_rows": int(both["_rows_base"].sum()),
        "result_rows": int(both["_rows_label"].sum()),
        "changed_rowcounts": int(both["_rows_base"].ne(both["_rows_label"]).sum()),
    }
    if base.ignored or after.ignored:
        metrics["ignored_duplicate_columns"] = len(base.ignored | after.ignored)
    if base.ambiguous:
        metrics["ambiguous_baseline"] = list(base.ambiguous)
    if after.ambiguous:
        metrics["ambiguous_result"] = list(after.ambiguous)
    if "t" in axes:
        rounds = ["country", "t"]
        union = len(aligned[rounds].drop_duplicates())
        metrics["common_rounds"] = len(both[rounds].drop_duplicates())
        metrics["missing_rounds"] = union - len(rhs[rounds].drop_duplicates())
        metrics["extra_rounds"] = union - len(lhs[rounds].drop_duplicates())
    if both.empty:
        out.append(finding("reaggregate_coverage", "No common Aggregate keys to compare",
                           metrics, expected=lhs.empty and rhs.empty))
        return out
    if base.ambiguous or after.ambiguous:
        coverage = finding("reaggregate_coverage", "Skipped measures with duplicate names",
                           metrics)
    elif lost.any() or added.any() or missing or declared & served:
        coverage = finding("reaggregate_coverage", "Aggregate changed comparison coverage",
                           metrics)
    elif base.ignored or after.ignored:
        coverage = finding("reaggregate_coverage", "Ignored duplicate columns outside the comparison",
                           metrics)
    else:
        coverage = finding("reaggregate_coverage", "Aggregate covered the expected keys",
                           metrics, status="pass", severity=None, expected=None)
    out.append(coverage)
    for column in columns:
        a = both[column + "_base"].to_numpy(dtype=float, na_value=np.nan)
        b = both[column + "_label"].to_numpy(dtype=float, na_value=np.nan)
        invalid = (both["_invalid_" + column + "_base"].gt(0)
                   | both["_invalid_" + column + "_label"].gt(0)).to_numpy(dtype=bool)
        invalid = invalid | np.isinf(a) | np.isinf(b)
        unequal = ~np.isclose(a, b, rtol=1e-12, atol=1e-7, equal_nan=True)
        # Ledger §§3–5. One exact float32 rounding of representable inputs
        # can explain the difference only after consolidation to one row.
        # Count this separately. A one-step shift must still warn.
        wide = "_wide_" + column
        if (unequal.any() and wide in both
                and pd.api.types.is_float_dtype(result[column].dtype)):
            rounded = (unequal & ~invalid & (np.abs(a) < _SINGLE_INTEGER_LIMIT)
                       & (b == _single_roundtrip(a))
                       & both[wide].eq(0).to_numpy()
                       & both["_rows_base"].gt(1).to_numpy()
                       & both["_rows_label"].eq(1).to_numpy())
            if rounded.any():
                counts = coverage.metrics.setdefault("float32_rounding_keys", {})
                counts[column] = int(rounded.sum())
                unequal &= ~rounded
        bad = int((unequal | invalid).sum())
        if bad:
            out.append(finding(
                "reaggregate_conservation",
                f"Changed or invalid Aggregate {column} on {bad} common keys",
                {"column": column, "common_keys": len(both), "changed_keys": bad,
                 "invalid_keys": int(invalid.sum())}, severity="C"))

    # Relabeling can legitimately consolidate rows. Retain the cardinality
    # signal, but isolate it from countries or rounds outside the comparison.
    old, new = metrics["baseline_rows"], metrics["result_rows"]
    if metrics["changed_rowcounts"]:
        out.append(finding(
            "kwarg_changes_rowcount",
            f"Aggregate row count changed on {metrics['changed_rowcounts']} common keys "
            f"({old} -> {new}, {new - old:+d})",
            {"baseline": old, "got": new, "delta": new - old},
            severity="C", expected=None))
    return out


def _nan_fractions(df: pd.DataFrame) -> dict[str, float]:
    out = {}
    # A text column can have the same name as a numeric column. Check
    # before selecting dtypes so the numeric half cannot appear unique.
    ambiguous = _ambiguous_names(df)
    for col in df.select_dtypes(include="number").columns:
        if col not in ambiguous:
            out[col] = round(float(df[col].isna().mean()), 4)
    return out


def _scan_one_kwarg(feature: str, countries: list[str], kwargs: dict[str, Any],
                    label_base: _LabelGroups | None, base_nan: dict[str, float],
                    base_len: int | None,
                    per_country_rows: dict[str, _CountryRows], *,
                    base_unique: bool | None = None,
                    base_index: list[str] | None = None) -> list[Finding]:
    """Build ONE Feature(feature)(countries, **kwargs) and check it against the
    no-kwarg baseline summaries.  Module-level + never-raising so it ships to a
    pool worker. Only the Aggregate worker gets the keyed baseline summary.
    """
    findings: list[Finding] = []
    try:
        snapshot = _ledger_snapshot()
        quantity_before = _quantity_snapshot()
        blanked_before = _blanked_snapshot()
        result, captured, err, secs = _build(lambda: ll.Feature(feature)(countries, **kwargs))
        aggregate = kwargs.get("labels") == "Aggregate"
        declared = set()
        if aggregate and isinstance(result, pd.DataFrame):
            unavailable = list(result.attrs.get("labels_unavailable", ()))
            declared = set(unavailable)
            if declared:
                # Feature reports the same #550 event in a warning and attrs.
                # Consume only one matching warning. A second declaration
                # or a different country list is independent evidence.
                prefix = (f"{feature}: labels='Aggregate' unavailable for "
                          f"{len(unavailable)} country(ies) {unavailable}")
                for pos, warning in enumerate(captured):
                    message = str(warning.message)
                    if message == prefix or message.startswith(prefix + " -- "):
                        del captured[pos]
                        break
        units_out = (list(result.attrs.get("units_unavailable", ()))
                     if "units" in kwargs and isinstance(result, pd.DataFrame) else [])
        if units_out:
            # GH #1970: the same Contract-B event is a warning and an attrs
            # marker; consume the one warning and keep the structured record.
            prefix = (f"{feature}: units={kwargs['units']!r} unavailable for "
                      f"{len(units_out)} country(ies) {units_out} -- ")
            for pos, warning in enumerate(captured):
                if str(warning.message).startswith(prefix):
                    del captured[pos]
                    break
        findings += _warnings_to_findings("2-kwargs", feature, captured, kwargs,
                                         candidates=countries)
        _attribute_blanked(findings, blanked_before)
        findings += _ledger_findings("2-kwargs", feature, snapshot=snapshot,
                                     kwargs=kwargs)
        findings += _attrs_findings("2-kwargs", feature, result, PHASE_2_ATTRS,
                                    kwargs=kwargs)
        findings += _quantity_findings("2-kwargs", feature, quantity_before, kwargs=kwargs)
        if err is not None:
            findings.append(Finding(
                phase="2-kwargs", feature=feature, check="kwarg_build",
                status="error", severity="C", expected=False, kwargs=dict(kwargs),
                detail=err,
            ))
            return findings

        # Standalone Phase 2 has no Phase 1b failure record. Disclose a
        # missing baseline even when a valid answer declares no exclusions.
        # If neither side has country keys, the assembly check reports it.
        if (aggregate and isinstance(result, pd.DataFrame)
                and (base_len is not None or declared or "country" in result.index.names)):
            findings += _label_comparison(feature, kwargs, label_base, result, declared)
            if (result.empty and declared and isinstance(label_base, _LabelGroups)
                    and not label_base.cells.empty
                    and label_base.cells["country"].isin(declared).all()):
                # All available countries explicitly declined this label.
                return findings
        findings += _assembly_invariants("2-kwargs", feature, result,
                                          per_country_rows, kwargs, check_rows=False)
        if not isinstance(result, pd.DataFrame) or result.empty:
            return findings

        # Before GH #1909, market= always dropped `v` when it added `m`,
        # even where `v` identified a cluster row. The remaining levels could
        # serve a duplicated index without a collapse or a warning (measured
        # in GH #1906: Albania + Benin
        # cluster_features, 3,167 rows, unique on (country, t, v), not on
        # (country, t, m)).  Only flagged when the baseline index is KNOWN to
        # be unique, so the loss of identity is the kwarg's; worded by whether
        # the baseline index carried `v` at all.
        if kwargs.get("market") is not None and base_unique is True:
            dup = result.index.duplicated(keep=False)
            if dup.any():
                had_v = base_index is not None and "v" in base_index
                why = ("`v` was dropped and the remaining levels do not identify a row"
                       if had_v else
                       "the baseline index carried no `v`, so adding `m` alone "
                       "duplicated rows the baseline kept apart")
                findings.append(Finding(
                    phase="2-kwargs", feature=feature, check="market_index_unique",
                    status="warn", severity="B", expected=False, kwargs=dict(kwargs),
                    detail=(f"market={kwargs['market']!r}: {int(dup.sum()):,} of "
                            f"{len(result):,} rows sit on a duplicated index "
                            f"{list(result.index.names)} (baseline unique on "
                            f"{base_index}); {why}"),
                    metrics={"rows_on_duplicated_index": int(dup.sum()),
                             "nrows": len(result), "names": list(result.index.names),
                             "baseline_names": base_index, "baseline_had_v": had_v},
                ))

        # kwarg changing cardinality vs the no-kwarg assembled baseline is a
        # semantics signal (e.g. units price-modes drop unreported-price rows).
        if not aggregate and base_len is not None and len(result) != base_len:
            delta = len(result) - base_len
            findings.append(Finding(
                phase="2-kwargs", feature=feature, check="kwarg_changes_rowcount",
                status="warn", severity="C", expected=None, kwargs=dict(kwargs),
                detail=(f"row count {base_len} -> {len(result)} ({delta:+d}) "
                        f"under this kwarg vs no-kwarg baseline"),
                metrics={"baseline": base_len, "got": len(result), "delta": delta},
            ))

        # units mode that blows NaN-rate from <99% to ~100% on a value column
        # (and, GH #1906, any other value-transforming kwarg: a numeraire with
        # no factor, a period with no recall window, ...).  units keeps its own
        # check name so its fingerprints do not move.
        value_kwargs = [k for k in _VALUE_KWARGS if k in kwargs]
        if value_kwargs:
            check = "units_all_nan" if "units" in kwargs else "kwarg_all_nan"
            what = ", ".join(f"{k}={kwargs[k]!r}" for k in value_kwargs)
            for col, frac in _nan_fractions(result).items():
                base = base_nan.get(col, 0.0)
                if frac > 0.99 and base <= 0.99:
                    findings.append(Finding(
                        phase="2-kwargs", feature=feature, check=check,
                        status="warn", severity="C", expected=None, kwargs=dict(kwargs),
                        detail=(f"{what}: {col!r} is {frac:.1%} NaN "
                                f"(baseline {base:.1%}) — by-design no-fallback or bug?"),
                        metrics={"column": col, "nan_frac": frac, "baseline_nan_frac": base},
                    ))

        return findings
    except Exception as e:  # noqa: BLE001 - worker must not crash the pool
        findings.append(Finding(
            phase="2-kwargs", feature=feature, check="worker", status="error",
            severity="C", expected=False, kwargs=dict(kwargs),
            # A grouping error can contain survey keys.
            detail=(f"Aggregate worker crashed: {type(e).__name__}"
                    if kwargs.get("labels") == "Aggregate"
                    else f"worker crashed: {type(e).__name__}: {e}"),
        ))
        return findings


def phase2_kwargs(feature: str, countries: list[str], baseline: Any,
                  per_country_rows: dict[str, _CountryRows], jobs: int = 1,
                  build_timeout: int = DEFAULT_BUILD_TIMEOUT) -> list[Finding]:
    """Exercise the per-feature kwarg grid.  Each variant is an independent warm
    Feature() rebuild + transform, so with ``jobs > 1`` the variants run
    concurrently in a pool — this is the dominant cost on the food features
    (6 units/label/market passes over ~40 countries back-to-back when serial).
    """
    grid = KWARG_GRID.get(feature, [])
    if not grid:
        return []
    label_base = None
    if any(kw.get("labels") == "Aggregate" for kw in grid):
        try:
            label_base = _label_groups(feature, baseline)
        except (TypeError, ValueError, KeyError):
            # A malformed baseline cannot be compared. The Aggregate cell
            # will report missing comparison coverage. Other cells still run.
            pass

    def label_input(kw):
        return label_base if kw.get("labels") == "Aggregate" else None

    base_nan = _nan_fractions(baseline) if isinstance(baseline, pd.DataFrame) else {}
    base_len = len(baseline) if isinstance(baseline, pd.DataFrame) else None
    base_unique = (bool(baseline.index.is_unique)
                   if isinstance(baseline, pd.DataFrame) and not baseline.empty
                   and any(kw.get("market") is not None for kw in grid) else None)
    base_index = (list(baseline.index.names)
                  if isinstance(baseline, pd.DataFrame) else None)
    index_kw = {"base_unique": base_unique, "base_index": base_index}

    if jobs > 1 and len(grid) > 1:
        findings: list[Finding] = []
        pool = get_context("fork").Pool(processes=min(jobs, len(grid)))
        try:
            ars = [(kw, pool.apply_async(_scan_one_kwarg,
                    (feature, countries, kw, label_input(kw), base_nan, base_len, per_country_rows),
                    index_kw))
                   for kw in grid]
            for kw, ar in ars:
                try:
                    findings += ar.get(timeout=build_timeout)
                except MPTimeoutError:
                    findings.append(Finding(
                        phase="2-kwargs", feature=feature, check="kwarg_timeout",
                        status="error", severity="C", expected=False, kwargs=dict(kw),
                        detail=f"kwarg build exceeded {build_timeout}s — killed",
                    ))
                except Exception as e:  # noqa: BLE001
                    findings.append(Finding(
                        phase="2-kwargs", feature=feature, check="worker",
                        status="error", severity="C", expected=False, kwargs=dict(kw),
                        detail=f"worker died: {type(e).__name__}: {e}",
                    ))
        finally:
            pool.terminate()
            pool.join()
        return findings

    findings = []
    for kw in grid:
        try:
            with _cell_deadline(build_timeout):
                findings += _scan_one_kwarg(
                    feature, countries, kw, label_input(kw), base_nan, base_len,
                    per_country_rows, **index_kw)
        except _CellDeadlineExpired:
            findings.append(Finding(
                phase="2-kwargs", feature=feature, check="kwarg_timeout",
                status="error", severity="C", expected=False, kwargs=dict(kw),
                detail=f"kwarg build interrupted after {build_timeout}s",
            ))
    return findings


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

def resolve_features(spec: list[str]) -> list[str]:
    if spec == ["canonical"]:
        return list(CANONICAL_FEATURES)
    if spec == ["all"]:
        return sorted(_all_known_features())
    return spec


def declaring_countries(feature: str, country_filter: list[str] | None) -> list[str]:
    declared = ll.Feature(feature).countries
    if country_filter:
        keep = [c for c in declared if c in country_filter]
        return keep
    return declared


def _scan_one_feature(
    feature: str, country_filter: list[str] | None, phases: set[str],
    limit_countries: int | None, include_no_microdata: bool, build_timeout: int,
) -> dict[str, Any]:
    """Run one feature's full pipeline (Phase 1a/1b/2) and RETURN its records.

    Module-level and data-returning (no shared file handle), so ``run`` can fan
    features out across a ProcessPool -- ONE WORKER PER FEATURE.  That is the
    parallelism axis that saturates a warm cache: per-country ``--jobs`` only
    helps cold builds (Phase 1a), but warm scans are dominated by the SERIAL
    cross-country assembly (Phase 1b), and there are ~a dozen features to run
    concurrently.  Inner phases run ``jobs=1`` here to avoid nested pools.
    """
    t0 = time.perf_counter()
    findings: list[Finding] = []
    skips: list[tuple[str, str]] = []

    def _result(n_countries: int) -> dict[str, Any]:
        return {"feature": feature, "findings": findings, "skips": skips,
                "n_countries": n_countries, "elapsed": time.perf_counter() - t0}

    try:
        countries = declaring_countries(feature, country_filter)
    except ValueError as e:  # unknown feature name
        skips.append((feature, str(e)))
        return _result(0)
    if limit_countries:
        countries = countries[:limit_countries]
    excluded = set() if include_no_microdata else NO_MICRODATA
    dropped = [c for c in countries if c in excluded]
    countries = [c for c in countries if c not in excluded]
    for c in dropped:
        skips.append((feature, f"{c}: known no-source-data country (CLAUDE.md)"))
    if not countries:
        skips.append((feature, "no declaring country in filter"))
        return _result(0)

    per_country_rows: dict[str, _CountryRows] = {}
    baseline = None
    baseline_timed_out = False
    if "1" in phases:
        f1a, per_country_rows = phase1a_country_sanity(
            feature, countries, 1, build_timeout)
        findings += f1a
        f1b, baseline = phase1b_assembly(feature, countries, per_country_rows, build_timeout)
        findings += f1b
        baseline_timed_out = any(f.check == "assembly_timeout" for f in f1b)
        findings += phase1c_comparability(feature, baseline)
    if "2" in phases:
        if baseline is None and not baseline_timed_out and feature not in _PROPERTY_FEATURES:
            quantity_before = _quantity_snapshot()
            try:
                baseline, *_ = _build_baseline(feature, countries, build_timeout)
            except _CellDeadlineExpired:
                findings.append(_baseline_timeout("2-kwargs", feature, build_timeout))
            findings += _quantity_findings("2-kwargs", feature, quantity_before)
        findings += phase2_kwargs(
            feature, countries, baseline, per_country_rows, 1, build_timeout)
    return _result(len(countries))


def _scan_one_feature_star(args: tuple) -> dict[str, Any]:
    return _scan_one_feature(*args)


class _Tally:
    """Record writer + the end-of-run summary counts."""

    def __init__(self) -> None:
        self.by_status: dict[str, int] = {}
        self.by_sev: dict[str, int] = {}
        self.n_records = 0
        self.n_skips = 0

    def write(self, fh, res: dict[str, Any]) -> None:
        """One feature's skip lines, then its records; flushed."""
        for feat, reason in res["skips"]:
            fh.write(json.dumps({"phase": "0-scope", "status": "skip",
                                 "feature": feat, "reason": reason}) + "\n")
            self.n_skips += 1
        for f in res["findings"]:
            fh.write(json.dumps(f.to_record()) + "\n")
            self.n_records += 1
            self.by_status[f.status] = self.by_status.get(f.status, 0) + 1
            if f.status in ("warn", "fail", "error"):
                self.by_sev[f.severity or "?"] = self.by_sev.get(f.severity or "?", 0) + 1
        fh.flush()


def _dispatch(features: list[str], country_filter: list[str] | None,
              phases: set[str], limit_countries: int | None, jobs: int,
              build_timeout: int, include_no_microdata: bool,
              handle: Callable[[dict[str, Any]], None]) -> None:
    """Run each feature's pipeline and pass its result to *handle* as it lands."""
    if jobs > 1 and len(features) > 1:
        # ONE WORKER PER FEATURE: fan the outer loop across a process pool.
        # Per-country --jobs only speeds Phase 1a (cold builds); a warm scan
        # is dominated by the SERIAL cross-country assembly (Phase 1b), so
        # running features concurrently is what saturates the node.  Inner
        # phases run jobs=1 (see _scan_one_feature) to avoid nested pools.
        argv = [(f, country_filter, phases, limit_countries,
                 include_no_microdata, build_timeout) for f in features]
        pool = get_context("fork").Pool(processes=min(jobs, len(features)))
        try:
            for i, res in enumerate(
                    pool.imap_unordered(_scan_one_feature_star, argv), 1):
                handle(res)
                print(f"[{i}/{len(features)} {res['feature']}] "
                      f"{res['n_countries']} countries  {res['elapsed']:.0f}s  "
                      f"(+{len(res['findings'])} records)",
                      file=sys.stderr, flush=True)
        finally:
            pool.close()
            pool.join()
    else:
        for idx, feature in enumerate(features, 1):
            print(f"[{idx}/{len(features)} {feature}] building...",
                  file=sys.stderr, flush=True)
            res = _scan_one_feature(
                feature, country_filter, phases, limit_countries,
                include_no_microdata, build_timeout)
            handle(res)
            print(f"    done in {res['elapsed']:.0f}s  "
                  f"({res['n_countries']} countries, "
                  f"+{len(res['findings'])} records)",
                  file=sys.stderr, flush=True)


# --out-dir: one <feature>.jsonl per feature, ending in one of these marker
# records.  An INCOMPLETE marker is written instead of the completion marker
# when the feature lost cells to a timeout or a dead / crashed worker: its
# records are kept for inspection, but a rerun runs it again (GH #1906 review).
# cluster.py duplicates the two strings; a test keeps them in step.
COMPLETE_PHASE = "9-complete"
INCOMPLETE_PHASE = "9-incomplete"
_INCOMPLETE_CHECKS = frozenset({"build_timeout", "assembly_timeout", "kwarg_timeout", "worker"})


def _incomplete_reasons(findings: list[Finding]) -> dict[str, int]:
    """``{check: count}`` of the error records that mean a cell never ran."""
    out: dict[str, int] = {}
    for f in findings:
        if f.status == "error" and f.check in _INCOMPLETE_CHECKS:
            out[f.check] = out.get(f.check, 0) + 1
    return out


def _feature_scope(feature: str, country_filter: list[str] | None,
                   phases: set[str], limit_countries: int | None,
                   include_no_microdata: bool) -> dict[str, Any]:
    """What a feature file was produced under.  A resume skips a feature only
    when its marker records the SAME scope, so narrowing a sweep to two
    countries, or editing the feature's kwarg grid, re-runs it.

    ``--build-timeout`` is deliberately not part of it.  A feature that lost a
    cell to a timeout (or a dead worker) gets an INCOMPLETE marker and is rerun
    whatever the timeout; one that lost nothing does not depend on it."""
    scope = {
        "countries": sorted(country_filter) if country_filter else None,
        "phases": sorted(phases),
        "limit_countries": limit_countries,
        "include_no_microdata": bool(include_no_microdata),
        "kwarg_grid": KWARG_GRID.get(feature, []),
    }
    return json.loads(json.dumps(scope, default=str))   # compare as JSON sees it


def _feature_file(out_dir: str, feature: str) -> str:
    return os.path.join(out_dir, f"{feature}.jsonl")


# Earlier checks could mistake ordinary float32 rounding for amount drift.
# Re-run affected files and keep the scope format shared with cluster.py.
_LABEL_CHECK_VERSION = 4


def _checks_labels(scope: dict[str, Any]) -> bool:
    return ("2" in scope["phases"]
            and any(kw.get("labels") == "Aggregate" for kw in scope["kwarg_grid"]))


def _is_complete(path: str, scope: dict[str, Any]) -> bool:
    """True when *path* ends in a completion marker recording *scope*."""
    try:
        with open(path, encoding="utf-8") as fh:
            lines = [line for line in fh if line.strip()]
        last = json.loads(lines[-1]) if lines else None
    except (OSError, ValueError):
        return False
    return (isinstance(last, dict) and last.get("phase") == COMPLETE_PHASE
            and last.get("status") == "complete" and last.get("scope") == scope
            and (not _checks_labels(scope)
                 or last.get("aggregate_check") == _LABEL_CHECK_VERSION))


def run(features: list[str], country_filter: list[str] | None,
        phases: set[str], limit_countries: int | None,
        out_path: str | None, jobs: int = 1,
        build_timeout: int = DEFAULT_BUILD_TIMEOUT,
        include_no_microdata: bool = False,
        out_dir: str | None = None) -> None:
    """Write one JSON record per check as each feature completes.

    ``out_path`` (``--out``): every feature streams into one file, flushed per
    feature, so a multi-hour sweep is tail-able for live progress.

    ``out_dir`` (``--out-dir``, GH #1906): one ``<feature>.jsonl`` per feature,
    ending in a ``9-complete`` marker that records the scope -- or a
    ``9-incomplete`` marker when a cell was lost to a timeout or a dead worker.
    It is written as ``<feature>.jsonl.partial`` (truncated, never appended to)
    and renamed into place only once written, so a killed sweep leaves no file
    that looks finished, and a rerun skips exactly the features whose file is
    complete for the same scope.  ``cluster.py --in <out_dir>`` reads the
    directory.
    """
    tally = _Tally()
    if out_dir is None:
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as fh:
            _dispatch(features, country_filter, phases, limit_countries, jobs,
                      build_timeout, include_no_microdata,
                      lambda res: tally.write(fh, res))
        target = out_path
        n_resumed = 0
    else:
        os.makedirs(out_dir, exist_ok=True)
        scopes = {f: _feature_scope(f, country_filter, phases, limit_countries,
                                    include_no_microdata) for f in features}
        todo = []
        for f in features:
            if _is_complete(_feature_file(out_dir, f), scopes[f]):
                print(f"[resume] {f}: complete in {_feature_file(out_dir, f)}; skipped",
                      file=sys.stderr, flush=True)
            else:
                todo.append(f)
        n_resumed = len(features) - len(todo)

        def handle(res: dict[str, Any]) -> None:
            feature = res["feature"]
            path = _feature_file(out_dir, feature)
            partial = path + ".partial"
            before = tally.n_records
            reasons = _incomplete_reasons(res["findings"])
            marker = {
                "phase": INCOMPLETE_PHASE if reasons else COMPLETE_PHASE,
                "status": "incomplete" if reasons else "complete",
                "feature": feature, "records": 0,
                "skips": len(res["skips"]),
                "n_countries": res["n_countries"],
                "elapsed": round(res["elapsed"], 1),
                "scope": scopes[feature],
            }
            if _checks_labels(scopes[feature]):
                marker["aggregate_check"] = _LABEL_CHECK_VERSION
            if reasons:
                marker["incomplete_reasons"] = reasons
            with open(partial, "w", encoding="utf-8") as fh:
                tally.write(fh, res)
                marker["records"] = tally.n_records - before
                fh.write(json.dumps(marker) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(partial, path)
            if reasons:
                print(f"[incomplete] {feature}: {reasons} -- no completion marker; "
                      f"a rerun will run it again", file=sys.stderr, flush=True)

        _dispatch(todo, country_filter, phases, limit_countries, jobs,
                  build_timeout, include_no_microdata, handle)
        target = out_dir

    print("\n=== feature-audit scan summary ===", file=sys.stderr)
    print(f"features: {len(features)}  records: {tally.n_records}  "
          f"skips: {tally.n_skips}"
          + (f"  resumed (already complete): {n_resumed}" if out_dir else ""),
          file=sys.stderr)
    print(f"by status: {tally.by_status}", file=sys.stderr)
    print(f"candidate findings (warn/fail/error) by severity class: {tally.by_sev}",
          file=sys.stderr)
    print(f"-> {target}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--features", nargs="+", default=["canonical"],
                    help="feature names, or 'canonical' (default) / 'all'")
    ap.add_argument("--countries", nargs="*", default=None,
                    help="restrict to these countries (intersect with declarers)")
    ap.add_argument("--phases", default="1,2",
                    help="comma list of phases to run (1,2). default 1,2")
    ap.add_argument("--limit-countries", type=int, default=None,
                    help="cap countries per feature (smoke testing)")
    out = ap.add_mutually_exclusive_group()
    out.add_argument("--out", default="bench/feature_audit/results.jsonl",
                     help="one results.jsonl for every feature (default)")
    out.add_argument("--out-dir", default=None,
                     help="one <feature>.jsonl per feature, each ending in a "
                          "completion marker; a rerun skips features already "
                          "complete for the same scope (resume)")
    ap.add_argument("--jobs", "-j", type=int, default=1,
                    help="parallel Phase-1a country builds (process pool). "
                         "Size to PHYSICAL cores (e.g. 24 on a 32-core node). "
                         "default 1 = sequential")
    ap.add_argument("--build-timeout", type=int, default=DEFAULT_BUILD_TIMEOUT,
                    help=f"seconds per country, baseline or kwarg build, on POSIX "
                         f"(default {DEFAULT_BUILD_TIMEOUT})")
    ap.add_argument("--include-no-microdata", action="store_true",
                    help=f"don't skip the known no-source-data countries "
                         f"({', '.join(sorted(NO_MICRODATA))})")
    args = ap.parse_args(argv)
    if args.build_timeout <= 0:
        ap.error("--build-timeout must be positive")
    if not hasattr(signal, "setitimer"):
        warnings.warn("Serial audit build timeouts require POSIX interval timers.")

    features = resolve_features(args.features)
    phases = set(args.phases.replace(" ", "").split(","))
    skipped = "none" if args.include_no_microdata else ", ".join(sorted(NO_MICRODATA))
    print(f"feature-audit scan: {len(features)} features, jobs={args.jobs}, "
          f"BLAS threads/worker={os.environ.get('OMP_NUM_THREADS')}, "
          f"build_timeout={args.build_timeout}s, skip_no_microdata=[{skipped}]",
          file=sys.stderr)
    run(features, args.countries, phases, args.limit_countries, args.out, args.jobs,
        args.build_timeout, args.include_no_microdata, out_dir=args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
