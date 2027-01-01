"""How a survey's sample was DRAWN -- recorded per ``(country, wave)``.

GH #793.  The library records what a sample **represents**
(``population.yml``, :mod:`lsms_library.population`) but had no record of how it
was **selected**: whether a design is two-stage, what the PSU is, how it is
stratified, whether a stratum was oversampled, whether the wave is a panel.
That lived in prose -- only 13 of 38 countries have a ``* Sampling Design``
section in ``CONTENTS.org``, organised differently in each -- so "which
countries are two-stage stratified cluster designs?" had no answer short of
reading them all.

This module is the reader for ``countries/{C}/_/sampling.yml``.  It mirrors
:mod:`lsms_library.population` deliberately and closely: the same immutable
``dict``-subclass record, the same ``lru_cache``d loader that never raises for
a missing file, the same ``df.attrs`` attach from ``Country._finalize_result``,
the same ``merge_attrs`` re-attached after ``Feature()``'s concat through
``feature._ATTRS_CARRIERS``.  Read ``population.py`` first; what follows names
only where this record differs.

The vocabulary is FROZEN from the Uganda exemplar, as-is
--------------------------------------------------------
@ligon, 2026-10-18 (GH #793): "Freeze the Uganda exemplar vocabulary as-is,
then build the ``sampling.yml`` loader mirroring ``population.py``."  So every
controlled vocabulary below is exactly the set of values
``Uganda/_/sampling.yml`` uses (plus the ``source_type`` / ``confidence``
legends its header documents), and every field name a record may carry --
at the top level and inside ``stratification``, ``selection``, ``panel`` and
each ``oversamples`` entry -- is exactly the set that file uses.  A value or a
field outside them is **refused**, not passed through: widening the
vocabulary is a decision, and it is made by editing a frozenset here with a
reason, not by a curator typing a new word into a ``.yml``.

What is controlled and what is not: ``design_tag``, ``source_type``,
``confidence``, ``documentation_status`` and ``oversamples[].status`` are
controlled vocabularies -- the three the issue named for freezing, plus the
provenance pair every editorial reading must travel with -- and so, since GH
#1577, is ``served_strata.holds``. GH #2236 controls ``location.linkage``
and ``location.concept`` for released cluster points. GH #2619 controls
the table, column, coverage and comparability of geographic labels.
Free-text values (``frame``,
``stratification.basis``, ``selection.psu``, ``panel.role``,
``served_strata.variable``, ...) are not controlled; their field NAMES are.

The tag is an editorial reading, so it never travels alone
-----------------------------------------------------------
Exactly as ``universe_tag``: ``design_tag`` is stored, returned and reported
only together with ``source_type`` (where the statement came from) and
``confidence`` (how strongly the source states a DESIGN).
:meth:`SamplingRecord.from_config` refuses a design record missing any of the
three.

``derived-from-data`` is NOT documentation
------------------------------------------
``source_type`` has a fourth value population does not:
``derived-from-data`` -- inferred from ``sample()`` rather than read in a
document.  The exemplar's header is explicit that this is "NOT a claim about
the design".  Two mechanisms keep it from being read as one:

* :attr:`SamplingRecord.documented` is ``True`` only for
  ``local-documentation`` / ``wb-catalog`` -- the one predicate a consumer
  needs, so nobody has to remember which source types count;
* a ``derived-from-data`` (or ``not-found``) record may not carry a
  ``design_statement`` (which is a verbatim document quote) or a
  ``documentation_status`` (which is an observation about a document):
  :meth:`SamplingRecord.from_config` refuses one that does.

Derived QUANTITIES do not belong here at all -- PSU counts, strata counts and
weight dispersion live in ``.coder/sampling/fingerprint.csv``
(``scripts/sampling_fingerprint.py``).  Generating a ``sampling.yml`` from that
screen would launder a screen into a record.

One exception, by ruling (@ligon, GH #1135, 2026-10-23): a wave BOUNDARY's
``panel.cluster_id_measurement`` -- how big a declared ``v`` renumbering is,
which the ``ClusterIdentityWarning`` must quote on its first line.  It is a
typed, optional record with its OWN provenance (``source_type`` /
``confidence`` / ``locator``), curated by hand from a measurement someone made
and cited; nothing generates it, and nothing computes it at warn time.  See
``_MEASUREMENT_FIELDS``.  Design-level counts (PSUs, strata) stay out.

What the SERVED ``strata`` column holds (GH #1577)
-------------------------------------------------
The ``sample().strata`` field can hold a producer code or label, a code
decoded through a library lookup, a remapped producer label, a geographic
proxy, a library construction or no value. A wave's ``served_strata``
block records which (:attr:`SamplingRecord.strata_holds`). For a mixed
wave look up ``served_strata_by_component`` using the sample row's
``SampleComponent``. The survey design has a separate ``stratification``
field. Like ``panel``,
the block carries its own ``source_type`` / ``confidence`` / ``locator``, and
an entry holding only ``served_strata`` (and ``panel``) is a record without a
design triple. A ``constructed`` block names the registry key, while a
``remapped-label`` block names both the original variable and the key
used on changed rows. See ``STRATA_HOLDS`` and ``_check_served_strata``.

Source of the point in cluster_features (GH #2236)
---------------------------------------------------
The optional ``location`` block identifies the file's survey wave and
period separately from the wave on the frame. Its ``linkage`` records
whether the source belongs to that wave, is borrowed from another wave,
is shared by two visits, or supplies no point. A source period does not
date a measurement. The evidence and confidence apply to the assignment
in the library, independently of the design and of ``panel`` continuity.

What a geographic field describes (GH #2619)
---------------------------------------------
For example, ``rec.geography["cluster_features"]["Region"]`` describes
the field on that table in that wave. A household market can instead
use a label from ``sample``. Each field has its own source evidence.
Coverage concerns observations, while comparability concerns the
definition relative to the preceding wave serving the field. A missing
record means there is no review here. Even identical definitions do
not establish shared boundaries or a crosswalk.

Placement costs no cache
------------------------
``sampling.yml`` is a sibling of ``data_scheme.yml``, never a block in it, for
the reason ``population.yml`` documents: ``.yml`` is not in
``_BUILD_INPUT_SUFFIXES``, so neither ``Wave._input_hash`` nor
``Country._table_cache_hash`` sees the file, while ``data_scheme.yml`` is
hashed whole for every table.  The attach point is ``_finalize_result``, which
is in ``_build_registry._EXCLUDED_CALLABLES``.
"""

from __future__ import annotations

import contextvars
import functools
import json
import os
import re
import warnings
from datetime import date
from functools import lru_cache
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from typing import Any, Iterable, Mapping

import numpy as np
import pandas as pd
import yaml

from .derivations import format_key as _format_derivation_key
from .derivations import parse_key as _parse_derivation_key
from .paths import countries_root
from .yaml_utils import UniqueKeySchemeLoader

__all__ = [
    "ATTRS_KEY",
    "ATTRS_RESOLUTION_KEY",
    "DESIGN_TAGS",
    "STRATA_HOLDS",
    "NATIVE_STRATA",
    "NOT_STATED_SOURCE_TYPES",
    "SOURCE_TYPES",
    "DOCUMENTED_SOURCE_TYPES",
    "CONFIDENCE_LEVELS",
    "DOCUMENTATION_STATUSES",
    "OVERSAMPLE_STATUSES",
    "UNRECORDED_TAG",
    "HOUSEHOLD_CONTINUITY",
    "CLUSTER_ID_CONTINUITY",
    "INCOMPARABLE_CLUSTER_IDS",
    "ClusterIdentityWarning",
    "ClusterIdentityError",
    "SamplingRecord",
    "sampling_records",
    "attach",
    "records_for_frame",
    "merge_attrs",
    "records_from_attrs",
    "outermost_call",
    "audit_cluster_identity",
    "check_cluster_identity",
    "sampling_reports",
]

#: ``df.attrs`` key holding ``{country: {wave: record}}``.
ATTRS_KEY = "sampling"
#: ``df.attrs`` key holding ``{country: how-the-waves-were-resolved}``.
ATTRS_RESOLUTION_KEY = "sampling_resolution"

# ---------------------------------------------------------------------------
# The frozen vocabulary (Uganda exemplar, GH #793 ruling 2026-10-18)
# ---------------------------------------------------------------------------

#: Every ``design_tag`` a shipped record uses.  An editorial reading -- no
#: document uses these strings -- so it never travels without ``source_type`` and
#: ``confidence``.  Widened one tag at a time, each with the first evidenced
#: record that uses it and its reason here (GH #1134, @ligon 2026-10-19).
DESIGN_TAGS: frozenset[str] = frozenset({
    "two-stage-stratified-cluster",                 # Uganda 2005-06 .. 2011-12
    "two-stage-stratified-cluster-rotating-panel",  # Uganda 2013-14 onward
    # Looked, and nothing states a design: the twin of population's `not-stated`.
    # First record: Albania 2008, whose DDI "Sampling" section reads "No content
    # available".  Only with a source in NOT_STATED_SOURCE_TYPES.
    "not-stated",
})

#: The ``source_type`` values ``design_tag: not-stated`` may carry.  A document
#: that states a design has no business under that tag.
NOT_STATED_SOURCE_TYPES: frozenset[str] = frozenset({
    "not-found", "derived-from-data",
})

SOURCE_TYPES: frozenset[str] = frozenset({
    "local-documentation",   # a document the repo holds
    "wb-catalog",            # WB catalog / DDI metadata only
    "derived-from-data",     # inferred from sample(); NOT a claim about the design
    "not-found",             # looked, found nothing
})

#: The source types that ARE documentation.  :attr:`SamplingRecord.documented`
#: reads this, so ``derived-from-data`` can never be mistaken for a document.
DOCUMENTED_SOURCE_TYPES: frozenset[str] = frozenset({
    "local-documentation", "wb-catalog",
})

#: How strongly the source states a DESIGN (the exemplar header's legend):
#: ``high`` the document describes the selection procedure; ``medium`` a design
#: mentioned in passing or partially stated; ``low`` inference, or text that
#: should not be read as design.
CONFIDENCE_LEVELS: frozenset[str] = frozenset({"high", "medium", "low"})

#: An observation about the DOCUMENT, not an inference about the design.
#: ``carried-forward`` marks boilerplate repeated from an earlier wave (Uganda
#: 2013-14 onward repeat the 2009-10 "3,123 households over 322 EAs").
DOCUMENTATION_STATUSES: frozenset[str] = frozenset({
    "wave-specific", "carried-forward", "inherited-from-panel-design",
})

#: ``oversamples[].status``.
OVERSAMPLE_STATUSES: frozenset[str] = frozenset({
    "attested", "attested-not-identifiable",
})

#: Sentinel for a wave nobody has curated.  Not a value config may carry --
#: the same distinction ``population.UNRECORDED_TAG`` draws between "nobody
#: has looked" and "looked and found nothing" (``not-found``).
UNRECORDED_TAG = "unrecorded"

# Field NAMES, per block -- exactly the exemplar's.  ``_status`` is the
# exemplar's "absence is written, not omitted" note: a ``null`` value plus a
# string saying what was searched.
_STRATIFICATION_FIELDS: frozenset[str] = frozenset({
    "variable", "basis", "explicit_labels", "implicit",
    "n_stated_in_document", "_status",
})
_SELECTION_FIELDS: frozenset[str] = frozenset({"psu", "ssu", "pps", "_status"})
_OVERSAMPLE_FIELDS: frozenset[str] = frozenset({
    "what", "status", "treatment", "_status",
})
#: ``role`` / ``rotation`` are the exemplar's (GH #793); the rest are the
#: per-boundary continuity declaration of GH #942 (DESIGN.org §3.3, accepted
#: as drafted 2026-10-18): two orthogonal fields plus their own provenance --
#: and, by the GH #1135 ruling (2026-10-23), an optional typed measurement of
#: the boundary's size, ``cluster_id_measurement`` (``_MEASUREMENT_FIELDS``).
_PANEL_FIELDS: frozenset[str] = frozenset({
    "role", "rotation",
    "household_continuity", "cluster_id_continuity", "cluster_id_note",
    "source_type", "confidence", "source_file", "locator",
    "cluster_id_measurement",
})

#: The counts a ``panel.cluster_id_measurement`` block may carry (GH #1135).
#: Each is a non-negative ``int``.  A count is in one of three states, and the
#: warning's first line prints each differently -- never a missing count as 0:
#: present (the number), listed in ``not_applicable`` ("not applicable": the
#: quantity does not describe this boundary), or absent ("not measured").
#:
#: ``linked_households``  N: households linked across the boundary with `v`
#:     on BOTH sides, as ``Country(C).sample()`` serves them (after the panel
#:     id walk).  Where a note gives a larger "linked" figure that includes
#:     households lacking `v` on one side, N is the with-`v` figure: it is
#:     the share's denominator (the #1135 H3 table's definition).
#: ``households_changed``  D: of N, those whose `v` differs across the
#:     boundary, ALL causes -- movers included ("counting movers").
#: ``households_changed_net_of_movers``  of D, the ones that are not movers
#:     under the block's ``mover_rule``: the share the 2026-10-19 ruling asks
#:     the first line for.  Recorded only where ONE mover marker settles it.
#:     No shipped record carries it today: in Nigeria, the only country with
#:     movement markers on its covers, the count depends on which marker is
#:     used (the `moved-` sentinel, ``tracked_obs``, ``hhsmlc`` / ``hh_moved``
#:     disagree by a factor of 2-5), so after the red-team review @ligon ruled
#:     (2026-10-23) that it is printed "not measured" and the dependence goes
#:     in ``note``.  The field stays so a settled measurement can land.
#: ``clusters_renumbered``  K: distinct earlier-wave cluster IDS among linked
#:     households (synthetic ids -- `moved-` singletons, `@lat,lon` bins --
#:     excluded) ALL of whose linked households carry one single different
#:     `v`, which no other earlier id maps to: a clean one-to-one renumbering.
#:     A count of ids, not a claim about physical clusters (GhanaLSS 79,
#:     Ethiopia 333 and Tanzania 82 are all such "cluster pairs").  Where `v`
#:     changes KIND or the ids are synthetic, no renumbering count describes
#:     the boundary: list it in ``not_applicable``.
_MEASUREMENT_COUNTS: tuple[str, ...] = (
    "linked_households", "households_changed",
    "households_changed_net_of_movers", "clusters_renumbered",
)
#: Every field a measurement block may carry: the counts; ``not_applicable``
#: (a list of count names that do not describe this boundary -- distinct from
#: "not measured"); ``mover_rule`` (how movers were told apart; required
#: with, and only with, the net-of-movers count); ``note`` (free-text
#: qualification -- marker dependence, bounds, caveats; never printed by the
#: warning); and the provenance triple every reading in this file travels
#: with.  ``locator`` / ``mover_rule`` / ``note`` are non-empty strings.
_MEASUREMENT_FIELDS: frozenset[str] = frozenset(_MEASUREMENT_COUNTS) | {
    "not_applicable", "mover_rule", "note", "source_type", "confidence",
    "locator",
}
#: Fields frozen into the schema that no shipped record uses, each with its
#: reason.  ``test_every_frozen_field_name_is_used_by_a_shipped_record``
#: exempts exactly these and nothing else.
_MEASUREMENT_FIELDS_UNUSED: dict[str, str] = {
    "households_changed_net_of_movers":
        "the ruled quantity; its only instance (Nigeria 2018Q3) was withdrawn "
        "by @ligon 2026-10-23 because the count depends on the mover marker",
    "mover_rule": "travels with households_changed_net_of_movers",
}

# ---------------------------------------------------------------------------
# GH #1577 -- what the SERVED `strata` column holds in a wave
# ---------------------------------------------------------------------------
#
# Ruling (@ligon, 2026-11-12, "Registry + sampling.yml tag"): constructed
# strata stay in the derivations registry; a small per-wave tag records the
# native-code, native-label and absent cases, added under GH #1134's rule --
# widened one value at a time, each with its first evidenced record.
#
# The tag is a fact about the column the library SERVES in one wave, read off
# the wave's source files and its served `sample()` -- not a reading of the
# design (that is `stratification`, a design field).  "Native" makes a
# narrow claim: the served value is a variable the wave's OWN files or
# documents name, label or describe as the sampling stratum. Recorded
# regions, districts or locality and ecological zone groups without that
# evidence can be tagged `geographic-proxy` after checking the wave's source
# (GH #1577). A library lookup that supplies labels for bare stratum
# codes uses `decoded-code` under ruling R21 (a) (@ligon, 2026-12-11).

#: ``served_strata.holds``.  Each value was added with the first shipped
#: record that uses it, named here (GH #1134 rule); the freeze test pins both
#: directions.
STRATA_HOLDS: frozenset[str] = frozenset({
    # The wave's stratum variable, served as the recorded code; the file
    # carries no label for it, so what a code means is not served.
    # First record: Mali 2017-18, `strate` of EACI17_ECHANTILLON.dta
    # (variable label `codestrate`, no value labels; GH #1574).
    "native-code",
    # The wave's stratum variable, served as its recorded label.  Spelling
    # may be folded by the country's `strata` categorical table, nothing
    # else.  First record: Niger 2011-12, `strate` of ecvmamen_p1_en.dta
    # (25 occupied labels such as `Agadez pastorale`).
    "native-label",
    # A recorded geographic label or code used in the strata column,
    # including provinces, regions, districts, sites and locality groups.
    # Six of the seven GhanaSPS 2009-10 groups span several regions.
    # First record: Malawi 2010-11, district hh_a01 with spelling
    # harmonized through the district table.
    "geographic-proxy",
    # The file supplies stratum labels and the library changes some through
    # a registered mapping. First record: Malawi 2004-05, where three of
    # the 30 stratum labels lose the non-city qualifier. Only changed rows
    # carry this key in Derivation.
    "remapped-label",
    # Built by the library from other recorded variables.  The construction
    # is a registered derivation: `derivation` names its key, and the served
    # rows carry it in `Derivation`.  Nothing else about it is restated here.
    # First record: Mali 2018-19, region x milieu from the cover's labels
    # (`Mali::sample::region-milieu-stratum`, GH #812).
    "constructed",
    # The wave's stratum variable, recorded as a code the file does not
    # label, served as the label a lookup in the library assigns to each
    # code.  A decode, not a construction: one label per recorded code,
    # invertible, and no other variable enters the label (where some
    # households' code is read from a second file first, the record's note
    # says so).  So `variable` names the recorded code and `derivation` is
    # refused; the lookup is named in `locator`.  Not in NATIVE_STRATA, because the served label is
    # not the file's.  Ruling R21 (a), @ligon 2026-12-11 (GH #1577).  First
    # record: Burkina Faso 2014, `strate` of emc2014_welfare.dta (variable
    # label `group(region milieu)`, no value labels), decoded by
    # `2014/_/mapping.py` `_EMC_2014_STRATA_LABELS` (GH #1573).
    "decoded-code",
    # No stratum is served: no row of the wave has a non-NA `strata`.
    # Whether a frame of that wave ALONE carries a `strata` column (all NA)
    # or none at all depends on cache state, identically on base -- Mali
    # 2014-15: none on a cold one-wave call, present after an all-wave call
    # (red team F1; a pre-existing build/read-composition defect) -- so
    # read it with `.get('strata')`.  The locator says what was searched,
    # because silence in config is not evidence of absence.  First record:
    # Mali 2014-15 (no variable in its 55 files is named or labelled a
    # stratum, except `deflator`; GH #812 ruling).
    "absent",
})

# `confidence` on a `served_strata` block grades the claim about the SERVED
# column (what `sample().strata` holds, read off the served frame and the
# source file), not a design statement: the CONFIDENCE_LEVELS legend above is
# written for design statements and is reused here with that meaning, as
# `panel` reuses it for a continuity reading.

#: Values that serve the producer's own stratum directly.
NATIVE_STRATA: frozenset[str] = frozenset({"native-code", "native-label"})

#: Every field a ``served_strata`` block may carry: the tag; ``variable`` (the
#: recorded field, including a geographic proxy or a label before remapping);
#: ``derivation`` (key for a construction or a remapping); ``note`` and the
#: provenance triple every reading in this file travels with.
_SERVED_STRATA_FIELDS: frozenset[str] = frozenset({
    "holds", "variable", "derivation", "note",
    "source_type", "confidence", "locator",
})

# Each set names a whole partition by SampleComponent. The first is
# Malawi's cross-section and panel, after resolving shared interviews.
# Extend only with an evidenced record for every component (#1134).
_STRATA_COMPONENT_SETS = (frozenset({"IHS", "IHPS"}),)

# GH #2236. A point can be released at household grain and projected to
# the cluster or assigned directly to an area. See each record's locator.
_LOCATION_LINKAGES = frozenset({"same-wave", "borrowed", "shared", "absent"})
_LOCATION_CONCEPTS = frozenset({
    "enumeration-area", "baseline-area", "household-projection", "mixed",
    "unknown",
})
_LOCATION_SOURCE = frozenset({
    "source_wave", "source_period", "measurement_date", "concept",
})
_LOCATION_FIELDS = _LOCATION_SOURCE | {
    "linkage", "shared_with", "derivation", "source_type", "confidence", "locator", "note",
}

# GH #2619. One record per column. `level` and `meaning` carry the local name
# (rayon, county, woreda), which the column does not (GH #2842).
_GEOGRAPHY_COLUMNS = {
    "cluster_features": frozenset({"Region", "District", "Ecological_zone"}),
    "sample": frozenset({"Region", "District"}),
}
_GEOGRAPHY_COVERAGE = frozenset({"complete", "partial", "blank", "absent"})
_GEOGRAPHY_COMPARABILITY = frozenset({"first", "changed", "same-definition", "unknown"})
_GEOGRAPHY_EVIDENCE = frozenset({"coverage", "source_type", "confidence", "locator"})
_GEOGRAPHY_DEFINITION = frozenset({"level", "meaning", "source", "parents", "comparability"})
_GEOGRAPHY_FIELDS = _GEOGRAPHY_EVIDENCE | _GEOGRAPHY_DEFINITION | {"note"}

# ---------------------------------------------------------------------------
# GH #942 -- is `v` the same cluster id across a wave boundary?
# ---------------------------------------------------------------------------
#
# The `panel:` block of wave W describes W's relation to the wave that
# PRECEDES it in `Country.waves` -- the unit of declaration is the BOUNDARY,
# not the country (DESIGN Q1: a single per-country tag is wrong for all five
# countries where the question can be answered).  Two fields, because they are
# orthogonal facts (Q2): refresh-by-design is a fact about HOUSEHOLDS,
# renumbering is a fact about CLUSTER IDS, and Tanzania has both at different
# boundaries.

#: Is the household sample of W continuous with the preceding wave's?
HOUSEHOLD_CONTINUITY: frozenset[str] = frozenset({
    "panel",            # the same households, re-interviewed
    "rotating-panel",   # part retained, part replaced
    "refresh",          # no household carried over BY DESIGN (Tanzania 2020-21)
    "independent",      # a separate draw (Ethiopia 2018-19 starts Panel II)
    "unknown",
})

#: Does `v` denote the same cluster across the boundary?
#:
#: ``redefined`` -- `v` no longer indexes the same LIST of units, so no
#: crosswalk can exist.  Two patterns, both ruled (the second widened by
#: @ligon on #1246 / #1248, 2026-10-23):
#:   * a different KIND of unit: EA -> parish -> district/parish name
#:     composite (Uganda 2013-14, 2018-19);
#:   * the SAME kind of unit from an INDEPENDENT draw whose serials OVERLAP
#:     the preceding wave's: both waves number their own sample from 1, so a
#:     shared integer names an unrelated cluster (Burkina Faso 2014 ->
#:     2018-19, EMC `zd` vs EHCVM `grappe`; Niger 2014-15 -> 2018-19, ECVMA vs
#:     EHCVM `grappe`).
#:
#: ``unobservable`` -- no household links across the boundary, so whether `v`
#: keeps its meaning cannot be measured, AND no id the two waves share is
#: known to name an unrelated cluster: grouping on `v` across it merges no
#: unrelated clusters.  The keyspaces are disjoint (GhanaLSS 1991-92 onward)
#: or share only ids that appear to name the same EA (Ethiopia 2015-16 ->
#: 2018-19, see its sampling.yml note).  Missing linkage alone does not make
#: a boundary `unobservable`: Burkina Faso and Niger have none, but their
#: shared ids name unrelated clusters, so they are `redefined`.
CLUSTER_ID_CONTINUITY: frozenset[str] = frozenset({
    "stable",        # the same EA keeps its id
    "wave-scoped",   # renumbered; a crosswalk is meaningful
    "redefined",     # a different unit list: another KIND of unit, or an
                     # independent draw with overlapping serials (above)
    "mixed",         # some of the boundary's `v` are synthetic, not clusters
    "unobservable",  # no linkage, and no shared id names an unrelated
                     # cluster (above)
})

#: The values on which a cross-wave `v` is NOT comparable -- what the
#: Country-level warning fires on.  Deliberately NOT `unobservable`: across
#: GhanaLSS 1991-92 onward no household links and no id recurs, so grouping
#: on `v` there merges nothing it should not, and warning would teach the
#: reader to ignore the warning (DESIGN §4.2).  Unlinked draws whose shared
#: ids name UNRELATED clusters are `redefined` and do warn.
INCOMPARABLE_CLUSTER_IDS: frozenset[str] = frozenset({
    "wave-scoped", "redefined", "mixed",
})


# ---------------------------------------------------------------------------
# Immutability, all the way down
# ---------------------------------------------------------------------------
#
# A PopulationRecord holds only strings, so making the top-level mapping
# immutable is enough.  A SamplingRecord holds nested mappings
# (`stratification`, `selection`, `panel`) and lists (`stage_units`,
# `explicit_labels`, `oversamples`), and `sampling_records` is lru_cached: a
# caller who did `rec['stratification']['variable'] = ...` would poison every
# later reader in the process.  So nested values are frozen too -- as `dict` /
# `list` SUBCLASSES, not `MappingProxyType` / `tuple`, for the two measured
# reasons the PopulationRecord docstring gives: `json.dumps` (and therefore
# `df.to_parquet()`) accepts them, and they compare EQUAL to the plain
# dict/list a parquet round-trip hands back (a tuple would not: `(1,) != [1]`),
# which is what pandas propagates `attrs` on.

def _immutable(self, *args: Any, **kwargs: Any):
    raise TypeError(
        f"{type(self).__name__} is immutable: sampling records come from an "
        "lru_cached loader and ride on df.attrs, so a mutation would be "
        "visible to every other reader. Build a new value, or copy it "
        "(dict(...) / list(...))."
    )


class _FrozenDict(dict):
    """A nested mapping inside a :class:`SamplingRecord`."""

    __slots__ = ()
    __setitem__ = __delitem__ = _immutable
    update = setdefault = pop = popitem = clear = __ior__ = _immutable

    def __hash__(self) -> int:
        return hash(json.dumps(self, sort_keys=True, default=str))

    def __reduce__(self):
        return (self.__class__, (dict(self),))

    def __copy__(self):
        return self

    def __deepcopy__(self, memo):
        return self


class _FrozenList(list):
    """A nested list inside a :class:`SamplingRecord`."""

    __slots__ = ()
    __setitem__ = __delitem__ = __iadd__ = __imul__ = _immutable
    append = extend = insert = remove = pop = clear = sort = reverse = _immutable

    def __hash__(self) -> int:
        return hash(json.dumps(self, sort_keys=True, default=str))

    def __reduce__(self):
        return (self.__class__, (list(self),))

    def __copy__(self):
        return self

    def __deepcopy__(self, memo):
        return self


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return _FrozenDict({str(k): _freeze(v) for k, v in value.items()})
    if isinstance(value, (list, tuple)):
        return _FrozenList(_freeze(v) for v in value)
    return value


class SamplingRecord(dict):
    """How one ``(country, wave)`` cell's sample was drawn.

    A ``dict`` subclass, for every reason :class:`population.PopulationRecord`
    gives (``json.dumps`` accepts it so ``df.to_parquet()`` keeps working;
    equality is by value, which is what pandas propagates ``attrs`` on; both
    ``rec['field']`` and ``rec.field`` work, on the object in ``attrs`` too).
    Two differences, both forced by content:

    * nested values are frozen too (see ``_freeze``), and
    * ``__hash__`` hashes a canonical JSON form -- ``hash(tuple(sorted(
      self.items())))``, population's spelling, raises ``TypeError`` on the
      lists and mappings this record carries.

    Absent optional fields are dropped from the mapping (an explicit ``null``
    in config is the same fact as an absent key, and dropping it keeps
    ``attrs`` small); reading one as an attribute returns ``None``.  Nested
    blocks keep their ``null`` values verbatim -- that is where the exemplar
    writes "absence is written, not omitted" (``selection.psu: null`` beside a
    ``_status`` saying what was searched).
    """

    #: Every top-level field a record may carry -- exactly the exemplar's.
    _FIELDS: tuple[str, ...] = (
        "country", "wave",
        # the design triple: travels together, see from_config
        "design_tag", "source_type", "confidence",
        "survey", "stages", "stages_note", "stage_units", "psu", "frame",
        "stratification", "selection", "take_per_psu", "allocation",
        "panel", "oversamples",
        "source_file", "locator", "design_statement",
        "documentation_status", "notes", "record_source",
        "served_strata",  # GH #1577, what the served strata column holds
        "served_strata_by_component",  # GH #1577, mixed samples
        "location",       # GH #2236, source of a served cluster point
        "geography",      # GH #2619, what the served area labels mean
    )
    #: The design triple.  ``design_tag`` alone is an editorial reading
    #: presented as a fact; see the module docstring.
    _DESIGN_TRIPLE: tuple[str, ...] = ("design_tag", "source_type", "confidence")
    #: Top-level blocks that carry their OWN provenance, so an entry holding
    #: only these is a record without the design triple (GH #942 ``panel``,
    #: GH #1577 ``served_strata``, GH #2236 ``location``, GH #2619 ``geography``).
    _SELF_VOUCHING: frozenset[str] = frozenset({
        "panel", "served_strata", "served_strata_by_component", "location", "geography",
    })
    #: Fields that are claims about a DOCUMENT, and so may not appear on a
    #: record whose source is not one.
    _DOCUMENT_ONLY: tuple[str, ...] = ("design_statement", "documentation_status")

    __slots__ = ()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        data = dict(*args, **kwargs)
        unknown = sorted(set(data) - set(self._FIELDS))
        if unknown:
            raise TypeError(
                f"SamplingRecord got unexpected field(s) {unknown}; "
                f"known fields are {list(self._FIELDS)}"
            )
        missing = [f for f in ("country", "wave") if data.get(f) is None]
        if missing:
            raise TypeError(
                f"SamplingRecord is missing required field(s) {missing}"
            )
        # ``dict.__init__`` is C-level and does not route through the
        # overridden ``__setitem__``, so this is the one legal write.
        dict.__init__(self, {k: _freeze(data[k]) for k in self._FIELDS
                             if data.get(k) is not None})

    # -- attribute access --------------------------------------------------
    def __getattr__(self, name: str) -> Any:
        if name in self._FIELDS:
            return self.get(name)
        raise AttributeError(
            f"{type(self).__name__!r} object has no attribute {name!r}"
        )

    @property
    def documented(self) -> bool:
        """``True`` only when the design statement came from a document.

        ``derived-from-data`` (inferred from ``sample()``), ``not-found`` and
        the library's ``unrecorded`` placeholder are all ``False`` -- so a
        consumer asking "does a document say this?" cannot get the wrong
        answer by forgetting which source types count.
        """
        return self.get("source_type") in DOCUMENTED_SOURCE_TYPES

    @property
    def cluster_id_continuity(self) -> str | None:
        """``panel.cluster_id_continuity`` -- whether ``v`` denotes the same
        cluster as in the preceding wave (GH #942) -- or ``None``."""
        return (self.get("panel") or {}).get("cluster_id_continuity")

    @property
    def household_continuity(self) -> str | None:
        """``panel.household_continuity`` (GH #942), or ``None``."""
        return (self.get("panel") or {}).get("household_continuity")

    @property
    def strata_holds(self) -> str | None:
        """Return the whole-wave ``served_strata.holds`` tag, if recorded.

        For a mixed wave with ``served_strata_by_component`` this is
        ``None``. Use each row's ``SampleComponent`` to look up its block.
        An explicit ``absent`` means the wave serves no stratum.
        """
        return (self.get("served_strata") or {}).get("holds")

    def __repr__(self) -> str:
        inner = ", ".join(f"{k}={self[k]!r}" for k in self._FIELDS if k in self)
        return f"SamplingRecord({inner})"

    # -- immutability ------------------------------------------------------
    __setitem__ = _immutable
    __delitem__ = _immutable
    update = _immutable
    setdefault = _immutable
    pop = _immutable
    popitem = _immutable
    clear = _immutable
    __ior__ = _immutable

    def __hash__(self) -> int:                     # dict sets this to None
        return hash(json.dumps(self, sort_keys=True, default=str))

    def __reduce__(self):
        """Pickle via ``__init__``, not by replaying ``__setitem__`` (which the
        immutability guard rejects).  See PopulationRecord."""
        return (self.__class__, (dict(self),))

    # pandas deepcopies ``df.attrs`` on EVERY operation that propagates them.
    # An immutable value is its own deep copy, so hand back ``self`` rather
    # than rebuilding a nested record per propagation.
    def __copy__(self):
        return self

    def __deepcopy__(self, memo):
        return self

    # ---------------------------------------------------------------------
    @classmethod
    def from_config(cls, country: str, wave: str,
                    block: Mapping[str, Any]) -> "SamplingRecord":
        """Build from one ``sampling.yml`` entry, validating everything.

        Raises ``ValueError`` on: a field outside the frozen set (at any
        nesting level); a value outside a controlled vocabulary; a design
        record missing any of ``design_tag`` / ``source_type`` /
        ``confidence``; a non-documentary record carrying a document quote or
        a documentation status; or a value ``json`` cannot serialise (which
        would turn a user's ``df.to_parquet()`` into a ``TypeError``).
        """
        where = f"{country}/{wave}"
        if not isinstance(block, Mapping):
            raise ValueError(f"{where}: a sampling record must be a mapping, "
                             f"got {type(block).__name__}")
        allowed = set(cls._FIELDS) - {"country", "wave"}
        unknown = sorted(set(block) - allowed)
        if unknown:
            raise ValueError(
                f"{where}: unknown sampling field(s) {unknown}. The vocabulary "
                f"is frozen (GH #793); known fields are {sorted(allowed)}"
            )
        if not block:
            raise ValueError(f"{where}: empty sampling record")

        # A PANEL-ONLY entry -- the `panel:` block and nothing else -- is a
        # record too (GH #942 ruling, option A: "land the panel: block now"),
        # so the design triple is required iff any DESIGN field is present.
        # The panel block then carries its own provenance; see _check_panel.
        # GH #1577: `served_strata` vouches for itself the same way, so an
        # entry of `served_strata` (with or without `panel`) is a record too
        # -- which is what lets a FIRST wave, which has no boundary and so no
        # `panel`, say what its `strata` holds.
        is_design = bool(set(block) - cls._SELF_VOUCHING)
        if not is_design and all(block.get(k) is None
                                 for k in cls._SELF_VOUCHING):
            raise ValueError(f"{where}: empty sampling record")
        _check_panel(where, block.get("panel"), panel_only=not is_design)
        by_component = block.get("served_strata_by_component")
        if by_component is None:
            _check_served_strata(where, country, block.get("served_strata"))
        else:
            if block.get("served_strata") is not None:
                raise ValueError(f"{where}: choose either served_strata or "
                                 "served_strata_by_component for this wave.")
            _check_component_strata(where, country, by_component)
        _check_location(country, wave, block.get("location"))
        _check_geography(where, block.get("geography"))
        if not is_design:
            return cls._finish(country, wave, block)

        missing = [k for k in cls._DESIGN_TRIPLE if not block.get(k)]
        if missing:
            raise ValueError(
                f"{where}: sampling record is missing {missing}. design_tag, "
                "source_type and confidence must travel together -- a tag "
                "without its provenance and confidence is an editorial reading "
                "presented as a fact."
            )
        _check_vocab(where, "design_tag", block["design_tag"], DESIGN_TAGS)
        _check_vocab(where, "source_type", block["source_type"], SOURCE_TYPES)
        _check_vocab(where, "confidence", block["confidence"], CONFIDENCE_LEVELS)
        if (block["design_tag"] == "not-stated"
                and block["source_type"] not in NOT_STATED_SOURCE_TYPES):
            raise ValueError(
                f"{where}: design_tag 'not-stated' says nothing states a design, "
                f"so source_type must be one of {sorted(NOT_STATED_SOURCE_TYPES)}, "
                f"not {block['source_type']!r} (GH #1134)."
            )
        if block.get("documentation_status") is not None:
            _check_vocab(where, "documentation_status",
                         block["documentation_status"], DOCUMENTATION_STATUSES)
        if str(block["source_type"]) not in DOCUMENTED_SOURCE_TYPES:
            claimed = [k for k in cls._DOCUMENT_ONLY if block.get(k) is not None]
            if claimed:
                raise ValueError(
                    f"{where}: source_type={block['source_type']!r} is not "
                    f"documentation, so the record may not carry {claimed} -- "
                    "those are claims about a document. A derived-from-data "
                    "reading must never be readable as documentation."
                )

        _check_nested(where, "stratification", block.get("stratification"),
                      _STRATIFICATION_FIELDS)
        _check_nested(where, "selection", block.get("selection"),
                      _SELECTION_FIELDS)
        oversamples = block.get("oversamples")
        if oversamples is not None:
            if not isinstance(oversamples, list):
                raise ValueError(f"{where}: oversamples must be a list")
            for i, entry in enumerate(oversamples):
                _check_nested(where, f"oversamples[{i}]", entry,
                              _OVERSAMPLE_FIELDS)
                if entry.get("status") is not None:
                    _check_vocab(where, f"oversamples[{i}].status",
                                 entry["status"], OVERSAMPLE_STATUSES)
        return cls._finish(country, wave, block)

    @classmethod
    def _finish(cls, country: str, wave: str,
                block: Mapping[str, Any]) -> "SamplingRecord":
        where = f"{country}/{wave}"
        try:
            json.dumps(dict(block), allow_nan=False)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"{where}: sampling record is not JSON-serialisable ({exc}); "
                "it rides on df.attrs, which df.to_parquet() writes as JSON. "
                "Quote the value in sampling.yml."
            ) from exc
        return cls(country=country, wave=wave, **dict(block))

    @classmethod
    def unrecorded(cls, country: str, wave: str) -> "SamplingRecord":
        """A placeholder for a wave with no entry in config.

        Built by the library, never read from config: ``UNRECORDED_TAG`` is
        rejected by :meth:`from_config`.
        """
        return cls(
            country=country, wave=wave,
            design_tag=UNRECORDED_TAG, source_type="not-swept",
            confidence="none",
            notes="No sampling record for this wave. Nobody has curated it "
                  "(or its `t` label is not a wave label). This is an absence "
                  "of information, not a finding.",
        )

    def to_dict(self) -> dict[str, Any]:
        """Plain-``dict`` copy (nested values stay frozen subclasses)."""
        return dict(self)


#: Where a vocabulary came from, for the refusal message.  The default is the
#: module's original wording; `served_strata.holds` (GH #1577) is not the
#: Uganda exemplar's and names its own origin (red team F8).
_VOCAB_ORIGIN_DEFAULT = "frozen from the Uganda exemplar, GH #793"
_STRATA_HOLDS_ORIGIN = ("added by GH #1577, each value with its first record, "
                        "under GH #1134's rule")


def _check_vocab(where: str, field: str, value: Any,
                 allowed: frozenset[str], *,
                 origin: str = _VOCAB_ORIGIN_DEFAULT) -> None:
    if str(value) not in allowed:
        raise ValueError(
            f"{where}: {field}={value!r} is not in the controlled vocabulary "
            f"{sorted(allowed)} ({origin}; widening it is a decision, made in "
            "lsms_library/sampling.py)"
        )


def _check_nested(where: str, name: str, block: Any,
                  allowed: frozenset[str]) -> None:
    if block is None:
        return
    if not isinstance(block, Mapping):
        raise ValueError(f"{where}: {name} must be a mapping, "
                         f"got {type(block).__name__}")
    unknown = sorted(set(block) - allowed)
    if unknown:
        raise ValueError(
            f"{where}: unknown field(s) {unknown} in {name}. The vocabulary is "
            f"frozen (GH #793); known fields are {sorted(allowed)}"
        )


def _check_panel(where: str, panel: Any, *, panel_only: bool) -> None:
    """Validate a ``panel:`` block (GH #793 fields + the GH #942 declaration).

    * Field names are frozen, as everywhere.
    * ``household_continuity`` and ``cluster_id_continuity`` come TOGETHER
      (the two orthogonal facts of one boundary; ``unknown`` /
      ``unobservable`` exist so neither has to be omitted).
    * A continuity declaration carries its OWN ``source_type`` and
      ``confidence`` -- the record's design triple describes the design
      statement, not this reading -- and a ``locator`` unless the source is
      ``not-found`` (DESIGN §3.3: "source_type / confidence / locator,
      refused if absent").  A panel-only entry needs its own pair even
      without continuity, since nothing else vouches for it.
    * Every ``cluster_id_continuity`` but ``stable`` needs a
      ``cluster_id_note`` -- "``unobservable`` is a recorded verdict with a
      reason, not an exemption" (DESIGN §4), and the note is what the warning
      quotes.
    """
    if panel is None:
        # An entry with neither a design field nor a self-vouching block is
        # refused as empty by from_config, before this is called.
        return
    _check_nested(where, "panel", panel, _PANEL_FIELDS)
    hh = panel.get("household_continuity")
    cl = panel.get("cluster_id_continuity")
    if (hh is None) != (cl is None):
        raise ValueError(
            f"{where}: panel declares only one of household_continuity / "
            "cluster_id_continuity. They are the two orthogonal facts of one "
            "wave boundary (GH #942): declare both, using 'unknown' / "
            "'unobservable' where a fact cannot be determined.")
    if hh is not None:
        _check_vocab(where, "panel.household_continuity", hh,
                     HOUSEHOLD_CONTINUITY)
        _check_vocab(where, "panel.cluster_id_continuity", cl,
                     CLUSTER_ID_CONTINUITY)
    if hh is not None or panel_only:
        missing = [k for k in ("source_type", "confidence") if not panel.get(k)]
        if missing:
            raise ValueError(
                f"{where}: panel block is missing {missing}. A continuity "
                "reading travels with its own provenance and confidence -- "
                "the design triple describes the design statement, not this.")
    for field, allowed in (("source_type", SOURCE_TYPES),
                           ("confidence", CONFIDENCE_LEVELS)):
        if panel.get(field) is not None:
            _check_vocab(where, f"panel.{field}", panel[field], allowed)
    if hh is not None and panel.get("source_type") != "not-found" \
            and not panel.get("locator"):
        raise ValueError(
            f"{where}: a continuity declaration needs a panel.locator (where "
            "the statement or the measurement can be found).")
    if cl is not None and cl != "stable" and not panel.get("cluster_id_note"):
        raise ValueError(
            f"{where}: cluster_id_continuity={cl!r} needs a cluster_id_note "
            "saying why -- it is what the Country-level warning quotes.")
    if panel.get("cluster_id_measurement") is not None:
        _check_measurement(where, panel["cluster_id_measurement"],
                           continuity=cl)


def _check_measurement(where: str, block: Any, *, continuity: Any) -> None:
    """Validate a ``panel.cluster_id_measurement`` block (GH #1135).

    * Field names are frozen (``_MEASUREMENT_FIELDS``).
    * It sizes a boundary the warning fires on, so the panel's
      ``cluster_id_continuity`` must be ``wave-scoped`` / ``redefined`` /
      ``mixed``: a ``stable`` or ``unobservable`` boundary is never printed,
      and a size on it would be a number nobody reads.
    * Its own provenance: ``source_type`` and ``confidence`` (controlled) and a
      non-empty string ``locator``.  ``not-found`` is refused -- a measurement
      nobody found is expressed by leaving the count out ("not measured").
    * ``locator`` / ``mover_rule`` / ``note`` are non-empty strings.
    * At least one count; every count present is a plain non-negative
      ``int`` (not ``bool``, not ``float``, not a string), so the shares the
      warning prints are computed from exact integers and never parsed from
      prose.  (Non-canonical YAML integers -- ``012``, ``0x10``, ``1_493`` --
      are refused earlier, by the loader.)
    * ``not_applicable`` lists count names, none of which is also given.
    * Coherence: K <= D <= N, net <= D, net <= N, K <= N; a household
      count needs its denominator ``linked_households``.
    * ``mover_rule`` comes with, and only with, the net-of-movers count: a
      net figure without its rule is unfalsifiable, and a rule without the
      figure describes nothing (put it in ``note``).
    """
    name = "panel.cluster_id_measurement"
    if not isinstance(block, Mapping):
        raise ValueError(f"{where}: {name} must be a mapping, "
                         f"got {type(block).__name__}")
    _check_nested(where, name, block, _MEASUREMENT_FIELDS)
    if continuity not in INCOMPARABLE_CLUSTER_IDS:
        raise ValueError(
            f"{where}: {name} sizes a boundary the warning fires on, but "
            f"cluster_id_continuity={continuity!r}; a measurement is allowed "
            f"only on {sorted(INCOMPARABLE_CLUSTER_IDS)} (GH #1135).")
    missing = [k for k in ("source_type", "confidence", "locator")
               if not block.get(k)]
    if missing:
        raise ValueError(
            f"{where}: {name} is missing {missing}. A measurement travels "
            "with its own provenance (GH #1135) -- the continuity reading's "
            "source does not vouch for the counts.")
    _check_vocab(where, f"{name}.source_type", block["source_type"],
                 SOURCE_TYPES)
    _check_vocab(where, f"{name}.confidence", block["confidence"],
                 CONFIDENCE_LEVELS)
    if block["source_type"] == "not-found":
        raise ValueError(
            f"{where}: {name}.source_type='not-found' -- a measurement that "
            "was looked for and not found is written by OMITTING the count; "
            "the warning then prints 'not measured'.")
    for k in ("locator", "mover_rule", "note"):
        v = block.get(k)
        if v is not None and (not isinstance(v, str) or not v.strip()):
            got = "an empty string" if isinstance(v, str) else type(v).__name__
            raise ValueError(
                f"{where}: {name}.{k} must be a non-empty string, got {got}.")
    na = block.get("not_applicable")
    if na is not None:
        if (not isinstance(na, list) or not na
                or any(not isinstance(x, str) for x in na)
                or len(set(na)) != len(na)
                or not set(na) <= set(_MEASUREMENT_COUNTS)):
            raise ValueError(
                f"{where}: {name}.not_applicable must be a non-empty list of "
                f"distinct count names from {list(_MEASUREMENT_COUNTS)}.")
        both = sorted(x for x in na if block.get(x) is not None)
        if both:
            raise ValueError(
                f"{where}: {name}: {both} is both given and not_applicable.")
    counts = {k: block.get(k) for k in _MEASUREMENT_COUNTS
              if block.get(k) is not None}
    if not counts:
        raise ValueError(
            f"{where}: {name} carries no count. Omit the block instead; the "
            "warning prints 'not measured' (GH #1135).")
    for k, v in counts.items():
        if type(v) is not int or v < 0:
            raise ValueError(
                f"{where}: {name}.{k}={v!r} must be a non-negative integer "
                "count (not a bool, float or string; null means not "
                "measured).")
    n = counts.get("linked_households")
    d = counts.get("households_changed")
    r = counts.get("households_changed_net_of_movers")
    k_ = counts.get("clusters_renumbered")
    if (d is not None or r is not None) and n is None:
        raise ValueError(
            f"{where}: {name} gives a household count without its "
            "denominator linked_households.")
    for num, num_name, den, den_name in (
            (d, "households_changed", n, "linked_households"),
            (r, "households_changed_net_of_movers", d, "households_changed"),
            (r, "households_changed_net_of_movers", n, "linked_households"),
            # each renumbered id holds at least one changed linked household
            (k_, "clusters_renumbered", d, "households_changed"),
            (k_, "clusters_renumbered", n, "linked_households")):
        if num is not None and den is not None and num > den:
            raise ValueError(
                f"{where}: {name}.{num_name}={num} exceeds {den_name}={den}.")
    if (r is None) != (not block.get("mover_rule")):
        raise ValueError(
            f"{where}: {name}: mover_rule comes with, and only with, "
            "households_changed_net_of_movers -- a net count must say how "
            "movers were told apart, and a rule with no net count describes "
            "nothing (put it in note).")


def _check_component_strata(where: str, country: str, blocks: Any) -> None:
    """Require a complete set of evidenced readings of the same column."""
    name = "served_strata_by_component"
    if not isinstance(blocks, Mapping) or set(blocks) not in _STRATA_COMPONENT_SETS:
        allowed = [sorted(group) for group in _STRATA_COMPONENT_SETS]
        raise ValueError(f"{where}: {name} must map a complete set of "
                         f"SampleComponent values to records. Known sets: {allowed}.")
    for component, block in blocks.items():
        if block is None:
            raise ValueError(f"{where}: {name}.{component} needs a strata record.")
        _check_served_strata(where, country, block, name=f"{name}.{component}")


def _check_served_strata(where: str, country: str, block: Any, *,
                         name: str = "served_strata") -> None:
    """Validate a ``served_strata`` block (GH #1577).

    * Field names are frozen (``_SERVED_STRATA_FIELDS``).
    * ``holds`` is required and controlled (``STRATA_HOLDS``).
    * Its own provenance: ``source_type`` and ``confidence`` (controlled) and
      a non-empty string ``locator`` -- the design triple, where a record has
      one, describes the design statement, not the served column.
      ``not-found`` is refused: the served column can always be read, so a
      wave that serves no stratum is ``holds: absent``, located where its
      absence was read.
    * A native value names the source ``variable`` it serves and carries no
      ``derivation``: a recorded value is not a construction.
    * ``decoded-code`` does the same: ``variable`` names the recorded code the
      lookup decodes, and a decode is not a construction (ruling R21 (a)).
    * ``geographic-proxy`` names the geographic ``variable`` only. Its
      values can be labels or codes. Neither identifies a survey design
      stratum without separate evidence.
    * ``remapped-label`` names both the producer's labelled ``variable``
      and the ``derivation`` that applies to changed labels.
    * ``constructed`` names its ``derivation`` and carries no ``variable``:
      the construction, its raw variables and its evidence stay in the
      registry entry, and restating them here would be a second copy to
      drift.  The key must be a registry key for this country's ``sample``
      table (``<country>::sample::<name>``); that it resolves to a shipped
      entry covering the wave is pinned by a test, not checked here, because
      this runs on every read.
    * ``absent`` carries neither: nothing is served, so nothing is named.
    * ``variable`` / ``derivation`` / ``note`` are non-empty strings.
    """
    if block is None:
        return
    if not isinstance(block, Mapping):
        raise ValueError(f"{where}: {name} must be a mapping, "
                         f"got {type(block).__name__}")
    _check_nested(where, name, block, _SERVED_STRATA_FIELDS)
    for k in ("holds", "variable", "derivation", "note", "source_type",
              "confidence", "locator"):
        v = block.get(k)
        if v is not None and (not isinstance(v, str) or not v.strip()):
            got = "an empty string" if isinstance(v, str) else type(v).__name__
            raise ValueError(
                f"{where}: {name}.{k} must be a non-empty string, got {got}.")
    missing = [k for k in ("holds", "source_type", "confidence", "locator")
               if not block.get(k)]
    if missing:
        raise ValueError(
            f"{where}: {name} is missing {missing}. What the served strata "
            "column holds is a reading, and it travels with its own "
            "provenance (GH #1577).")
    holds = block["holds"]
    _check_vocab(where, f"{name}.holds", holds, STRATA_HOLDS,
                 origin=_STRATA_HOLDS_ORIGIN)
    _check_vocab(where, f"{name}.source_type", block["source_type"],
                 SOURCE_TYPES)
    _check_vocab(where, f"{name}.confidence", block["confidence"],
                 CONFIDENCE_LEVELS)
    if block["source_type"] == "not-found":
        raise ValueError(
            f"{where}: {name}.source_type='not-found' -- the served column can "
            "always be read.  A wave that serves no stratum is "
            "`holds: absent`, with the source its absence was read from.")
    variable, key = block.get("variable"), block.get("derivation")
    if holds in NATIVE_STRATA or holds == "geographic-proxy":
        if variable is None:
            raise ValueError(
                f"{where}: {name}.holds={holds!r} serves a recorded variable; "
                "name it in `variable`.")
        if key is not None:
            raise ValueError(
                f"{where}: {name}.holds={holds!r} is a recorded value, so it "
                "has no derivation; a construction is `holds: constructed`.")
    elif holds == "decoded-code":
        if variable is None:
            raise ValueError(
                f"{where}: {name}.holds='decoded-code' decodes a recorded "
                "code; name that code's variable in `variable`, and the "
                "lookup in `locator`.")
        if key is not None:
            raise ValueError(
                f"{where}: {name}.holds='decoded-code' is a decode of one "
                "recorded variable, not a construction, so it has no "
                "derivation; a construction is `holds: constructed`.")
    elif holds in {"constructed", "remapped-label"}:
        if key is None:
            raise ValueError(
                f"{where}: {name}.holds={holds!r} needs `derivation`, the "
                "key for this operation in the derivations registry (GH #1577).")
        if holds == "remapped-label" and variable is None:
            raise ValueError(
                f"{where}: {name}.holds={holds!r} needs the original "
                "labelled stratum field in `variable`.")
        if holds == "constructed" and variable is not None:
            raise ValueError(
                f"{where}: {name}.holds='constructed' may not name a "
                "`variable`; the construction's raw variables are in its "
                f"registry entry {key!r}.")
        try:
            k_country, k_table, _name = _parse_derivation_key(key)
        except ValueError as exc:
            raise ValueError(f"{where}: {name}.derivation: {exc}") from None
        canonical = _format_derivation_key(k_country, k_table, _name)
        if key != canonical:
            raise ValueError(
                f"{where}: {name}.derivation={key!r} is not written as a "
                f"registry key; write it exactly as {canonical!r}.  A padded "
                "or re-spaced key matches no registry entry and no "
                "`Derivation` stamp (red team F2).")
        if k_country != country or k_table != "sample":
            raise ValueError(
                f"{where}: {name}.derivation={key!r} must be a key of "
                f"{country}'s `sample` table, '{country}::sample::<name>'.")
    else:                                                     # absent
        named = [k for k in ("variable", "derivation")
                 if block.get(k) is not None]
        if named:
            raise ValueError(
                f"{where}: {name}.holds='absent' serves nothing, so it may not "
                f"carry {named}; say what was searched in `locator` / `note`.")


def _check_geography(where: str, block: Any) -> None:
    """Check a wave's geography independently of its design and point source."""
    if block is None:
        return

    def check_mapping(name, value, allowed):
        if (not isinstance(value, Mapping) or not value
                or not all(isinstance(k, str) for k in value)):
            raise ValueError(f"{where}: {name} needs a non-empty mapping with string keys.")
        _check_nested(where, name, value, allowed)

    check_mapping("geography", block, frozenset(_GEOGRAPHY_COLUMNS))
    for table, fields in block.items():
        path = f"geography.{table}"
        check_mapping(path, fields, _GEOGRAPHY_COLUMNS[table])
        if table == "cluster_features" and not {"Region", "District"} <= fields.keys():
            raise ValueError(f"{where}: {path} needs Region and District, "
                             "including absent fields.")
        for field, info in fields.items():
            name = f"{path}.{field}"
            check_mapping(name, info, _GEOGRAPHY_FIELDS)
            _check_geography_field(where, name, info)
        # Validate all fields before looking up a parent's coverage.
        dependencies = TopologicalSorter()
        for field, info in fields.items():
            name = f"{path}.{field}"
            parents = info.get("parents", [])
            if parents == "unknown":
                continue
            if (not isinstance(parents, list)
                    or not all(isinstance(p, str) and p in fields for p in parents)
                    or len(set(parents)) != len(parents) or field in parents):
                raise ValueError(f"{where}: {name}.parents must be 'unknown' or a list "
                                 "of distinct other fields on the same table.")
            for parent in parents:
                if fields[parent]["coverage"] in {"absent", "blank"}:
                    raise ValueError(f"{where}: {name} cannot use {parent} as a parent "
                                     "without observed values. Use 'unknown' and add a note.")
            dependencies.add(field, *parents)
        try:
            dependencies.prepare()
        except CycleError as exc:
            raise ValueError(f"{where}: {path} has a cycle in its parent fields.") from exc


def _check_geography_field(where: str, name: str, info: Mapping[str, Any]) -> None:
    """A blank column can have a known definition. An absent one has no source."""
    for key, value in info.items():
        if key != "parents" and (not isinstance(value, str) or not value.strip()
                                or value != value.strip()):
            raise ValueError(f"{where}: {name}.{key} needs nonempty, unpadded text.")
    coverage = info.get("coverage")
    required = set(_GEOGRAPHY_EVIDENCE)
    if coverage == "absent":
        if _GEOGRAPHY_DEFINITION.intersection(info):
            raise ValueError(f"{where}: {name} is absent. Record the evidence "
                             "in locator or note.")
    elif coverage != "blank" or (_GEOGRAPHY_DEFINITION - {"source"}).intersection(info):
        required.update(_GEOGRAPHY_DEFINITION)
    if info.get("comparability") == "changed":
        required.add("note")
    missing = sorted(required - info.keys())
    if missing:
        raise ValueError(f"{where}: {name} is missing {missing}.")
    origin = "geographic field definitions, GH #2619"
    _check_vocab(where, f"{name}.coverage", coverage, _GEOGRAPHY_COVERAGE, origin=origin)
    if "comparability" in info:
        _check_vocab(where, f"{name}.comparability", info["comparability"],
                     _GEOGRAPHY_COMPARABILITY, origin=origin)
    _check_vocab(where, f"{name}.source_type", info["source_type"], SOURCE_TYPES)
    _check_vocab(where, f"{name}.confidence", info["confidence"], CONFIDENCE_LEVELS)


def _check_location(country: str, wave: str, block: Any) -> None:
    """Require an evidenced assignment for a point, or explicit absence."""
    if block is None:
        return
    where = f"{country}/{wave}"
    _check_nested(where, "location", block, _LOCATION_FIELDS)
    for key, value in block.items():
        if not isinstance(value, str) or not value.strip() or value != value.strip():
            raise ValueError(f"{where}: location.{key} must be a non-empty, "
                             "unpadded string.")
    linkage = block.get("linkage")
    required = {"linkage", "source_type", "confidence", "locator"}
    if linkage != "absent":
        required.update(_LOCATION_SOURCE)
    if linkage == "shared":
        required.add("shared_with")
    if linkage == "borrowed":
        required.add("derivation")
    missing = sorted(required - set(block))
    if missing:
        raise ValueError(f"{where}: location is missing {missing}.")
    _check_vocab(where, "location.linkage", linkage, _LOCATION_LINKAGES,
                 origin="source of released points, GH #2236")
    _check_vocab(where, "location.source_type", block["source_type"],
                 SOURCE_TYPES - {"not-found"})
    _check_vocab(where, "location.confidence", block["confidence"], CONFIDENCE_LEVELS)
    if linkage != "shared" and "shared_with" in block:
        raise ValueError(f"{where}: location.shared_with requires shared linkage.")
    if linkage != "borrowed" and "derivation" in block:
        raise ValueError(f"{where}: location.derivation requires borrowed linkage.")
    if linkage == "absent":
        if _LOCATION_SOURCE.intersection(block):
            raise ValueError(f"{where}: an absent location has no point source.")
        return
    _check_vocab(where, "location.concept", block["concept"], _LOCATION_CONCEPTS,
                 origin="source of released points, GH #2236")
    source = block["source_wave"]
    period = block["source_period"]
    if "/" in period:
        span = period.split("/")
        if (len(span) != 2 or span[0] > span[1]
                or not all(re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", m) for m in span)):
            raise ValueError(f"{where}: location.source_period must give "
                             "ordered months YYYY-MM/YYYY-MM.")
    elif not re.fullmatch(r"[0-9]{4}(?:-[0-9]{2})?|unknown", period):
        raise ValueError(f"{where}: location.source_period must be a year, "
                         "a survey period YYYY-YY, a month span or 'unknown'.")
    measured = block["measurement_date"]
    if measured not in {"unknown", "varies"}:
        try:
            if date.fromisoformat(measured).isoformat() != measured:
                raise ValueError
        except ValueError:
            raise ValueError(f"{where}: location.measurement_date must be "
                             "YYYY-MM-DD, 'varies' or 'unknown'.") from None
    if linkage == "same-wave" and source != wave:
        raise ValueError(f"{where}: same-wave location.source_wave must be {wave!r}.")
    if linkage == "borrowed":
        if source in {wave, "unknown"}:
            raise ValueError(f"{where}: borrowed location.source_wave must name another wave.")
        key = block["derivation"]
        try:
            _, _, name = _parse_derivation_key(key)
        except ValueError as exc:
            raise ValueError(f"{where}: location.derivation: {exc}") from None
        if key != _format_derivation_key(country, "cluster_features", name):
            raise ValueError(f"{where}: location.derivation must name a "
                             f"{country} cluster_features rule.")
    if linkage == "shared":
        if block["shared_with"] in {wave, "unknown"} or source == "unknown":
            raise ValueError(f"{where}: location.shared_with must name another "
                             "visit of a known source wave.")


# ---------------------------------------------------------------------------
# config loading
# ---------------------------------------------------------------------------

class _NonCanonicalIntError(ValueError):
    """An integer in ``sampling.yml`` spelled other than plain decimal."""


#: Plain decimal, optional minus, no leading zero.
_CANONICAL_INT = re.compile(r"-?(0|[1-9][0-9]*)")


class _DuplicateSamplingKeyError(ValueError):
    """A repeated explicit key in a sampling configuration mapping."""


class _SamplingLoader(UniqueKeySchemeLoader):
    """Refuse repeated mapping keys and require integers to be plain decimal.

    PyYAML implements YAML 1.1, which reads ``012`` as octal 10, ``0x10`` as
    16, ``1_493`` as 1493 and ``1:30`` (sexagesimal) as 90 -- silently.  A
    curated count is copied by hand from a note, so a leading zero is a typo,
    not an octal literal: refused at load (GH #1135 red team), as a config
    bug, not swallowed as an unreadable file.
    """

    def _duplicate_key_error(self, key, first, repeated):
        return _DuplicateSamplingKeyError(
            f"line {repeated.line + 1}: duplicate key {key!r} "
            f"(first declared at line {first.line + 1}).")


def _construct_canonical_int(loader: yaml.SafeLoader, node: yaml.Node) -> int:
    text = loader.construct_scalar(node)
    if not _CANONICAL_INT.fullmatch(str(text)):
        raise _NonCanonicalIntError(
            f"line {node.start_mark.line + 1}: integer {text!r} is not plain "
            "decimal; YAML 1.1 would read it as "
            f"{yaml.SafeLoader.construct_yaml_int(loader, node)!r}. Write the "
            "number in plain decimal (or quote it if it is not a number).")
    return int(text)


_SamplingLoader.add_constructor("tag:yaml.org,2002:int",
                                _construct_canonical_int)


def _sampling_path(country: str) -> Path:
    """Resolved via ``countries_root()`` so ``LSMS_COUNTRIES_ROOT`` is honoured
    (GH #436)."""
    return Path(countries_root()) / country / "_" / "sampling.yml"


@lru_cache(maxsize=None)
def sampling_records(country: str) -> dict[str, SamplingRecord]:
    """``{wave: SamplingRecord}`` for *country*, or ``{}`` when uncurated.

    Cached; call ``sampling_records.cache_clear()`` after changing
    ``LSMS_COUNTRIES_ROOT`` or editing config.

    Never raises for a missing or unreadable file -- this runs on every read,
    and a metadata annotation must not be able to break a data call.  A
    *malformed* record does raise, because that is a config bug someone must
    fix (``tests/test_sampling.py`` loads every shipped file).
    """
    path = _sampling_path(country)
    if not path.exists():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = yaml.load(fh, Loader=_SamplingLoader) or {}
    except (_DuplicateSamplingKeyError, _NonCanonicalIntError) as exc:
        raise ValueError(f"{path}: {exc}") from None
    except Exception as exc:                       # unreadable / invalid YAML
        warnings.warn(f"could not read {path}: {type(exc).__name__}: {exc}")
        return {}
    blocks = data.get("Sampling") or {}
    normalized = {}
    for raw_wave, block in blocks.items():
        wave = str(raw_wave)
        if wave in normalized:
            raise ValueError(f"{path}: duplicate wave {wave!r} after converting "
                             "wave keys to strings.")
        normalized[wave] = block
    return {wave: SamplingRecord.from_config(country, wave, block)
            for wave, block in normalized.items()}


# ---------------------------------------------------------------------------
# attaching to frames -- population's shape, plus `known_waves` (see
# records_for_frame for why the two differ)
# ---------------------------------------------------------------------------

def _wave_labels(df) -> list[str] | None:
    """The distinct ``t`` values of *df*, or ``None`` when it has no ``t``.

    Population's reader, plus one fast path: on a ``MultiIndex`` the labels
    are read off the level's CODES rather than by materialising the level --
    measured on GhanaLSS ``food_acquired`` (5.3M rows), 0.9 s per call the
    slow way, which this runs on every read of every table of a curated
    country.
    """
    try:
        names = list(df.index.names)
    except AttributeError:
        return None
    if isinstance(df.index, pd.MultiIndex) and "t" in names:
        n = names.index("t")
        codes = np.asarray(df.index.codes[n])
        used = np.unique(codes[codes >= 0])
        return sorted({str(df.index.levels[n][c]) for c in used})
    values = None
    if "t" in names:
        try:
            values = df.index.get_level_values("t")
        except (KeyError, ValueError):
            values = None
    if values is None and hasattr(df, "columns") and "t" in getattr(df, "columns", []):
        values = df["t"]
    if values is None:
        return None
    try:
        return sorted({str(v) for v in values.unique() if v is not None})
    except Exception:
        return None


def records_for_frame(df, country: str, *,
                      known_waves: Iterable[str] | None = None,
                      ) -> tuple[dict[str, SamplingRecord], str]:
    """``({wave: record}, resolution)`` for the waves *df* actually contains.

    ``exact`` with an ``unrecorded`` placeholder for any ``t`` the country did
    not curate, ``all-waves (no t axis)`` for a frame with no ``t``, and ``all-waves
    (no t value matched a wave label)`` when nothing matched -- an over-broad
    answer that announces itself beats a silent empty one.

    *known_waves* (keyword-only; ``Country._finalize_result`` passes
    ``self.waves``) is what "a wave label" means, and it is where this differs
    from :func:`population.records_for_frame`.  Population curates every wave,
    so a ``t`` that matches no record genuinely is not a wave label there.
    Here most countries leave their FIRST wave uncurated by design (it has no
    preceding boundary for ``panel:`` to describe), so judging "matched" by the
    records alone sent a one-wave frame of that first wave down the fallback --
    attaching every OTHER wave's record and calling a real wave label
    unmatched (red team r1, GH #793: ``Country('GhanaLSS').sample(waves=
    ['1987-88'])`` carried 1988-89 .. 2016-17).  With *known_waves*, the
    fallback fires only when no ``t`` is a known wave; otherwise the answer is
    ``exact``, with ``unrecorded`` placeholders.  ``None`` keeps the
    records-only reading.
    """
    recs = sampling_records(country)
    labels = _wave_labels(df)
    if labels is None:
        return dict(recs), "all-waves (no t axis)"
    matched = {t: recs[t] for t in labels if t in recs}
    if known_waves is None:
        is_wave_label = bool(matched)
    else:
        known = {str(w) for w in known_waves}
        is_wave_label = any(t in known for t in labels)
    if not is_wave_label and recs:
        return dict(recs), "all-waves (no t value matched a wave label)"
    for t in labels:
        if t not in matched:
            matched[t] = SamplingRecord.unrecorded(country, t)
    return matched, "exact"


def attach(df, country: str, *,
           known_waves: Iterable[str] | None = None) -> None:
    """Attach *country*'s sampling record to ``df.attrs``, in place.

    ``df.attrs['sampling'] == {country: {wave: SamplingRecord}}`` and
    ``df.attrs['sampling_resolution'] == {country: 'exact'}`` -- identical from
    ``Country(...)`` and ``Feature(...)``.  A country with no ``sampling.yml``
    gets nothing attached: absence is silence, exactly like population's
    ``{}``.  Pass *known_waves* (the country's ``Country.waves``) so a frame of
    an uncurated wave resolves ``exact``; see :func:`records_for_frame`.

    A warning boundary's record carries its size (GH #1135) nested at
    ``df.attrs['sampling'][country][wave]['panel']['cluster_id_measurement']``
    -- the same immutable mapping the warning's first line is printed from
    (counts, ``not_applicable``, ``note``, provenance; ``_MEASUREMENT_FIELDS``).
    A ``to_parquet`` round trip hands it back as a plain dict.

    Never raises.  This runs inside ``Country._finalize_result``, on every
    read of every table.
    """
    try:
        if not sampling_records(country):
            return
        recs, how = records_for_frame(df, country, known_waves=known_waves)
        if not recs:
            return
        existing = dict(df.attrs.get(ATTRS_KEY) or {})
        existing[country] = {w: r for w, r in sorted(recs.items())}
        df.attrs[ATTRS_KEY] = existing
        res = dict(df.attrs.get(ATTRS_RESOLUTION_KEY) or {})
        res[country] = how
        df.attrs[ATTRS_RESOLUTION_KEY] = res
    except Exception:                              # never break a data call
        pass


def merge_attrs(target, sources: Iterable[Mapping[str, Any]]) -> None:
    """Merge sampling ``attrs`` from per-country frames onto *target*.

    ``Feature()``'s cross-country ``concat`` drops ``attrs`` whenever its
    inputs disagree, and per-country records disagree by design -- see
    :func:`population.merge_attrs` and ``feature._ATTRS_CARRIERS``, which calls
    this.  A ``merge_attrs`` with no caller is how ``recall`` and
    ``derivations`` silently died until GH #873; this one is registered.
    """
    recs: dict[str, Any] = dict(target.attrs.get(ATTRS_KEY) or {})
    res: dict[str, Any] = dict(target.attrs.get(ATTRS_RESOLUTION_KEY) or {})
    for src in sources:
        if not src:
            continue
        for country, waves in (src.get(ATTRS_KEY) or {}).items():
            recs.setdefault(country, {}).update(waves)
        res.update(src.get(ATTRS_RESOLUTION_KEY) or {})
    if recs:
        target.attrs[ATTRS_KEY] = recs
    if res:
        target.attrs[ATTRS_RESOLUTION_KEY] = res


def records_from_attrs(df) -> list[SamplingRecord]:
    """Typed records from a frame's ``attrs`` -- records, or the plain dicts a
    ``to_parquet`` / ``read_parquet`` round trip hands back."""
    out: list[SamplingRecord] = []
    known = set(SamplingRecord._FIELDS)
    for country, waves in (df.attrs.get(ATTRS_KEY) or {}).items():
        for wave, block in waves.items():
            kwargs = {k: v for k, v in dict(block).items() if k in known}
            kwargs["country"] = country
            kwargs["wave"] = wave
            out.append(SamplingRecord(**kwargs))
    return out


# ---------------------------------------------------------------------------
# GH #942: the Country-level warning
# ---------------------------------------------------------------------------
#
# WHY AT `Country`, NOT AT `Feature`.  `PopulationHeterogeneityWarning` fires at
# `Feature()` because its hazard -- pooling different universes -- needs two
# countries.  This hazard needs two WAVES of ONE country: #942's own
# reproduction is `Country('GhanaLSS').household_characteristics(waves=[
# '1987-88', '1988-89'])`.  Copying population's placement would put the
# warning exactly where the bug is not (DESIGN §4.1; ruling 2026-10-18).
#
# WARN, NEVER FENCE, NEVER REWRITE.  Not one row, index value or column of any
# returned frame changes under any setting; the opt-in strict lever raises
# instead of warning.  No default `droplevel('v')` (a default that silently
# drops data -- what @ligon declined in #603), no crosswalk (out of scope by
# the same ruling), and NO ALLOWLIST: `unobservable` is a recorded verdict
# with a reason, not an exemption.
#
# WHICH BOUNDARIES COUNT.  A frame holding waves S is compared across every
# boundary from min(S) to max(S) in `Country.waves` order -- not only between
# adjacent members of S.  `waves=['1987-88', '1991-92']` crosses GLSS2's
# renumbering even though 1988-89 is not in the frame, and a per-boundary
# record cannot vouch for a pair of waves it does not describe.  The message
# says when a flagged boundary's endpoints are not both in the frame.
#
# ONCE PER CALL.  `_finalize_result` re-enters itself: the v-join
# (`_join_v_from_sample`) fetches `sample()` for ALL waves, and
# `_market_lookup` / `_valuation_geo` / `_location_lookup` fetch other tables.
# Those internal frames are not what the caller asked for, so a warning from
# them would name boundaries outside the request.  `outermost_call` wraps every
# generated table method and tracks the nesting depth in a ContextVar; only a
# `_finalize_result` running at depth 1 (or outside any table method) reports,
# and at most once per `(country, flagged boundaries)` per outermost call --
# which also dedupes the food-derived path (`food_acquired`, then the derived
# table, both finalised inside one `food_expenditures()` call).

_CLUSTER_STRICT_ENV = "LSMS_CLUSTER_STRICT"

#: First sentence of a note, capped -- the full record is on df.attrs.
_NOTE_CHARS = 240


class ClusterIdentityWarning(UserWarning):
    """A frame carries ``v`` across a wave boundary where ``v`` is not the
    same cluster id (GH #942).

    Its own class so callers, tests and CI can target it:
    ``warnings.simplefilter("error", ClusterIdentityWarning)``.  Advisory:
    nothing was dropped or rewritten.
    """


class ClusterIdentityError(Exception):
    """Raised instead of :class:`ClusterIdentityWarning` under
    ``LSMS_CLUSTER_STRICT=1``.

    Deliberately NOT a ``RuntimeError`` / ``ValueError`` / ``KeyError``: the
    derived-table paths in ``Country.__getattr__`` catch exactly those and
    fall back to a legacy build, which would turn a strict refusal into a
    silent second attempt.  Its own lever, not ``LSMS_GRAIN_STRICT`` /
    ``LSMS_READ_STRICT`` / ``LSMS_QUANTITY_STRICT``: a destroyed row, an empty
    column, an impossible value and an incomparable key are four concerns and
    ratchet separately.
    """


def _cluster_strict() -> bool:
    return os.environ.get(_CLUSTER_STRICT_ENV, "").lower() in {"1", "true", "yes"}


# (depth, keys already reported in this outermost call) or None outside any
# generated table method.
_CALL_STATE: contextvars.ContextVar = contextvars.ContextVar(
    "lsms_sampling_call_state", default=None)


def outermost_call(fn):
    """Wrap a generated ``Country`` table method so nested table fetches made
    while serving it are recognised as internal (see the note above)."""
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        state = _CALL_STATE.get()
        token = _CALL_STATE.set(
            (1, set()) if state is None else (state[0] + 1, state[1]))
        try:
            return fn(*args, **kwargs)
        finally:
            _CALL_STATE.reset(token)
    return wrapper


def _frame_waves(df) -> set[str] | None:
    """Distinct ``t`` values as a set (see :func:`_wave_labels`)."""
    labels = _wave_labels(df)
    return None if labels is None else set(labels)


def _first_sentence(text: Any) -> str:
    if not text:
        return ""
    flat = " ".join(str(text).split())
    cut = flat.find(". ")
    flat = flat if cut < 0 else flat[:cut + 1]
    return flat if len(flat) <= _NOTE_CHARS else flat[:_NOTE_CHARS - 3] + "..."


def audit_cluster_identity(df: Any, *, country: str, table: str,
                           waves: list[str]) -> dict[str, Any] | None:
    """The boundaries a frame's ``v`` crosses where ``v`` is not comparable.

    ``None`` -- the overwhelmingly common case -- when the country has no
    ``sampling.yml``, the frame carries no ``v`` (index level or column), it
    holds fewer than two waves of ``waves`` (the country's ``Country.waves``,
    in order), or no boundary between its first and last wave is declared
    ``wave-scoped`` / ``redefined`` / ``mixed``.
    """
    recs = sampling_records(country)
    if not recs or not isinstance(df, pd.DataFrame) or df.empty:
        return None
    if "v" not in list(df.index.names) and "v" not in df.columns:
        return None
    present = _frame_waves(df)
    if not present or len(present) < 2:
        return None
    order = [str(w) for w in waves]
    pos = sorted(i for i, w in enumerate(order) if w in present)
    if len(pos) < 2:
        return None
    flagged = []
    for j in range(pos[0] + 1, pos[-1] + 1):
        rec = recs.get(order[j])
        if rec is None or rec.cluster_id_continuity not in INCOMPARABLE_CLUSTER_IDS:
            continue
        panel = rec.get("panel") or {}
        flagged.append({
            "from": order[j - 1],
            "to": order[j],
            "cluster_id_continuity": rec.cluster_id_continuity,
            "household_continuity": rec.household_continuity,
            "source_type": panel.get("source_type"),
            "confidence": panel.get("confidence"),
            "locator": panel.get("locator"),
            "note": panel.get("cluster_id_note"),
            # GH #1135: the boundary's size, as curated (or None: not
            # measured).  Carried whole so `sampling_reports()` consumers
            # never parse the message.
            "measurement": panel.get("cluster_id_measurement"),
            "in_frame": order[j - 1] in present and order[j] in present,
        })
    if not flagged:
        return None
    return {
        "country": country,
        "table": table,
        "waves": [order[i] for i in pos],
        "boundaries": flagged,
    }


def _share(num: int, den: int) -> str:
    """``num / den`` as a percentage with at most two decimals, never
    rounding a partial share to ``0%`` or ``100%``."""
    s = f"{100.0 * num / den:.2f}".rstrip("0").rstrip(".")
    if s == "100" and num != den:
        return ">99.99%"
    if s == "0" and num != 0:
        return "<0.01%"
    return s + "%"


def _size_fragment(b: Mapping[str, Any]) -> str:
    """One boundary's size, for the warning's FIRST line (GH #1135 rulings,
    2026-10-23): what is measured, "not applicable" for a quantity that does
    not describe the boundary, and "not measured" for the rest.

    Built only from the curated integers in ``cluster_id_measurement`` --
    never from a note, never computed from the frame.  The all-causes share
    is labelled "counting movers" so it cannot be read as the ruled
    net-of-movers share, which is always stated separately.  A boundary that
    lies between the requested waves says so here too, not only on its detail
    line (SPAN, #1135 H2).
    """
    head = f"{b['from']} -> {b['to']}"
    if not b.get("in_frame", True):
        head += " (between the waves you asked for)"
    head += ": "
    m = b.get("measurement")
    if not m:
        return head + "size not measured"
    na = set(m.get("not_applicable") or ())

    def state(field: str, label: str) -> str:
        return f"{label}: {'not applicable' if field in na else 'not measured'}"

    k = m.get("clusters_renumbered")
    parts = [state("clusters_renumbered", "cluster ids renumbered")
             if k is None else
             f"{k:,} cluster id{'' if k == 1 else 's'} renumbered"]
    n = m.get("linked_households")
    d = m.get("households_changed")
    r = m.get("households_changed_net_of_movers")
    if n is None:
        parts.append(state("linked_households", "linked households"))
    elif n == 0:
        parts.append("no household is linked across it, so no household share")
    else:
        parts.append(
            state("households_changed", "households changing `v`")
            if d is None else
            f"{d:,} of {n:,} linked households ({_share(d, n)}) change `v` "
            "counting movers")
        parts.append(
            state("households_changed_net_of_movers", "net-of-movers share")
            if r is None else
            f"net-of-movers share: {r:,} of {n:,} ({_share(r, n)})")
    return head + "; ".join(parts)


def _format_cluster_report(report: dict[str, Any]) -> str:
    c = report["country"]
    # The FIRST line carries every flagged boundary's size (GH #1135): one
    # physical line, no truncation, so a reader can weigh a 0.67% boundary
    # against a 100% one before reading anything else.
    lines = [
        f"{c}/{report['table']}: `v` is not a comparable cluster id across "
        f"{len(report['boundaries'])} wave boundary(ies) in this frame "
        f"(waves {report['waves'][0]} .. {report['waves'][-1]}). Size by "
        "boundary -- "
        + " | ".join(_size_fragment(b) for b in report["boundaries"]) + "."]
    for b in report["boundaries"]:
        src = b["source_type"]
        how = (f"{src}, confidence {b['confidence']}" if src in
               DOCUMENTED_SOURCE_TYPES else
               f"{src}: MEASURED, not documented; confidence {b['confidence']}")
        m = b.get("measurement")
        if m:
            how += (f"; size: {m.get('source_type')}, confidence "
                    f"{m.get('confidence')}")
        where = "" if b["in_frame"] else (
            "; this boundary lies BETWEEN the waves you asked for")
        lines.append(
            f"  {b['from']} -> {b['to']}: cluster_id_continuity="
            f"{b['cluster_id_continuity']} (household_continuity="
            f"{b['household_continuity']}; {how}{where}) -- "
            f"{_first_sentence(b['note'])}")
    lines.append(
        "Rows are returned unchanged -- nothing was dropped or rewritten. "
        "Group on `v` within a wave, or `.droplevel('v')` before a cross-wave "
        "reshape, groupby or join; do not cluster standard errors on `v` "
        "across these waves. Declared in "
        f"{c}/_/sampling.yml (Country({c!r}).sampling[wave]['panel']). "
        f"Set {_CLUSTER_STRICT_ENV}=1 to make this fatal.")
    return "\n".join(lines)


# Reports filed during this process, keyed by (country, table).  A ledger, not
# `attrs`, for the reason GH #323 gives: attrs do not survive every operation.
_CLUSTER_LEDGER: dict[tuple[str, str], list[dict[str, Any]]] = {}


def check_cluster_identity(df: Any, *, country: str, table: str,
                           waves: list[str]) -> Any:
    """Warn (or, strict, raise) when *df*'s ``v`` crosses an incomparable
    boundary.  Returns *df* unchanged -- always, by contract.

    Called from ``Country._finalize_result``, which is in
    ``_build_registry._EXCLUDED_CALLABLES``; this function and
    :func:`audit_cluster_identity` are excluded too, so a re-worded warning
    never moves a build fingerprint.
    """
    state = _CALL_STATE.get()
    if state is not None and state[0] > 1:
        return df                     # an internal fetch, not the caller's frame
    try:
        report = audit_cluster_identity(df, country=country, table=table,
                                        waves=waves)
    except Exception as exc:                                   # noqa: BLE001
        warnings.warn(
            f"{country}/{table}: the cluster-identity audit could not run "
            f"({type(exc).__name__}: {exc}). The table itself is unaffected, "
            "but `v` is NOT known to be comparable across its waves.",
            ClusterIdentityWarning, stacklevel=2)
        return df
    if report is None:
        return df
    key = (country, tuple((b["from"], b["to"]) for b in report["boundaries"]))
    if state is not None:
        if key in state[1]:
            return df
        state[1].add(key)
    filed = _CLUSTER_LEDGER.setdefault((country, table), [])
    if report not in filed:
        filed.append(report)
    msg = _format_cluster_report(report)
    if _cluster_strict():
        raise ClusterIdentityError(msg)
    warnings.warn(msg, ClusterIdentityWarning, stacklevel=2)
    return df


def sampling_reports(country: str | None = None,
                     table: str | None = None) -> list[dict]:
    """Cluster-identity reports filed during this process (GH #942).

    The twin of ``null_read_reports()`` / ``quantity_reports()``: for tests,
    ``bench/feature_audit``, and anyone who silenced the warning.  Each report
    is ``{country, table, waves, boundaries}``; each boundary is ``{from, to,
    cluster_id_continuity, household_continuity, source_type, confidence,
    locator, note, measurement, in_frame}``, where ``measurement`` is that
    boundary's ``panel.cluster_id_measurement`` (or ``None``: not measured) --
    the integers the first line prints, so nobody parses the message (GH
    #1135).
    """
    out: list[dict[str, Any]] = []
    for (c, t), reports in _CLUSTER_LEDGER.items():
        if country is not None and c != country:
            continue
        if table is not None and t != table:
            continue
        out.extend(reports)
    return out


def _clear_sampling_reports() -> None:
    """For tests only -- the ledger is process-wide."""
    _CLUSTER_LEDGER.clear()
