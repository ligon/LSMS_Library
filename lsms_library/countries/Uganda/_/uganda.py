import numpy as np
import pandas as pd
from collections import defaultdict
from lsms_library._cfe import use_indices  # re-exported via formatting_functions
import warnings
import json
import functools

if __name__=='__main__':
    import sys
    sys.path.append('../../_')
    sys.path.append('../../../_')
    from local_tools import format_id, get_dataframe
else:
    from lsms_library.local_tools import format_id, get_dataframe
# Build code: an edit to household_rainfall.py rebuilds every Uganda table.
from lsms_library.household_rainfall import AVERAGE, RainfallSeries, melt_rainfall

def District(x):
    """Canonical District form across all Uganda waves.

    Pre-2018 waves source ``District`` from numeric Stata columns
    (``h1aq1``, ``h1aq1a``) which df_data_grabber stringifies to
    ``'101.0'``-style float-strings (CLAUDE.md: ``format_id`` is
    auto-applied to ``idxvars`` but NOT to ``myvars``).  Post-2018
    waves source from string columns (``district_name`` / ``district``)
    which need no normalisation but ``format_id`` is a no-op on them.

    Defining a country-level ``District`` formatter routes every
    Uganda ``District`` myvar through the canonical normalizer so
    cross-wave District values share an int-string encoding.
    GH #161.
    """
    return format_id(x)


def v(x):
    """Canonical cluster-id form for Uganda's ``v`` myvar across all tables.

    Uganda declares ``v`` as a ``myvar`` in ``sample`` (and elsewhere)
    rather than an ``idxvar``, so the auto-applied ``format_id`` does
    not fire and numeric cluster codes like ``10120402`` get
    float-stringified to ``'10120402.0'`` -- which silently fails to
    join against ``cluster_features.v`` and ``household_characteristics.v``
    where ``v`` is in ``idxvars`` and *does* go through ``format_id``.

    Defining a country-level ``v`` formatter routes every Uganda
    ``v`` myvar through ``format_id``, restoring the cross-table
    invariant.  ``format_id`` is a no-op on already-canonical strings
    (e.g., the ``parish_name`` strings in 2018-19, 2019-20) and maps
    empty strings to ``None`` (cleaning up the 565-row ``v == ''``
    leak in 2009-10's sample).

    GH #196.
    """
    return format_id(x)


def ea(x):
    """Canonical ``ea`` for a ``myvar`` (GH #689): ``format_id``, as for ``v``.

    ``GSEC1.ea`` is int16 and ``format_id`` is not auto-applied to ``myvars``,
    so an outer merge that widens the column to float would otherwise reach a
    consumer as ``'12.0'``.  See ``origin_ea`` for what the column means.
    """
    return format_id(x)


def _country_mapping_dirs():
    """Uganda's ``_/`` as the ``dirs`` of ``get_categorical_mapping``, from ``countries_root()``.

    The cascade's default ``dirs`` (``./``, ``../../_/``) are relative to the
    WORKING directory, so they find this country's ``categorical_mapping.org``
    only from a wave's or the country's ``_/`` -- a wave script under
    ``make``, or a test that changes directory.  ``Country.derivation_inputs``
    runs from wherever the caller is, and from anywhere else
    ``inputs_seed_visit_b_repeat`` raised ``KeyError: 'No table harmonize_crop
    ...'`` (PR #2206 review, finding 2).  No Uganda wave holds a
    ``categorical_mapping`` of its own (pinned by
    ``tests/test_gh2206_uganda_inputs_cwd.py``), so naming the country level
    resolves every table a build reads exactly as the cwd-relative default
    did; a wave-level table would NOT be consulted.  The cross-country level
    is still appended last by the cascade.
    """
    from lsms_library.paths import countries_root
    return [f"{countries_root() / 'Uganda' / '_'}/"]


def _read_comm_mapping(directory, table, key, value):
    from lsms_library.local_tools import get_categorical_mapping

    raw = get_categorical_mapping(tablename=table, idxvars=key,
                                  dirs=[str(directory)], **{value: value})
    return {format_id(k): format_id(v) for k, v in raw.items()}


@functools.lru_cache(maxsize=None)
def _comm_frame_ea_map():
    """``{7-character comm: 8-digit frame EA}`` from the reviewed table (GH #1133).

    Read from the ``comm_frame_ea`` table in THIS config tree's
    ``categorical_mapping.org`` (``Path(__file__)``: the framework loads this
    module from ``countries_root()``, so an ``LSMS_COUNTRIES_ROOT`` override is
    honoured).  The org reader parses an all-digit column to int64; both sides
    go back through ``format_id`` so the keys match the str ``comm`` of GSEC1.
    """
    from pathlib import Path
    return _read_comm_mapping(Path(__file__).resolve().parent,
                              'comm_frame_ea', 'comm7', 'comm8')


def comm_frame_ea(value):
    """Serve an early-wave ``comm`` as the 8-digit frame EA code (GH #1133).

    Declared in ``data_info.yml`` as ``v: [comm, {mappings: comm_frame_ea}]`` on
    ``sample`` and ``cluster_features`` in 2009-10 and 2010-11 -- the two waves
    whose GSEC1 renders ``comm`` as a 7-character string.  2005-06 and 2011-12
    write the same EA as an int32 8-digit code, so before this one EA carried
    two ids and ``v`` continuity across 2005-06 -> 2009-10 and 2010-11 ->
    2011-12 measured 0%.

    The lookup is the reviewed 370-row ``comm_frame_ea`` table, derived from
    household linkage and corroborated by the community files' own
    ``comm``/``comcod`` crosswalks -- NOT a digit rule.  320 of its 7-character
    codes are the 8-digit code with its 4th digit dropped (the "2005/06
    district definitions" form), but 50 re-code the district field (2010-11
    GSEC1 writes those EAs in 2010/11 district definitions, matching
    CSECTION1's ``comcod``), and no rule recovers those.  See the table's
    header comment and ``CONTENTS.org`` "``v`` across waves".

    * A blank ``comm`` stays ``None`` (``format_id``), so 2009-10's movers and
      split-offs still fall through to their ``@lat,lon`` bin.
    * A code the table does not hold is served AS-IS, never guessed: 2010-11
      ``1530040`` (one household; no linkage, no community-file row).

    Called with a one-column row (the ``mappings: <function>`` form hands the
    function ``df[['comm']]`` row-wise, as ``Burkina_Faso/2014``'s
    ``visit_p1`` receives its row) or with a scalar.  Defined beside ``v``
    rather than as ``v`` itself: the country ``v`` serves every wave, and the
    table must reach only the two 7-character waves.
    """
    return _render_comm_frame_ea(value, _comm_frame_ea_map)


def _render_comm_frame_ea(value, lookup):
    if isinstance(value, pd.Series):
        if len(value) != 1:
            raise ValueError(
                f"comm_frame_ea expects ONE source column (comm); got "
                f"{list(value.index)}")
        value = value.iloc[0]
    code = format_id(value)
    if code is None:
        return None
    return lookup().get(code, code)


@functools.lru_cache(maxsize=None)
def _comm_ea_map():
    """``{8-digit frame EA: ea}`` from the reviewed ``comm_ea`` table (GH #1459)."""
    from pathlib import Path
    return _read_comm_mapping(Path(__file__).resolve().parent,
                              'comm_ea', 'comm8', 'ea')


def comm_ea(value):
    """An early wave's ``comm`` as the design-PSU label ``ea`` (GH #1459).

    Declared in ``data_info.yml`` as ``ea: [comm, {mappings: comm_ea}]`` on
    ``sample`` in 2005-06 to 2011-12, where ``v`` is the frame EA under ``comm``.

    * A frame EA the survey later numbers (212 of 322) serves that number, through
      the reviewed ``comm_ea`` table.
    * A frame EA rotated out before it could be numbered (110) serves its own
      8-digit ``comm``, which cannot collide with the labels 1-430.
    * Anything else is ``None``: a blank ``comm`` (2009-10's movers, split-offs and
      no-location households) and a code that is not 8 digits (2010-11's ``1530040``,
      which ``comm_frame_ea`` serves as it stands).

    Like ``comm_frame_ea`` it takes a one-column row or a scalar, and it starts from
    ``comm_frame_ea``, because 2009-10 and 2010-11 write ``comm`` in 7 characters.
    """
    return _render_comm_ea(value, comm_frame_ea, _comm_ea_map)


def _render_comm_ea(value, render_frame, lookup):
    frame_ea = render_frame(value)
    if frame_ea is None or len(frame_ea) != 8 or not frame_ea.isdigit():
        return None
    return lookup().get(frame_ea, frame_ea)


def _provenance_comm_ea():
    """Return a mapper and numbering lookup local to one frame provenance call.

    Registry functions outlive a Wave formatter load. Read the current Org
    on each invocation, lazily and at most once per table, not once per row.
    """
    from lsms_library.paths import countries_root
    directory = countries_root() / 'Uganda' / '_'

    @functools.lru_cache(maxsize=1)
    def frame_lookup():
        return _read_comm_mapping(directory, 'comm_frame_ea', 'comm7', 'comm8')

    @functools.lru_cache(maxsize=1)
    def ea_lookup():
        return _read_comm_mapping(directory, 'comm_ea', 'comm8', 'ea')

    render_frame = functools.partial(_render_comm_frame_ea, lookup=frame_lookup)
    mapper = functools.partial(_render_comm_ea, render_frame=render_frame, lookup=ea_lookup)
    return mapper, ea_lookup


# ---------------------------------------------------------------------------
# GH #323 -- country-level df_edit hooks.
#
# Both of the functions below are dispatched by the framework as the named
# table's ``df_edit`` hook (``Wave.column_mapping`` ->
# ``final_mapping['df_edit'] = formatting_functions.get(request)``), for EVERY
# Uganda wave, because they live in the country module.  A wave that needs
# something different defines a function of the same name in its own
# ``_/mapping.py``, which wins.
#
# They exist because the framework's fallbacks are silent: a non-unique declared
# index is reduced with ``groupby().first()``, which takes the first NON-NULL
# value of each column INDEPENDENTLY and can therefore return a row that exists
# in no source record.  Neither of these hooks aggregates.  They make the grain
# EXPLICIT and then either prove the reduction lossless or say -- out loud --
# exactly what it could not resolve.  See
# SkunkWorks/grain_aggregation_policy.org and
# slurm_logs/DESIGN_grain_collapse_sites_2026-07-13.org.
# ---------------------------------------------------------------------------

_P7_MEMBER_CATEGORY = 'Household members'


def members_present_last7days(df):
    """Keep the HOUSEHOLD-MEMBER rows of a long-form GSEC15A (GH #323).

    The table was served as ``people_last7days`` until GH #2183 moved that
    name to person-level seven-day work; its values are unchanged.

    The question ("how many people were present in the last 7 days?") is asked
    separately for household MEMBERS and for VISITORS.  Through 2013-14 the two
    live in parallel COLUMNS and the YAML maps ``Men/Women/Boys/Girls`` onto the
    member block, leaving the visitor block unused:

    ===========  =========  =====================  =======================
    Wave         File       Member cols (used)     Visitor cols (ignored)
    ===========  =========  =====================  =======================
    2005-06      GSEC14     ``h14q1``--``h14q4``   ``h14q5``--``h14q8``
    2009-10      GSEC15A    ``h15a1``--``h15a4``   ``h15a5``--``h15a8``
    2013-14      GSEC15     ``T6FQ01a``--``d``     ``T6FQ01e``--``h``
    ===========  =========  =====================  =======================

    (Verified against the Stata variable labels: ``h14q1`` = "male adults hh
    members", ``h14q5`` = "male adults visitors", and so on.)

    From 2018-19 the questionnaire went LONG: the same distinction moved out of
    the column suffix and into a ROW category.  ``GSEC15A`` now carries exactly
    two rows per ``hhid``, discriminated by ``CEA01`` ("Household member/visitor")
    in {'Household members', 'Visitors'}, with ``CEA01A``--``CEA01D`` holding the
    counts *for the selected category*.  The extraction was never updated: the
    declared index stayed ``(i, t)``, so both rows collided on one tuple and
    ``_normalize_dataframe_index`` reduced them with ``groupby().first()`` --
    keeping whichever row the file happened to list first, which is a coin flip.

    The wave YAML now also extracts ``CEA01`` as the temporary myvar
    ``_category``; this hook selects the member rows and drops it, after which
    ``(i, t)`` is genuinely unique and the collapse never fires.

    Members-only is not a judgement call -- it is what the three earlier waves
    above already do.  If you want "people fed" = members + visitors, that is a
    DIFFERENT table and should be declared as one.

    On a wave whose member/visitor split is in COLUMNS there is no ``_category``
    to filter on and this is a pass-through -- but the uniqueness of the declared
    index is asserted either way, so a future long-form wave that forgets the
    ``_category`` myvar fails loudly here instead of silently returning visitor
    counts for half its households.
    """
    if '_category' in df.columns:
        cat = df['_category'].astype(str).str.strip()
        keep = cat == _P7_MEMBER_CATEGORY
        if not keep.any():
            raise ValueError(
                f"members_present_last7days: no rows with _category == "
                f"{_P7_MEMBER_CATEGORY!r}; observed categories are "
                f"{sorted(cat.unique())}.  The source's member/visitor label "
                f"changed -- fix the filter rather than letting the (i, t) "
                f"collapse pick a row at random (GH #323)."
            )
        df = df[keep].drop(columns='_category')
    if not df.index.is_unique:
        n_dup = int(df.index.duplicated().sum())
        raise ValueError(
            f"members_present_last7days: {n_dup} duplicate rows on the declared index "
            f"{list(df.index.names)}.  Uganda's post-2018 GSEC15A is LONG "
            f"(one row per member/visitor category); declare CEA01 as the "
            f"`_category` myvar so this hook can select the member rows.  "
            f"Collapsing them with .first() returns VISITOR counts for about "
            f"half the households (GH #323)."
        )
    return df




# ---------------------------------------------------------------------------
# people_last7days: seven-day work, person by person (GH #2183, "switch now")
# ---------------------------------------------------------------------------
#
# One row per person the activity module holds, at (t, i, pid), with the same
# columns as the other ISA countries: wage_work, SOB_work, farm_work (nullable
# booleans; a skipped question is NA, never False) and working_age (roster
# age at or above the module's own floor; NA where the age is unknown).  The
# household counts of people present in the last 7 days that this table name
# used to serve are now `members_present_last7days`, unchanged.
#
# Sources (questions asked of each member, "even if it was for only one hour"):
#   2009-10 .. 2015-16  GSEC8 Q4 wage / Q6 own business / Q8 unpaid help in a
#                       household business / Q12 the household's farm
#                       (h8q04/06/08/12 in 2009-10, h8q4/6/8/12 after);
#   2018-19, 2019-20    the same questions, s8q04 / s8q06 / s8q08 / s8q12;
#   2005-06             GSEC7 (Section 7A) col 2 wage employment (hh7q2),
#                       col 3 agriculture incl. own farm (hh7q3), col 4
#                       non-farm self-employment incl. family workers (hh7q4).
# SOB_work is Q6 OR Q8 (own business, or unpaid help in a household business;
# Malawi's IHS4 SOB_work reads the same pair, hh_e08 + hh_e09), True if either
# is Yes, False only if both are No, NA otherwise.
# The module floor is the questionnaire's: Section 8 "for all household
# members 5 years and above" in 2009-10 to 2011-12 (2005-06 Section 7: 5 and
# older), "10 years and above" from 2013-14.  The 2018-19 release holds only
# members aged 16 and over (CONTENTS.org), so every row it has is of age.
# 2011-12: a stated age of 99 with no birth year is unknown (GH #2068, U14 --
# the household_roster ruling), so working_age is NA there.
PEOPLE_LAST7DAYS_SOURCES = {
    '2005-06': {'hhid': 'HHID', 'pid': 'PID', 'wage': ['hh7q2'], 'sob': ['hh7q4'],
                'farm': ['hh7q3'], 'r_hhid': 'HHID', 'r_pid': 'PID', 'age': 'h2q9', 'floor': 5},
    '2009-10': {'hhid': 'HHID', 'pid': 'PID', 'wage': ['h8q04'], 'sob': ['h8q06', 'h8q08'],
                'farm': ['h8q12'], 'r_hhid': 'HHID', 'r_pid': 'PID', 'age': 'h2q8', 'floor': 5},
    '2010-11': {'hhid': 'HHID', 'pid': 'PID', 'wage': ['h8q4'], 'sob': ['h8q6', 'h8q8'],
                'farm': ['h8q12'], 'r_hhid': 'HHID', 'r_pid': 'PID', 'age': 'h2q8', 'floor': 5},
    '2011-12': {'hhid': 'HHID', 'pid': 'PID', 'wage': ['h8q4'], 'sob': ['h8q6', 'h8q8'],
                'farm': ['h8q12'], 'r_hhid': 'HHID', 'r_pid': 'PID', 'age': 'h2q8', 'floor': 5,
                'age_99_year': 'h2q9c'},
    '2013-14': {'hhid': 'HHID', 'pid': 'PID', 'wage': ['h8q4'], 'sob': ['h8q6', 'h8q8'],
                'farm': ['h8q12'], 'r_hhid': 'HHID', 'r_pid': 'PID', 'age': 'h2q8', 'floor': 10},
    '2015-16': {'hhid': 'hhid', 'pid': 'pid', 'wage': ['h8q4'], 'sob': ['h8q6', 'h8q8'],
                'farm': ['h8q12'], 'r_hhid': 'hhid', 'r_pid': 'pid', 'age': 'h2q8', 'floor': 10},
    '2018-19': {'hhid': 'hhid', 'pid': 'PID', 'wage': ['s8q04'], 'sob': ['s8q06', 's8q08'],
                'farm': ['s8q12'], 'r_hhid': 'hhid', 'r_pid': 'PID', 'age': 'h2q8', 'floor': 10},
    '2019-20': {'hhid': 'hhid', 'pid': 'pid', 'wage': ['s8q04'], 'sob': ['s8q06', 's8q08'],
                'farm': ['s8q12'], 'r_hhid': 'hhid', 'r_pid': 'pid', 'age': 'h2q8', 'floor': 10},
}


def _yes_no(series, where):
    """1 Yes / 2 No -> nullable boolean; a blank stays NA; any other code is refused."""
    s = pd.to_numeric(series, errors='raise')
    bad = s.notna() & ~s.isin([1, 2])
    if bad.any():
        raise ValueError(f'Uganda people_last7days {where}: codes outside 1 Yes / 2 No: '
                         f'{sorted(s[bad].unique().tolist())}')
    return s.map({1: True, 2: False}).astype('boolean')


def _any_yes(frame, cols, where):
    """Kleene OR of several Yes/No questions: True if any Yes, False if all No."""
    out = _yes_no(frame[cols[0]], f'{where} {cols[0]}')
    for c in cols[1:]:
        out = out | _yes_no(frame[c], f'{where} {c}')
    return out


def _stated_ages(wave, roster):
    """The GSEC2 stated age by ``(i, pid)``, ids as ``format_id`` gives them.

    Shared by people_last7days (``working_age``) and earnings (who is below
    Section 8's floor).  2011-12: an age of 99 with no birth year is unknown
    (GH #2068, U14).  A key the roster repeats gives no age.
    """
    src = PEOPLE_LAST7DAYS_SOURCES[wave]
    r_key = pd.MultiIndex.from_arrays([roster[src['r_hhid']].map(format_id).to_numpy(),
                                       roster[src['r_pid']].map(format_id).to_numpy()],
                                      names=['i', 'pid'])
    age = pd.to_numeric(roster[src['age']], errors='coerce')
    if src.get('age_99_year'):
        year = pd.to_numeric(roster[src['age_99_year']], errors='coerce')
        no_year = year.isna() | (year == 9999) | ~year.between(1900, 2100)
        age = age.mask((age == 99) & no_year)
    age = pd.Series(age.to_numpy(), index=r_key)
    age = age[~age.index.duplicated(keep=False)]     # an ambiguous roster key gives no age
    return age


def people_last7days_for_wave(wave, activity, roster):
    """One wave of person-level seven-day work (GH #2183).

    ``activity`` is the wave's activity module (GSEC8 / GSEC8_1 / GSEC7) and
    ``roster`` its GSEC2, both read with ``convert_categoricals=False``.
    Returns a frame indexed ``(t, i, pid)`` -- the ids formatted as the
    roster's YAML ``idxvars`` are (``format_id``) -- with ``wage_work``,
    ``SOB_work``, ``farm_work`` and ``working_age`` (nullable booleans).
    """
    src = PEOPLE_LAST7DAYS_SOURCES[wave]
    i = activity[src['hhid']].map(format_id)
    pid = activity[src['pid']].map(format_id)
    if i.isna().any() or pid.isna().any():
        raise ValueError(f'Uganda people_last7days {wave}: a blank household or person id')
    out = pd.DataFrame({
        # `.array` keeps the nullable boolean; `.to_numpy()` would hand an
        # object column (True / False / NA) to the parquet writer as text.
        'wage_work': _any_yes(activity, src['wage'], wave).array,
        'SOB_work': _any_yes(activity, src['sob'], wave).array,
        'farm_work': _any_yes(activity, src['farm'], wave).array,
    }, index=pd.MultiIndex.from_arrays([[wave] * len(activity), i.to_numpy(), pid.to_numpy()],
                                       names=['t', 'i', 'pid']))
    a = _stated_ages(wave, roster).reindex(out.index.droplevel('t'))
    a.index = out.index
    working = (a >= src['floor']).astype('boolean')
    working[a.isna().to_numpy()] = pd.NA
    out['working_age'] = working
    if not out.index.is_unique:
        raise ValueError(f'Uganda people_last7days {wave}: repeated (i, pid) in the activity file')
    return out


def cluster_features(df):
    """Project the household-grain cover page onto the ``(t, v)`` cluster grain.

    Uganda builds ``cluster_features`` from GSEC1, the household COVER PAGE, so
    the extraction is one row per HOUSEHOLD while the table is declared at
    ``(t, v)`` -- roughly a 4-10x inflation.  The reduction is intended (GH #161);
    what was not intended is that it was left UNDECLARED, so it fell through to
    the framework's ``groupby().first()``.  That reducer skips NA per column, so
    where the households of a cluster disagree it does not even return one of
    their rows -- it assembles a composite out of the first non-null value of
    each column independently, a "household" that appears nowhere in the survey.

    This hook makes the projection explicit and hands it to ``reduce_to_agreed``
    (``lsms_library.build_transforms``), whose contract is *lossless or loud*:

    * a cluster whose households AGREE collapses to that agreed row -- silently,
      because nothing is lost;
    * a household that reports nothing where another reports a value is an
      ABSENCE, not a contradiction, so the observed value survives (this is the
      bulk of Uganda's apparent "destruction": 2005-06 loses 2,551 rows to the
      Site-1 audit but has ZERO clusters whose households actually disagree on
      Region/Rural/District -- they differ only in whether the geovar carried a
      GPS fix);
    * a cluster whose households genuinely DISAGREE gets ``<NA>`` in the
      offending column plus a ``GrainConflictWarning`` naming it.

    ``on_conflict='na'`` rather than the default ``'raise'``, deliberately, and
    the reason is that Uganda's residual disagreements are properties of the
    SURVEY, not defects we can configure away:

    1. ``comm`` (2005-06 .. 2011-12) is the *2005-06 EA of origin*, which the
       panel carries forward when it tracks a mover.  A household that moved
       district still reports its origin EA, so its District/Region legitimately
       differ from its EA-mates'.  92 clusters in 2010-11, 97 in 2011-12.
    2. ``v`` is a PARISH from 2013-14 on, and a parish contains several
       enumeration areas -- some urban, some rural, each with its own geovar
       fix.  ``Rural`` and the GPS are therefore not parish attributes at all
       (70 / 65 / 122 / 122 clusters conflict on Rural in 2013-14 / 2015-16 /
       2018-19 / 2019-20).

    Neither can be resolved from this table, and picking a winner is the bug.
    ``<NA>`` + a warning is the honest answer; per-household ``Rural`` / ``Region``
    / ``District`` remain exact in ``sample()``, which is their proper home.

    NOT reduced with an average.  Where the within-cluster GPS varies at all it
    varies by a MEDIAN of 4.6-42.9 km and by up to 584 km (measured, all waves):
    that is a broken cluster key, not a scatter of points around a centroid, and
    averaging it would smear two places into one and hide the evidence -- the
    same argument that retired core's ``.mean()`` on 2026-07-13.

    Explicit cover/frame membership receives the D2 household singleton before
    projection. Geo-only rows without membership remain excluded: in 2005-06
    the later geovar contains split-offs outside that wave's sample. No location
    or membership is inferred from non-null geographic attributes.
    """
    from lsms_library.build_transforms import reduce_to_agreed

    flat = df.reset_index()
    markers = [c for c in ('_cover', '_frame', '_ag_member') if c in flat]
    member = (flat[markers].notna().any(axis=1) if markers
              else pd.Series(False, index=flat.index))
    flat = _adopt_alternate_cover(flat, table='cluster_features')
    if 'i' in flat and 'v' in flat:
        flat['v'] = _with_singletons(flat['v'], flat['i'], where=member)
        flat = _mark_unlocated(flat, 'cluster_features')
    # The household level has no place in a cluster-grain table, and leaving it
    # in would make every multi-household cluster look like a conflict (`i` is
    # distinct by construction).  Drop it whether it arrived as an index level
    # or -- via the `dfs:` merge -- as a column.
    flat = flat.drop(columns=[c for c in ('i', 'index') if c in flat.columns])
    missing = [lvl for lvl in ('t', 'v') if lvl not in flat.columns]
    if missing:
        raise ValueError(
            f"cluster_features: {missing} absent from the extracted frame "
            f"(have {list(flat.columns)}).  The wave's data_info.yml must "
            f"supply `v` either as an idxvar or as a myvar."
        )
    n_blank = int(flat['v'].isna().sum())
    if n_blank:
        warnings.warn(
            f"Uganda/cluster_features: dropping {n_blank:,} household row(s) "
            f"with no cluster id (`v` is missing).  They cannot be addressed by "
            f"any consumer, and keeping them would put an unnamed cluster in a "
            f"table keyed on the cluster.  GH #323 (Site 3).",
            stacklevel=2,
        )
        flat = flat[flat['v'].notna()]
    return derive_borrowed_cluster_point(
        reduce_to_agreed(flat.set_index(['t', 'v']), on_conflict='na'))


# --- producer geovariables (GH #2236, #2240, #2242) ---------------------------
#
# Design and rulings: SkunkWorks/household_geovariables.org.  2005-06 ships a
# copy of the 2009-10 household geovariables file, and nothing of its own.

BORROWED_POINT_DERIVATION = 'Uganda::cluster_features::point-from-2009-10'
#: Survey wave -> (the file its points come from, the file's own `year`).
_BORROWED_POINT_FILES = {'2005-06': ('2009_UNPS_Geovars_0910.dta', 2009)}


def derive_borrowed_cluster_point(df):
    """Name the points of a wave whose geovariables were collected in a later one.

    Takes the ``(t, v)`` frame after the reduction, so a key is stamped only on a
    row that still serves a point; no value changes.  A key already on the row
    is kept beside this one.
    """
    present = [c for c in ('Latitude', 'Longitude') if c in df.columns]
    borrowed = df.index.get_level_values('t').isin(_BORROWED_POINT_FILES)
    if not present or not borrowed.any():
        return df
    out = df.copy()
    stamp = borrowed & out[present].notna().any(axis=1).to_numpy()
    if 'Derivation' not in out.columns:
        out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    held = out.loc[stamp, 'Derivation']
    out.loc[stamp, 'Derivation'] = [
        BORROWED_POINT_DERIVATION if pd.isna(k)
        else _MULTI_SEP.join(sorted({*k.split(_MULTI_SEP), BORROWED_POINT_DERIVATION}))
        for k in held]
    return out


def inputs_borrowed_cluster_point(wave='2005-06'):
    """The 2009-10 household records behind each 2005-06 point, at ``(t, v)``.

    One row per household of a served cluster with a point, by the files' own
    names: ``year`` is the geovariables file's survey year, ``source`` what the
    point was displaced from and ``hh_status`` whether the household had moved
    or split off by 2009-10.  Clusters whose households' points differ serve no
    point and are not returned.
    """
    from lsms_library.paths import countries_root
    if wave not in _BORROWED_POINT_FILES:
        raise ValueError(f'{BORROWED_POINT_DERIVATION} covers '
                         f'{sorted(_BORROWED_POINT_FILES)} only, not {wave!r}')
    data = countries_root() / 'Uganda' / wave / 'Data'
    points = ['lat_mod', 'lon_mod']
    geo = get_dataframe(str(data / _BORROWED_POINT_FILES[wave][0]))
    geo = geo[['HHID', 'year', 'hh_status', 'source', *points]].dropna(subset=points, how='all')
    cover = get_dataframe(str(data / 'GSEC1.dta'))[['HHID', 'comm']]
    out = geo.assign(_i=geo['HHID'].map(format_id)).merge(
        cover.assign(_i=cover['HHID'].map(format_id))[['_i', 'comm']], on='_i')
    out['v'] = out['comm'].map(format_id)
    agreed = (out.groupby('v')[points].transform('nunique') == 1).any(axis=1)
    return out[agreed].drop(columns='_i').assign(t=wave).set_index(['t', 'v']).sort_index()


class GeovariablesError(Exception):
    """A geovariables release does not hold what its declaration says."""


#: Wave -> catalogue number / file.  2005-06 is absent by ruling (2026-12-23):
#: its copy describes 2009-10, so it serves no rainfall and no offset type.
GEOVARIABLES_MEMBERS = {
    '2009-10': '1001/UNPS_Geovars_0910.dta',
    '2010-11': '2166/UNPS_Geovars_1011.dta',
    '2011-12': '2059/UNPS_Geovars_1112.dta',
}
#: `source`, "Location type used in generating modified coordinates".
_OFFSET_BASIS = {'Household': 'household', 'EA': 'enumeration area'}


def _one_wave(df, table):
    waves = sorted(set(df.index.get_level_values('t')))
    if len(waves) != 1 or waves[0] not in GEOVARIABLES_MEMBERS:
        raise GeovariablesError(f'Uganda/{table}: not declared for {waves}')
    return waves[0]


def household_geovariables(df):
    """What the released point was displaced from, and whether there is one (GH #2240).

    ``source`` and ``nogps`` only: the coordinates are not read.  The two must
    agree, a household being flagged ``nogps`` exactly where ``source`` is blank.
    """
    member = GEOVARIABLES_MEMBERS[_one_wave(df, 'household_geovariables')]
    source = df['source'].astype('string')
    nofix = pd.to_numeric(df['nogps'], errors='raise')
    unknown = sorted(set(source.dropna()) - set(_OFFSET_BASIS))
    if unknown or not set(nofix.dropna()) <= {1}:
        raise GeovariablesError(f'{member}: undeclared source {unknown} or nogps code')
    if (source.isna() != nofix.eq(1)).any():
        raise GeovariablesError(f'{member}: nogps is not flagged exactly where source is blank')
    out = pd.DataFrame({'SourceMember': member, 'OffsetBasis': source.map(_OFFSET_BASIS),
                        'PointStatus': 'released'}, index=df.index).astype('string')
    out.loc[nofix.eq(1), 'PointStatus'] = 'no GPS fix'
    out.attrs = dict(df.attrs)
    return out


def _rainfall_series(year):
    """The six amounts of one UNPS release, as its variable labels describe them."""
    main = {'bimodal': 'Jan-Jun', 'unimodal': 'Jan-Dec'}
    period = f'{year}-01/{year}-12'
    quarter, second = 'wettest quarter', 'second-season wettest quarter'
    return (
        RainfallSeries('anntot_avg', None, AVERAGE, 'year', 'Jan-Dec'),
        RainfallSeries('wetQ_avg', 'wetQ_avgstart', AVERAGE, quarter, main),
        RainfallSeries('wetQ2_avg', 'wetQ2_avgstart', AVERAGE, second, 'Jul-Dec', ('bimodal',)),
        RainfallSeries(f'anntot_{year}', None, period, 'year', 'Jan-Dec'),
        RainfallSeries(f'wetQ_{year}', f'wetQstart_{year}', period, quarter, main),
        RainfallSeries(f'wetQ2_{year}', f'wetQ2start_{year}', period, second, 'Jul-Dec',
                       ('bimodal',)),
    )


# The Basic Information Documents (2010-11 pp. 25 and 28; 2011-12 pp. 33 and 36):
# "All geospatial variables have been produced using the unmodified GPS data";
# product "NOAA CPC Rainfall Estimates (RFE)", 0.1 dd, averages 2001-2010.  The
# guide to the 2009-10 file is not held, so that wave states none of the three.
_STATED = dict(location_basis='unmodified household location',
               product='NOAA CPC Rainfall Estimates (RFE), 0.1 degree',
               normal_period='2001-2010')
RAINFALL_RELEASES = {
    '2009-10': (_rainfall_series(2009), dict(location_basis='not stated')),
    '2010-11': (_rainfall_series(2010), _STATED),
    '2011-12': (_rainfall_series(2011), _STATED),
}


def household_rainfall(df):
    """The producer's household rainfall, long by weather period and window (GH #2242)."""
    wave = _one_wave(df, 'household_rainfall')
    series, stated = RAINFALL_RELEASES[wave]
    return melt_rainfall(df, series, member=GEOVARIABLES_MEMBERS[wave], clock_start='January',
                         regime='rf_regime', **stated)


SINGLETON_V_PREFIX = 'unlocated'

#: Marker myvar of a wave's PRIMARY cover sub-df in a ``sample`` /
#: ``cluster_features`` ``dfs:`` block that also reads an alternate cover.
_COVER_MARKER = '_cover'
#: Prefix of the columns an ALTERNATE cover supplies (D1).
_ALT_COVER_PREFIX = '_ag_'
#: Marker myvar of a frame-extension sub-df: it contributes households only.
_FRAME_MARKER = '_frame'
#: Columns that only a cover page supplies, on ``cluster_features``.
_COVER_ATTRIBUTES = ('Region', 'Rural', 'District')


def locating_cover(df):
    """Validate a declared cover before joining; identical repeats are lossless.

    Conflicting source records require diagnosis even when HH precedence would
    later hide the secondary answer. No column-wise first/sum is permitted.
    """
    flat = df.reset_index().drop_duplicates()
    if flat.duplicated(['t', 'i']).any():
        raise ValueError('Uganda locating cover: conflicting duplicate household records')
    if flat['i'].isna().any():
        raise ValueError('Uganda locating cover: missing household identity')
    return flat.set_index(list(df.index.names))


locating_ag = locating_cover


def locating_frame(df):
    """Membership-only projection: distinct households, no geographic inference."""
    return locating_cover(df)


def singleton_v(hhid):
    """``unlocated-{hhid}``: a cluster id that can hold exactly one household.

    Built as ``Nigeria/_/nigeria.py``'s ``cluster_id`` builds its mover id --
    the prefix, a hyphen, and the household id through ``format_id`` -- and
    ``None`` when there is no household id.  ``format_id`` leaves the result
    unchanged, so the v-join's own ``format_id`` pass does not alter it.
    """
    hh = format_id(hhid)
    return f'{SINGLETON_V_PREFIX}-{hh}' if hh is not None else None


def derive_unlocated_identity(inputs):
    """D2 identity, not geography: one singleton per recorded household."""
    ids = inputs.index.get_level_values('i')
    return pd.Series([singleton_v(i) for i in ids], index=inputs.index, name='v')


def inputs_unlocated_identity(wave):
    """Original membership answers for households with no usable location.

    Check the finite, own-wave locating sources, never another wave's panel
    links. For 2009-10 the already-declared modified-GPS bin is usable only
    with both coordinates. Preserve each membership source's original ID name.
    """
    from lsms_library.paths import countries_root
    specs = {
        '2005-06': ('GSEC1.dta', 'HHID', ['comm'], []),
        '2009-10': ('GSEC1.dta', 'HHID', ['comm'], ['AGSEC3B.dta', 'GSEC12.dta']),
        '2010-11': ('GSEC1.dta', 'HHID', ['comm'], []),
        '2011-12': ('GSEC1.dta', 'HHID', ['comm'], ['AGSEC1.dta']),
        '2013-14': ('GSEC1.dta', 'HHID', ['h1aq4a'], []),
        '2015-16': ('gsec1.dta', 'HHID', ['parish_code'], ['AGSEC1.dta']),
        '2018-19': ('GSEC1.dta', 'hhid', ['distirct_name', 'parish_name'], ['AGSEC1.dta']),
        '2019-20': ('HH/gsec1.dta', 'hhid', ['district', 's1aq04a'], []),
    }
    main, idcol, location, extensions = specs[wave]
    base = countries_root() / 'Uganda' / wave / 'Data'
    cover = get_dataframe(str(base / main), convert_categoricals=False)
    covered = cover[idcol].map(format_id)
    located = set(covered.loc[cover[location].map(format_id).notna().all(axis=1)])
    pieces = []
    for name in [main] + extensions:
        raw = cover if name == main else get_dataframe(str(base / name), convert_categoricals=False)
        ids = raw[idcol].map(format_id)
        if wave == '2015-16' and name == 'AGSEC1.dta':
            eligible = ~ids.isin(covered) & raw.parish_code.map(format_id).notna()
            located.update(ids.loc[eligible])
        cols = [idcol] + [c for c in location if c in raw and c != idcol]
        piece = raw[cols].copy()
        piece['i'] = ids
        piece['_source'] = name
        piece['_source_row'] = np.arange(len(raw))
        pieces.append(piece)
    if wave == '2009-10':
        geo = get_dataframe(str(base / 'UNPS_Geovars_0910.dta'), convert_categoricals=False)
        located.update(geo.loc[geo[['lat_mod', 'lon_mod']].notna().all(axis=1), 'HHID'].map(format_id))
    out = pd.concat(pieces, ignore_index=True, sort=False)
    out = out.loc[out.i.notna() & ~out.i.isin(located)].copy()
    return out.assign(t=wave).set_index(['t', 'i'])


def _mark_unlocated(flat, table):
    """Disclose synthetic identity, including rows with no measured attributes."""
    mask = flat['v'].astype('string').str.startswith('unlocated-', na=False)
    if mask.any():
        if 'Derivation' not in flat:
            flat['Derivation'] = pd.Series(pd.NA, index=flat.index, dtype='string')
        flat.loc[mask, 'Derivation'] = f'Uganda::{table}::unlocated-identity'
    return flat


def _with_singletons(v, i, where=None):
    """``v`` with each missing (NA or blank) entry replaced by ``singleton_v(i)``.

    ``where`` (boolean, aligned) restricts which rows are eligible.
    """
    blank = v.isna() | (v.astype('string').str.strip().fillna('') == '')
    if where is not None:
        blank = blank & where.astype(bool)
    if not blank.any():
        return v
    out = v.astype('object').copy()
    operands = pd.DataFrame(index=pd.Index(i.loc[blank], name='i'))
    out.loc[blank] = derive_unlocated_identity(operands).to_numpy()
    return out


def derive_agriculture_cover_v(inputs):
    """D1 recorded AGSEC1 parish, with the ordinary country ID formatter."""
    return inputs['parish_code'].map(format_id).rename('v')


def inputs_agriculture_cover(wave):
    """Original AGSEC1 answers for households absent from the HH cover.

    The source rule is membership in AGSEC1 minus gsec1, not absence of an HH
    weight or location. Keep original names and diagnose source duplicates.
    """
    from lsms_library.paths import countries_root
    if wave != '2015-16':
        raise ValueError('Uganda agriculture-cover derivation is 2015-16 only')
    base = countries_root() / 'Uganda' / wave / 'Data'
    hh = get_dataframe(str(base / 'gsec1.dta'), convert_categoricals=False)
    ag = get_dataframe(str(base / 'AGSEC1.dta'), convert_categoricals=False)
    fields = ['HHID', 'parish_code', 'ea', 'hwgt_W5', 'sregion', 'urban', 'region', 'district']
    out = ag[fields].copy()
    out['i'] = out['HHID'].map(format_id)
    out['t'] = wave
    out = locating_cover(out.set_index(['t', 'i']))
    return out.loc[~out.index.get_level_values('i').isin(hh.HHID.map(format_id))]


def _adopt_alternate_cover(flat, table='sample'):
    """Give rows the PRIMARY cover lacks the ALTERNATE cover's columns (D1).

    A ``dfs:`` block marks its primary-cover sub-df with ``_cover`` and names
    the alternate cover's columns ``_ag_<column>``.  A row with no ``_cover``
    was recorded only by the alternate cover; it takes ``<column>`` from
    ``_ag_<column>``.  A row the primary cover has keeps every primary value,
    even a missing one -- the alternate cover's weight is a different vintage
    (2015-16: AGSEC1's ``hwgt_W5`` agrees with gsec1's on none of the 1,458
    households both weight positively), so it must not fill gsec1's gaps.

    ``_ag_ea`` is the exception that proves the rule: it may only fill a row the
    primary cover lacks, like the others, but the two covers have to AGREE on
    every household both hold (2,622 of 2,622), because that equality is why
    ``AGSEC1.ea`` may stand as a second source at all (ruling 2026-11-04).  A
    release where it fails raises ``OriginEaError`` rather than serving two EA
    vintages.

    The temporary columns are dropped.  A frame without them is returned
    unchanged (every wave but 2015-16).
    """
    alt = [c for c in flat.columns if str(c).startswith(_ALT_COVER_PREFIX)
           and c != '_ag_member']
    if _COVER_MARKER in flat.columns and alt:
        only_alt = flat[_COVER_MARKER].isna()
        if '_ag_v' in flat and 'v' in flat:
            primary = flat['v'].map(format_id)
            secondary = flat['_ag_v'].map(format_id)
            conflict = (~only_alt & primary.notna() & secondary.notna()
                        & primary.ne(secondary))
            if conflict.any():
                warnings.warn(
                    f'Uganda locating covers disagree on v for {int(conflict.sum())} '
                    'households; retaining HH cover location (GH #1120 D1)',
                    stacklevel=2)
        if '_ag_ea' in flat and 'ea' in flat:
            own, second = flat['ea'].map(format_id), flat['_ag_ea'].map(format_id)
            differ = int((~only_alt & own.notna() & second.notna() & own.ne(second)).sum())
            if differ:
                raise OriginEaError(
                    f'Uganda sample: gsec1 and AGSEC1 disagree on ea for {differ} household(s), '
                    f'so AGSEC1.ea can no longer stand as a second source for gsec1.ea.')
        for c in alt:
            target = c[len(_ALT_COVER_PREFIX):]
            src = flat[c].loc[only_alt]
            if target == 'v':
                src = derive_agriculture_cover_v(src.to_frame('parish_code'))
            if target in ('District', 'ea'):
                # The primary cover's `v`, `District` and `ea` pass through this
                # module's formatters of those names (= format_id); an `_ag_`
                # myvar passes through none.  Without the same canonical form
                # an unlabelled district code (2015-16 '229') is the int 229 on
                # one side and the string '229' on the other, and
                # reduce_to_agreed blanks a District nobody disagrees about.
                src = src.map(format_id)
            if target not in flat.columns:
                flat[target] = pd.NA
            col = flat[target]
            # Keep the column's own type: a weight stays numeric (an object
            # cast here is written to the parquet as STRING), and a label
            # column leaves Categorical so it can take a new value.
            if isinstance(col.dtype, pd.CategoricalDtype):
                col = col.astype('object')
            if pd.api.types.is_numeric_dtype(col.dtype):
                src = pd.to_numeric(src, errors='coerce')
            elif isinstance(src.dtype, pd.CategoricalDtype):
                src = src.astype('object')
            col = col.copy()
            col.loc[only_alt] = src
            flat[target] = col
        if only_alt.any():
            flat['Derivation'] = pd.Series(pd.NA, index=flat.index, dtype='string')
            flat.loc[only_alt & flat['_ag_member'].notna(), 'Derivation'] = (
                f'Uganda::{table}::agriculture-cover')
    temps = [c for c in flat.columns
             if c in (_COVER_MARKER, _FRAME_MARKER)
             or str(c).startswith(_ALT_COVER_PREFIX)]
    return flat.drop(columns=temps)


class OriginEaError(Exception):
    """The sources of ``sample.ea`` no longer give one answer for one household.

    Raised when ``gsec1`` and ``AGSEC1`` disagree on a household both hold, or when a
    tracking key would name two households.  That equality is why ``AGSEC1.ea`` may stand
    as a second source (2,622 of 2,622 today), so a release that breaks it has to stop the
    build.  The held files give it nothing to refuse.  The message carries counts, never a
    household id.

    An ``Exception`` subclass, as ``IdWalkError``, Burkina's ``EmcSampleError`` and Tanzania's
    ``SplitOffClusterError`` are.  ``_join_v_from_sample`` catches ``ValueError``, ``KeyError``,
    ``FileNotFoundError`` and ``AttributeError``, and the derived-table paths catch
    ``RuntimeError`` too, so any of those would serve every Uganda household table with no
    ``v`` and only a warning.  ``pandas.errors.MergeError``, which this replaces, is a
    ``ValueError``.

    A class in a by-path module does not pickle, so under parallel workers it would reach the
    parent as a ``RuntimeError``, which the derived-table paths do catch, and they would serve
    0 rows (GH #1524).  ``__reduce__`` therefore sends a plain ``Exception`` carrying the class
    name and the message.  One build worker raises this class; more raise that.
    """

    def __reduce__(self):
        return (Exception, (f'{type(self).__name__}: {self}',))


#: The registry key on a row whose ``ea`` was inherited (GH #689).
_EA_INHERITED_KEY = 'Uganda::sample::ea-tracking-key'
#: Marker column ``origin_ea`` hands to ``sample``; never served.
_EA_INHERITED_MARKER = '_ea_inherited'


def _uganda_cover(relative):
    """A raw cover under ``countries_root()``, values as stored."""
    from lsms_library.paths import countries_root
    path = countries_root() / 'Uganda' / relative
    return get_dataframe(str(path), convert_categoricals=False)


def _follow_key(left, key, right, target):
    """``left`` rows whose ``key`` names a ``right`` row through ``target``.

    Compares ``format_id`` of both sides.  A blank key (2019-20 ``hhidold``, 69
    households) formats to ``None`` and is dropped first: ``pd.merge`` matches
    null keys to each other, and a blank is not a link.  Two 2018-19 households may
    share a parent (5 parents do), but a repeated target would be a key that does not
    name one household: ``OriginEaError``, which counts them and names none.
    """
    lhs = left.assign(_key=left[key].map(format_id)).dropna(subset=['_key'])
    rhs = right.assign(_key=right[target].map(format_id)).dropna(subset=['_key'])
    repeated = rhs.loc[rhs['_key'].duplicated(keep=False), '_key'].nunique()
    if repeated:
        raise OriginEaError(
            f'Uganda sample: {repeated} value(s) of {target} name more than one row with '
            f'different answers, so a tracking key would not name one household.  If these '
            f'are gsec1 and AGSEC1, the two covers no longer agree on ea, and AGSEC1.ea '
            f'cannot stand as a second source.')
    return lhs.merge(rhs, on='_key', suffixes=('', '_parent')).drop(columns='_key')


def _tracking_links(wave):
    """This wave's households with a route to 2015-16: ``hhid`` ... ``t0_hhid``.

    2018-19: ``GSEC1.t0_hhid`` is the link itself.  2019-20: ``gsec1.hhidold``
    names a 2018-19 ``GSEC1.hhid``, whose ``t0_hhid`` is the link.  RAW source
    ids: never the walked ``i``, which is a canonical id from another wave.
    """
    parent = _uganda_cover('2018-19/Data/GSEC1.dta')[['hhid', 't0_hhid']]
    if wave == '2018-19':
        return parent
    if wave == '2019-20':
        own = _uganda_cover('2019-20/Data/HH/gsec1.dta')[['hhid', 'hhidold']]
        return _follow_key(own, 'hhidold', parent, 'hhid')
    raise ValueError(f'Uganda ea-tracking-key: {wave} inherits no ea (GH #689)')


def derive_inherited_ea(inputs):
    """The 2015-16 ``ea`` of the household the tracking key names (GH #689)."""
    return inputs['ea'].map(format_id).rename('ea')


def inputs_inherited_ea(wave):
    """Raw answers behind each inherited ``ea``, by their original names.

    One row per household holding a route; a household without one has nothing
    to show, because nothing was computed for it.  ``_source`` names the 2015-16
    cover the value came from: ``gsec1``, or ``AGSEC1`` for a household only it
    records.
    """
    gsec = _uganda_cover('2015-16/Data/gsec1.dta')[['HHID', 'ea']]
    ag = _uganda_cover('2015-16/Data/AGSEC1.dta')[['HHID', 'ea']]
    only_ag = ag.loc[~ag['HHID'].map(format_id).isin(gsec['HHID'].map(format_id))]
    origin = pd.concat([gsec.assign(_source='gsec1.dta'),
                        only_ag.assign(_source='AGSEC1.dta')], ignore_index=True)
    out = _follow_key(_tracking_links(wave), 't0_hhid', origin, 'HHID')
    return out.assign(t=wave, i=out['hhid'].map(format_id)).set_index(['t', 'i'])


def origin_ea(df):
    """``df_edit`` hook of the ``origin_ea`` sub-df (2018-19, 2019-20; GH #689).

    ``ea`` is the design PSU: the enumeration area a household was SAMPLED in,
    carried with it when it moves.  From 2018-19 no household file ships it, so
    a household takes the ``ea`` of the 2015-16 household its own tracking key
    names.  ``df`` is the declared 2015-16 ``gsec1`` and ``AGSEC1`` frames
    concatenated, keyed on that wave's ``HHID``; this re-keys it to the current
    wave's household.  A household both covers hold appears twice with one ``ea``
    (2,622 of 2,622); if they ever differ, ``_follow_key`` raises ``OriginEaError``.
    A household with no route is simply absent and stays NA: nothing is
    read from ``v`` or parsed out of an id.  The route is the current wave's
    ``GSEC1`` tracking key only; ``AGSEC1.t0_hhid`` is not followed (it disagrees
    with ``GSEC1.t0_hhid`` on 86 households).

    A sub-df and not a read inside ``sample``, so that a loss the GH #515 handler
    catches costs the column and not ``v``.  That handler catches
    ``FileNotFoundError``, ``PathMissingError``, ``DvcException`` and ``KeyError``
    only.  With the remote unreachable, ``EndpointConnectionError`` escapes and
    the wave's ``sample`` raises, ``v`` included (GH #1463).  ``CONTENTS.org``
    has the measured cost of each loss.
    """
    flat = df.reset_index()
    wave = flat['t'].iloc[0]
    origin = flat[['i', 'ea']].rename(columns={'i': 'HHID'}).drop_duplicates()
    linked = _follow_key(_tracking_links(wave), 't0_hhid', origin, 'HHID')
    out = pd.DataFrame({'t': wave, 'i': linked['hhid'].map(format_id),
                        'ea': derive_inherited_ea(linked),
                        _EA_INHERITED_MARKER: True})
    return out.set_index(['t', 'i'])


#: The waves whose ``ea`` comes from ``comm`` (GH #1459).
_EA_COMM_WAVES = ('2005-06', '2009-10', '2010-11', '2011-12')
#: A row whose ``comm`` the survey later numbers, and a row whose ``comm`` it does not.
_EA_LINKED_KEY = 'Uganda::sample::ea-comm-link'
_EA_OWN_COMM_KEY = 'Uganda::sample::ea-own-comm'


def derive_comm_ea(inputs):
    """``ea`` of an early-wave household from its raw ``comm`` (GH #1459)."""
    mapper, _ = _provenance_comm_ea()
    return inputs['comm'].map(mapper).rename('ea')


def _inputs_comm_ea(wave, linked):
    """Raw ``HHID`` and ``comm`` of one branch of ``comm_ea``, by original names."""
    if wave not in _EA_COMM_WAVES:
        raise ValueError(f'Uganda comm_ea: {wave} takes no ea from comm (GH #1459)')
    raw = _uganda_cover(f'{wave}/Data/GSEC1.dta')[['HHID', 'comm']]
    mapper, ea_lookup = _provenance_comm_ea()
    ea = raw['comm'].map(mapper)
    on_table = ea.isin(set(ea_lookup().values()))
    out = raw.loc[ea.notna() & (on_table if linked else ~on_table)]
    return out.assign(t=wave, i=out['HHID'].map(format_id)).set_index(['t', 'i'])


def inputs_ea_comm_link(wave):
    """Households whose ``comm`` is one of the 212 the survey later numbers."""
    return _inputs_comm_ea(wave, linked=True)


def inputs_ea_own_comm(wave):
    """Households whose ``comm`` is one of the 110 rotated out before that."""
    return _inputs_comm_ea(wave, linked=False)


def _mark_comm_ea(flat):
    """Stamp each branch of an early wave's ``ea``, so the path taken is countable."""
    if 't' not in flat.columns or 'ea' not in flat.columns:
        return flat
    filled = flat['t'].isin(_EA_COMM_WAVES) & flat['ea'].notna()
    if filled.any():
        on_table = flat['ea'].isin(set(_comm_ea_map().values()))
        for mask, key in ((filled & on_table, _EA_LINKED_KEY),
                          (filled & ~on_table, _EA_OWN_COMM_KEY)):
            if mask.any():
                flat = _add_derivation(flat, mask, key)
    return flat


#: GH #1536: a 2009-10 row whose ``ea`` is the same household's label in another wave.
_EA_SAME_HOUSEHOLD_KEY = 'Uganda::sample::ea-same-household'
#: Columns the two 2009-10 sub-dfs hand ``sample``; popped, never served.
_EA_COMM_WAVES_COL = '_ea_comm_waves'
_EA_2013_14_COL = '_ea_2013_14'
#: The covers they read, by original id: the ``comm`` waves by ``HHID``, which is
#: unchanged 2005-06 .. 2011-12, and 2013-14 by ``HHID_old``.  That column is positional
#: and must not be used as a household link (issue 2425).  It is safe here because it always
#: names a household of the same family, and ``ea`` is one per family.
_EA_COMM_COVERS = ('2005-06/Data/GSEC1.dta', '2010-11/Data/GSEC1.dta',
                   '2011-12/Data/GSEC1.dta')
_EA_2013_14_COVER = '2013-14/Data/GSEC1.dta'


def _ea_fill_targets(wave, mapper=None):
    """Raw ``HHID`` of the 2009-10 cover households whose own ``comm`` gives no ``ea``.

    These are the households GH #1536 may fill: 2009-10's movers and split-offs
    with a blank ``comm`` (and five originals with the same gap).  Only cover
    households: a ``dfs:`` merge is outer, so a row for anyone else would become a
    phantom 2009-10 household.
    """
    if wave != '2009-10':
        raise ValueError(f'Uganda {_EA_SAME_HOUSEHOLD_KEY}: {wave} fills no ea (GH #1536)')
    cover = _uganda_cover('2009-10/Data/GSEC1.dta')
    hhid = cover['HHID'].map(format_id)
    return set(hhid[cover['comm'].map(comm_ea if mapper is None else mapper).isna()].dropna())


def _ea_from_another_wave(df, column):
    """``df_edit`` hook body of the two GH #1536 sub-dfs of 2009-10 ``sample``.

    ``df`` is another wave's cover, keyed on the id that names a 2009-10
    household.  Keep the households :func:`_ea_fill_targets` names that carry a
    label, one row each; a household with two different labels here raises
    ``OriginEaError``.
    """
    flat = df.reset_index()
    if flat.empty:
        return df
    targets = _ea_fill_targets(str(flat['t'].iloc[0]))
    flat[column] = flat[column].map(format_id)
    flat = flat.loc[flat['i'].isin(targets) & flat[column].notna(), ['t', 'i', column]]
    labels = flat.groupby('i')[column].nunique()
    if (labels > 1).any():
        raise OriginEaError(
            f'Uganda sample 2009-10: {int((labels > 1).sum())} household(s) carry two '
            f'different ea in the covers behind {column}, so the label is not one '
            f'household\'s (GH #1536).')
    return flat.drop_duplicates(['t', 'i']).set_index(['t', 'i'])


def ea_comm_waves(df):
    """Hook of the ``ea_comm_waves`` sub-df: 2005-06, 2010-11 and 2011-12 ``comm``."""
    return _ea_from_another_wave(df, _EA_COMM_WAVES_COL)


def ea_2013_14(df):
    """Hook of the ``ea_2013_14`` sub-df: 2013-14 ``GSEC1.ea`` by ``HHID_old``."""
    return _ea_from_another_wave(df, _EA_2013_14_COL)


def _choose_ea(comm_waves, later):
    """The GH #1536 label: a ``comm`` wave's, else 2013-14's; raise if they differ."""
    comm_waves = comm_waves.map(format_id)
    later = later.map(format_id)
    clash = comm_waves.notna() & later.notna() & comm_waves.ne(later)
    if clash.any():
        raise OriginEaError(
            f'Uganda sample 2009-10: {int(clash.sum())} household(s) carry one ea in '
            f'2005-06 .. 2011-12 and another in 2013-14 (GH #1536).')
    return comm_waves.where(comm_waves.notna(), later)


def derive_ea_same_household(inputs):
    """``ea`` of a 2009-10 household from its own label in another wave (GH #1536).

    ``inputs`` is :func:`inputs_ea_same_household`: rows of other waves' covers at
    ``(t, i)``.  A ``comm`` wave's label (``comm`` through ``comm_ea``) comes first;
    2013-14's ``ea`` only where no ``comm`` wave records the household.  The labels
    must agree, or ``OriginEaError`` is raised.
    """
    flat = inputs.reset_index()
    comm_rows = flat['_source'].isin(_EA_COMM_COVERS)
    mapper, _ = _provenance_comm_ea()
    flat['_label'] = np.where(comm_rows, flat['comm'].map(mapper),
                              flat['ea'].map(format_id))
    by_hh = {}
    for source, col in ((True, 'comm_waves'), (False, 'later')):
        part = flat.loc[(comm_rows == source) & flat['_label'].notna()]
        n = part.groupby(['t', 'i'])['_label'].nunique()
        if (n > 1).any():
            raise OriginEaError(
                f'Uganda sample 2009-10: {int((n > 1).sum())} household(s) carry two '
                f'different ea in one group of covers (GH #1536).')
        by_hh[col] = part.drop_duplicates(['t', 'i']).set_index(['t', 'i'])['_label']
    idx = by_hh['comm_waves'].index.union(by_hh['later'].index)
    return _choose_ea(by_hh['comm_waves'].reindex(idx).astype(object),
                      by_hh['later'].reindex(idx).astype(object)).rename('ea')


def inputs_ea_same_household(wave):
    """Raw rows behind each GH #1536 fill, by their original names, at ``(t, i)``.

    For each 2009-10 household :func:`_ea_fill_targets` names: its ``GSEC1`` row in
    each ``comm`` wave whose ``comm`` gives a label (``HHID``, ``comm``), and its
    2013-14 ``GSEC1`` row by ``HHID_old`` (``HHID``, ``HHID_old``, ``ea``).
    ``_source`` names the cover.  A household with no such row has nothing to show.
    """
    mapper, _ = _provenance_comm_ea()
    targets = _ea_fill_targets(wave, mapper)
    pieces = []
    for rel in _EA_COMM_COVERS:
        raw = _uganda_cover(rel)[['HHID', 'comm']]
        key = raw['HHID'].map(format_id)
        keep = key.isin(targets) & raw['comm'].map(mapper).notna()
        pieces.append(raw.loc[keep].assign(i=key[keep], _source=rel))
    raw = _uganda_cover(_EA_2013_14_COVER)[['HHID', 'HHID_old', 'ea']]
    key = raw['HHID_old'].map(format_id)
    keep = key.isin(targets) & raw['ea'].map(format_id).notna()
    pieces.append(raw.loc[keep].assign(i=key[keep], _source=_EA_2013_14_COVER))
    out = pd.concat(pieces, ignore_index=True, sort=False)
    return out.assign(t=wave).set_index(['t', 'i'])


def _fill_ea_same_household(flat):
    """Fill 2009-10's NA ``ea`` from the two GH #1536 sub-dfs, and stamp the key.

    Runs after :func:`_mark_comm_ea`, so a filled row carries this key and not a
    ``comm`` key, whose ``inputs`` would not return it.  A row with an ``ea`` of
    its own is never changed.
    """
    cols = [c for c in (_EA_COMM_WAVES_COL, _EA_2013_14_COL) if c in flat.columns]
    if not cols:
        return flat
    blank = pd.Series(pd.NA, index=flat.index, dtype=object)
    comm_waves = flat.pop(_EA_COMM_WAVES_COL) if _EA_COMM_WAVES_COL in flat else blank
    later = flat.pop(_EA_2013_14_COL) if _EA_2013_14_COL in flat else blank
    if 'ea' not in flat.columns:
        flat['ea'] = pd.Series(pd.NA, index=flat.index, dtype=object)
    need = flat['ea'].isna()
    label = _choose_ea(comm_waves.astype(object).where(need, None),
                       later.astype(object).where(need, None))
    fill = need & label.notna()
    if fill.any():
        dtype = flat['ea'].dtype
        col = flat['ea'].astype(object).copy()
        col.loc[fill] = label.loc[fill]
        try:
            flat['ea'] = col.astype(dtype)
        except (TypeError, ValueError):
            flat['ea'] = col
        flat = _add_derivation(flat, fill, _EA_SAME_HOUSEHOLD_KEY)
    return flat


def _add_derivation(flat, mask, key):
    """Stamp ``key`` on ``mask``; a row already carrying a key carries both."""
    from lsms_library.derivations import union_keys
    if 'Derivation' not in flat:
        flat['Derivation'] = pd.Series(pd.NA, index=flat.index, dtype='string')
    held = flat.loc[mask, 'Derivation'].astype('string')
    flat.loc[mask, 'Derivation'] = [union_keys([k, key]) for k in held]
    return flat


def sample(df):
    """Country-level ``df_edit`` hook for ``sample`` (every Uganda wave).

    1. Adopt the alternate cover for households only it records (D1).
    2. Collapse the repeats a frame-extension sub-df brings in.  A sub-df read
       at plot or person grain repeats a household once per source row; it
       contributes ``i`` only, so the repeats are identical rows.  That is
       PROVED before they are dropped -- a household whose repeats differ
       raises rather than letting a reducer pick one.
    3. Give every household with no ``v`` its singleton (D2).
    4. Disclose an inherited ``ea`` on the rows that received one (GH #689), and
       an early wave's ``ea`` by the branch that gave it (GH #1459).
    5. In 2009-10, fill an ``ea`` that is still NA from the same household's label
       in another wave, and disclose it (GH #1536).
    """
    idx = [n for n in df.index.names if n is not None]
    flat = _adopt_alternate_cover(df.reset_index())
    key = [k for k in ('t', 'i') if k in flat.columns]
    if key:
        rep = flat.duplicated(key, keep=False)
        if rep.any():
            distinct = flat[rep].drop_duplicates()
            n_bad = int(distinct.duplicated(key).sum())
            if n_bad:
                raise ValueError(
                    f"Uganda/sample: {n_bad} household(s) appear more than once "
                    f"with DIFFERENT values after the frame extension.  A "
                    f"frame-extension sub-df must contribute `i` only (GH #1120).")
            flat = flat.drop_duplicates(key)
    if 'v' in flat.columns and 'i' in flat.columns:
        flat['v'] = _with_singletons(flat['v'], flat['i'])
        flat = _mark_unlocated(flat, 'sample')
    if _EA_INHERITED_MARKER in flat.columns:
        inherited = flat.pop(_EA_INHERITED_MARKER).notna()
        flat = _add_derivation(flat, inherited, _EA_INHERITED_KEY)
    flat = _mark_comm_ea(flat)
    flat = _fill_ea_same_household(flat)
    return flat.set_index(idx) if idx else flat


def _format_agsec_hhid(s, t):
    """Canonical household id for Uganda's AGSEC (agricultural) modules.

    Uganda's **2013-14** AGSEC modules (AGSEC2*--AGSEC6*) encode ``HHID``
    as a stripped *integer* (e.g. ``1100401``), whereas the GSEC
    household modules, :meth:`Country.sample`, and the panel-id map
    (``updated_ids['2013-14']``) all use the dashed string form
    (``H00110-04-01``).  The integer is exactly that string with the
    ``'H'``, the leading zeros, and the dashes removed -- so the two are
    a deterministic, invertible pair (verified: all 2394 distinct AGSEC
    ids round-trip to valid GSEC ids).

    Left unfixed, every AGSEC-derived feature's ``i`` for 2013-14 matches
    neither ``sample()``'s ids nor the panel-id map: ``_join_v_from_sample``
    yields 100% NaN ``v`` and the whole wave is silently dropped from the
    derived tables, while ``id_walk`` cannot canonicalize the ids (its
    source keys are the ``H...`` strings).  See GH #256 and the v-join
    warning in country.py for the failure mode.

    Only 2013-14 is affected: 2015-16 AGSEC already carries the H-form,
    and 2018-19 / 2019-20 use their own (numeric / hash) canonical ids
    that must **not** be reformatted -- hence the decode is gated on the
    wave.  For every other wave this is exactly ``s.apply(format_id)``.
    """
    out = s.apply(format_id)
    if t != '2013-14':
        return out

    def _decode(x):
        if pd.isna(x):
            return x
        xs = str(x)
        if xs.isdigit():
            return f'H{xs[:-4].zfill(5)}-{xs[-4:-2]}-{xs[-2:]}'
        return xs

    return out.apply(_decode)


def _plot_key(hh, parcel, plot):
    """D3: a missing source component is unknown, never a structural farm key.

    The existing production_obs coordinate preserves distinct source answers.
    Empty plot suffixes in parcel-only waves remain the established keys.
    No parcel inference (#1297) or known-plot reducer change is performed.
    """
    key = hh.astype(str) + '-' + parcel.astype(str) + '-' + plot.astype(str)
    return key.mask(hh.notna() & (parcel.isna() | plot.isna()), 'unknown_plot')


# The recorded number of a household's earlier household, by wave: file, id, earlier id.
# 2013-14 and 2015-16 have none that can be used: `HHID_old` of 2013-14 is positional and
# must not be used as a link, and 2015-16's number was given out again (issue 2425).
# Those two are linked by person number in panel_ids.py.
Waves = {'2005-06':(),
         '2009-10':(), # ID of parent household  in ('GSEC1.dta',"HHID",'HHID_parent'), but not clear how to use
         '2010-11':(),
         '2011-12':(),
         '2013-14':(),
         '2015-16':(),
         '2018-19':('GSEC1.dta','hhid','t0_hhid'),
         '2019-20':('HH/gsec1.dta','hhid','hhidold')}

def harmonized_unit_labels(key='Code', value='Preferred Label'):
    """Return the {Code: Preferred Label} mapping from the ``u`` table
    in ``lsms_library/countries/Uganda/_/categorical_mapping.org``.

    Replaces the older CSV-based pipeline (``unitlabels.py`` emitting
    ``unitlabels.csv``); the org table is now the single source of truth
    for unit-label canonicalisation.  See GH #223 for the cross-country
    roadmap and Tier 1 convention (Malawi, Mali, Nigeria, Senegal,
    Burkina Faso).

    An unexpectedly empty Preferred Label retains its distinct code as
    a string; it must not become a shared invented unit.  Integer-valued
    codes are coerced to ``int`` to match the float-typed ``u`` index
    values produced by the wave scripts (``hash(1) == hash(1.0)``).
    Genuine fractional codes are never truncated to a different code.
    """
    from lsms_library.local_tools import get_categorical_mapping

    raw = get_categorical_mapping(tablename='u',
                                  idxvars=key,
                                  dirs=_country_mapping_dirs(),
                                  **{value: value})

    unitlabels = {}
    for k, v in raw.items():
        try:
            numeric_k = float(k)
            code = int(numeric_k) if numeric_k.is_integer() else k
        except (TypeError, ValueError):
            code = k
        if pd.isna(v) or not str(v).strip():
            unitlabels[code] = str(code)
        else:
            unitlabels[code] = str(v).strip()
    return unitlabels

def harmonized_food_labels(fn=None,key='Code',value='Preferred Label'):
    """Return the ``{Code: <value>}`` food-label mapping (default ``value``
    is ``Preferred Label``).

    Unit #0 migration (2026-06-14): the canonical food-label table is now
    the ``harmonize_food`` table inside
    ``lsms_library/countries/Uganda/_/categorical_mapping.org`` (formerly
    the standalone ``food_items.org``).  When ``fn`` is ``None`` (the
    default — used by ``food_acquired`` and ``nutrition.org``) the mapping
    is read from that org table via ``get_categorical_mapping``, mirroring
    ``harmonized_unit_labels`` so foods and units share one source-of-truth
    file and become joinable with crop / community-price ``j`` axes.

    A non-``None`` ``fn`` keeps the legacy ``|``-delimited org-CSV reader
    so the *nonfood* path (``nonfood_items.org``) is unaffected.

    Codes are coerced to ``int`` so the mapping matches the integer item
    codes carried in the ``j`` index of ``food_acquired`` (the raw
    ``.dta`` item codes are ``int16``; ``hash(100) == hash(100.0)`` but a
    string key would not match).
    """
    if fn is None:
        from lsms_library.local_tools import get_categorical_mapping

        raw = get_categorical_mapping(tablename='harmonize_food',
                                      idxvars=key,
                                      dirs=_country_mapping_dirs(),
                                      **{value: value})

        labels = {}
        for k, v in raw.items():
            try:
                int_k = int(k)
            except (TypeError, ValueError):
                int_k = k
            if pd.isna(v):
                continue
            labels[int_k] = str(v).strip()
        return labels

    # Legacy path: explicit standalone org-CSV file (e.g. nonfood_items.org).
    food_items = pd.read_csv(fn,delimiter='|',skipinitialspace=True,converters={1:int,2:lambda s: s.strip()})
    food_items.columns = [s.strip() for s in food_items.columns]
    food_items = food_items[[key,value]].dropna()
    food_items = food_items.set_index(key)

    return food_items.squeeze().str.strip().to_dict()


def food_acquired(fn,myvars):
    from lsms_library.country import _augment_numeric_code_keys
    from lsms_library.transformations import U_UNKNOWN

    df = get_dataframe(fn,convert_categoricals=False)

    df = df.loc[:,[v for v in myvars.values()]].rename(columns={v:k for k,v in myvars.items()})

    # Missing is not a physical unit.  Cast before inserting the sentinel
    # so nullable numeric and categorical source columns also accept it.
    units = df['units'].astype(object)
    blank = units.map(lambda value: isinstance(value, str) and not value.strip())
    df['units'] = units.mask(units.isna() | blank, U_UNKNOWN)

    df = df.set_index(['HHID','item','units']).dropna(how='all')

    df.index.names = ['i','j','u']  # HHID='i', item='j', units='u'


    # Fix type of hhids if need be
    if df.index.get_level_values('i').dtype ==float:
        fix = dict(zip(df.index.levels[0],df.index.levels[0].astype(int).astype(str)))
        df = df.rename(index=fix,level=0)

    df = df.rename(index=harmonized_food_labels(),level='j')
    unitlabels = _augment_numeric_code_keys(harmonized_unit_labels())
    df = df.rename(index=unitlabels,level='u')

    if 'market' not in df.columns:
        # Only the 2018-19 and 2019-20 scripts split purchase quotes.
        # CEB14c (legacy alias market_own) values in-kind receipts at
        # a hypothetical sale price. Keep it in the wide frame (#2014).
        df['market'] = df.filter(items=['market_home', 'market_away']).median(axis=1)

    # Compute unit values
    df['unitvalue_home'] = df['value_home']/df['quantity_home']
    df['unitvalue_away'] = df['value_away']/df['quantity_away']
    df['unitvalue_own'] = df['value_own']/df['quantity_own']
    df['unitvalue_inkind'] = df['value_inkind']/df['quantity_inkind']

    # Get list of units used in current survey
    units = list(set(df.index.get_level_values('u').tolist()))

    accepted_units = set(unitlabels.values()) | {U_UNKNOWN}
    unknown_units = set(units).difference(accepted_units)
    if len(unknown_units):
        # GH #832.  This used to warn "Dropping some unknown unit codes!" with
        # the labels merely `print`ed, so the warning could not be triaged:
        # it did not say how many rows went, or which labels took them.  The
        # corpus convention is to NAME what was dropped, not merely that
        # something was.  The message is built per call (so Python's
        # once-per-location warning de-duplication does not suppress a second,
        # different wave) and the offending labels are sorted for determinism.
        keep = df.index.isin(accepted_units, level='u')
        dropped = df.loc[~keep]
        per_label = (dropped.index.get_level_values('u')
                            .value_counts()
                            .sort_values(ascending=False))
        detail = ', '.join(f'{lab!r} ({n} rows)'
                           for lab, n in per_label.items())
        warnings.warn(
            f"Uganda food_acquired: dropping {len(dropped)} of {len(df)} rows "
            f"carrying {len(unknown_units)} unit label(s) that are not in the "
            f"`u` table of _/categorical_mapping.org: {detail}.  These rows "
            f"are REMOVED from food_acquired, not sentinel-filled.  Fix by "
            f"adding the code to that table (or, if it is a keying slip, by "
            f"recording it as such in _/CONTENTS.org)."
        )
        df = df.loc[keep]

    with open('../../_/conversion_to_kgs.json','r') as f:
        conversion_to_kgs = pd.Series(json.load(f))

    conversion_to_kgs.name='Kgs'
    conversion_to_kgs.index.name='u'

    df = df.join(conversion_to_kgs,on='u')
    df = df.astype(float)

    return df


def food_acquired_to_canonical(df):
    """Reshape Uganda wide-form ``food_acquired`` to canonical long form.

    Phase 3 of GH #169 / DESIGN_food_acquired_canonical_2026-05-05.org.

    Inputs
    ------
    df : DataFrame
        Output of :func:`food_acquired` (one row per ``(i, j, u)`` triple)
        plus a ``t`` index level supplied by the caller (so the canonical
        index ``(t, i, j, u, s)`` is producible without inferring the wave
        label here).  Recognized columns:

        * ``value_home``, ``value_away``, ``quantity_home``, ``quantity_away``
          (consumption-location splits of *purchased* food; folded together
          here because the home/away distinction is consumption-location,
          not acquisition-source -- see design doc)
        * ``value_own``, ``quantity_own``  (own production)
        * ``value_inkind``, ``quantity_inkind``  (in-kind receipts)
        * ``market`` (market price per unit ``u``; preserved for ``s='purchased'``)
        * ``farmgate`` (farmgate price per unit ``u``; preserved for ``s='produced'``)

        Other columns (``unitvalue_*``, ``Kgs``, ``market_home``/``_away``/
        ``_own``) are ignored -- ``unitvalue_*`` are derived (= value/quantity)
        and ``Kgs`` is per-unit metadata not in the canonical schema.

    Output
    ------
    DataFrame indexed by canonical ``(t, i, j, u, s)`` with columns
    ``Quantity``, ``Expenditure``, ``Price``.  ``s`` ∈
    ``{'purchased', 'produced', 'inkind'}``.

    Reshape rules
    -------------
    Each input row becomes up to 3 long-form rows:

    * ``s = 'purchased'`` -- ``Quantity = quantity_home + quantity_away``,
      ``Expenditure = value_home + value_away``, ``Price = market``
    * ``s = 'produced'``  -- ``Quantity = quantity_own``,
      ``Expenditure = value_own``, ``Price = farmgate``
    * ``s = 'inkind'``    -- ``Quantity = quantity_inkind``,
          ``Expenditure = value_inkind``, ``Price = NaN`` (the recent
          CEB14c sale quote stays in the wide frame, GH #2014)

    Rows are kept where EITHER ``Quantity > 0`` OR ``Expenditure > 0``.
    For ``u='Unknown'``, a source with positive expenditure and all its
    original quantity fields zero or missing becomes ``u='Value'`` with
    ``Quantity = Expenditure`` and missing ``Price``.  Purchased food
    checks both home and away quantities before their sum: reported
    negatives or cancelling quantities remain ``Unknown``.  Classify
    before duplicate aggregation so expenditure-only and physical reports
    remain separate.  Known units retain their quantities, including NaN.

    Notes
    -----
    - The ``home``/``away`` consumption-location distinction is dropped
      at the canonical layer per DESIGN_food_acquired_canonical_2026-05-05.
      Users who care about it can read the wave-level pre-canonical
      DataFrame directly.
    - ``v`` is intentionally absent -- the framework joins it from
      ``sample()`` at API time.  See CLAUDE.md "## ``sample()`` and
      Cluster Identity".
    - ``Price`` is carried for purchased / produced rows from the
      survey-reported ``market`` / ``farmgate`` columns, except for rows
      retyped as ``Value``: those prices were not reported per currency
      unit.  The wide input retains the original observations.  Runtime
      ``unitprice`` / ``kgprice`` modes consume stored ``Price``;
      ``unitvalue`` / ``kgvalue`` derive prices from expenditure/quantity.
    """
    from lsms_library.transformations import U_UNKNOWN

    work = df.reset_index()

    # Build the three per-source pieces.
    def _make(source_label, qty, expenditure, price, quantity_columns):
        out = pd.DataFrame({
            't': work['t'].values,
            'i': work['i'].values,
            'j': work['j'].values,
            'u': work['u'].values,
            's': source_label,
            'Quantity': pd.to_numeric(qty, errors='coerce').values,
            'Expenditure': pd.to_numeric(expenditure, errors='coerce').values,
            'Price': pd.to_numeric(price, errors='coerce').values,
        })
        original_qty = work[quantity_columns]
        no_quantity = (original_qty.isna() | original_qty.eq(0)).all(axis=1)
        value_only = (out['u'].eq(U_UNKNOWN) & no_quantity
                      & out['Expenditure'].gt(0))
        if value_only.any():
            # Categorical units may not contain Value.  Leave their dtype
            # alone when no source row needs retyping.
            if isinstance(out['u'].dtype, pd.CategoricalDtype):
                out['u'] = out['u'].astype(object)
            out.loc[value_only, 'u'] = 'Value'
            out.loc[value_only, 'Quantity'] = out.loc[value_only, 'Expenditure']
            out.loc[value_only, 'Price'] = np.nan
        return out

    # Purchased: fold home + away.  Sum with min_count=1 so a row with
    # both NaN stays NaN; a row with one value populated keeps that value.
    purchased_qty = work[['quantity_home', 'quantity_away']].sum(
        axis=1, min_count=1)
    purchased_val = work[['value_home', 'value_away']].sum(
        axis=1, min_count=1)
    purchased_price = (work['market']
                       if 'market' in work.columns else pd.Series(np.nan,
                                                                   index=work.index))

    purchased = _make('purchased', purchased_qty, purchased_val,
                      purchased_price, ['quantity_home', 'quantity_away'])
    produced  = _make('produced',  work['quantity_own'], work['value_own'],
                      work['farmgate'] if 'farmgate' in work.columns
                      else pd.Series(np.nan, index=work.index), ['quantity_own'])
    inkind    = _make('inkind',    work['quantity_inkind'],
                      work['value_inkind'],
                      pd.Series(np.nan, index=work.index), ['quantity_inkind'])

    from lsms_library.transformations import _finalize_canonical_food_acquired

    out = pd.concat([purchased, produced, inkind], ignore_index=True)
    # Filter (qty>0 | exp>0) and aggregate genuine source-data duplicates (e.g. two
    # ``Other (Specify)`` rows under one canonical key) via the shared tail
    # (GH #251): Quantity/Expenditure summed with min_count=1, per-unit
    # Price averaged.
    out = _finalize_canonical_food_acquired(out)
    return out


#: Totals the form records beside their own parts, by group and round.  ``total`` is the code
#: of the total, ``parts`` the codes it adds up, ``source`` the file under ``Data``.  ``module``
#: is where the same spending is asked member by member: ``value`` its total for the member,
#: ``items`` its answer to each part.
RECORDED_TOTALS = {
    'health': {
        '2018-19': {'source': ('GSEC15C.dta',), 'hhid': 'hhid', 'item': 'CEC02',
                    'values': ('CEC05', 'CEC07', 'CEC09'), 'total': 507,
                    'parts': (501, 502, 503, 504, 505, 506, 5041)},
        '2019-20': {'source': ('HH', 'gsec15c.dta'), 'hhid': 'hhid', 'item': 'CEC02',
                    'values': ('CEC05', 'CEC07', 'CEC09'), 'total': 507,
                    # No ``value``: health remainders are not checked against the module.
                    'module': {'source': ('HH', 'gsec5.dta'), 'hhid': 'hhid',
                               'items': {501: 'h5q12a', 502: 'h5q12b', 503: 'h5q12c',
                                         504: 'h5q12d', 505: 'h5q12f', 506: 'h5q12e'}},
                    'parts': (501, 502, 503, 504, 505, 506, 5041)},
    },
    'education': {
        '2015-16': {'source': ('gsec15d.dta',), 'hhid': 'hhid', 'item': 'itmcd',
                    'values': ('h15dq3', 'h15dq4', 'h15dq5'), 'total': 606,
                    # The section has the household as `hh`; the table serves GSEC1's HHID.
                    'ids': ('gsec1.dta', 'hh', 'HHID'),
                    'module': {'source': ('gsec4.dta',), 'hhid': 'hh', 'value': 'h4q15g',
                               'attendance': 'h4q5',
                               'items': {601: 'h4q15a', 602: 'h4q15e', 603: 'h4q15b',
                                         604: 'h4q15c', 605: 'h4q15f', 607: 'h4q15d'}},
                    'parts': (601, 602, 603, 604, 605, 607)},
        '2018-19': {'source': ('GSEC15D.dta',), 'hhid': 'hhid', 'item': 'CED02',
                    'module': {'source': ('GSEC4.dta',), 'hhid': 'hhid', 'value': 'h4q15g',
                               'attendance': 's4q05',
                               'items': {6011: 'h4q15h', 6012: 'h4q15i', 6013: 'h4q15j',
                                         602: 'h4q15e', 603: 'h4q15b', 604: 'h4q15c',
                                         6051: 's4h15f', 6052: 'h4q15k', 607: 'h4q15d'}},
                    'values': ('CED03', 'CED04', 'CED05'), 'total': 606,
                    'parts': (6011, 6012, 6013, 602, 603, 604, 6051, 6052, 607)},
        '2019-20': {'source': ('HH', 'gsec15d.dta'), 'hhid': 'hhid', 'item': 'CED02',
                    'module': {'source': ('HH', 'gsec4.dta'), 'hhid': 'hhid', 'value': 'h4q15g',
                               'items': {6011: 'h4q15h', 6012: 'h4q15i', 6013: 'h4q15j',
                                         6021: 'h4q15e', 6031: 'h4q15b', 6041: 'h4q15c',
                                         6051: 's4h15f', 6052: 'h4q15k', 607: 'h4q15d'}},
                    'values': ('CED03', 'CED04', 'CED05'), 'total': 606,
                    'parts': (6011, 6012, 6013, 6021, 6031, 6041, 6051, 6052, 607)},
    },
}


def recorded_total(group, wave, module_fn=None):
    """The ``RECORDED_TOTALS`` entry with the ``Derivation`` keys of its remainder and of an
    item taken from the module.

    ``module_fn`` is the path of its ``module`` file, spelled out in the wave script so that
    the build knows it reads that file."""
    return {**RECORDED_TOTALS[group][wave], 'module_fn': module_fn,
            'key': f'Uganda::nonfood_expenditures::{group}-not-itemised',
            'item_key': f'Uganda::nonfood_expenditures::{group}-item-from-members'}


def total_contradicted(whole, itemised, module):
    """Where the household's own answers, member by member, say that the recorded total is wrong.

    Per household: ``whole`` the recorded total, ``itemised`` the sum of its items, ``module``
    the total of the member questions.  True where ``module`` is an amount and either equals
    the items (less than 1 shilling apart), or is 8 to 12 times smaller than the recorded total: one
    digit too many.  A household with no amount in the module is never True."""
    itemised = itemised.reindex(whole.index).fillna(0)
    module = module.reindex(whole.index)
    module = module.where(module > 0)
    return (itemised - module).abs().lt(1) | (whole / module).between(8, 12)


def derive_not_itemised(rows, hhid, item, value, total, parts, module=None, contradicted=False):
    """What a recorded total holds beyond its own parts, per household.

    ``rows`` has one amount per (household, item).  Returns total minus the sum of ``parts``
    where that is positive.  A total equal to its parts, or below them, leaves nothing: the
    one-purchase check is separate. With ``module`` (see ``total_contradicted``) a total that
    the member questions contradict leaves nothing either; ``contradicted=True`` returns
    those households instead."""
    amount = rows.groupby([hhid, item])[value].sum(min_count=1).reset_index()
    whole = amount[amount[item] == total].set_index(hhid)[value]
    itemised = amount[amount[item].isin(parts)].groupby(hhid)[value].sum()
    rest = whole - itemised.reindex(whole.index).fillna(0)
    if module is not None:
        rest = rest[total_contradicted(whole, itemised, module) == contradicted]
    return rest[rest > 0]


def derive_item_from_members(rows, hhid, item, value, bought, total, module):
    """The one item that is too high, per household, and what the member questions say it is.

    ``rows`` has the ``value`` of each (household, item) and the part of it that was
    ``bought``; ``module`` (households x items) adds up the answers of the members.  Returns
    the module's amount, 0 included, indexed (household, item), where all of this holds:

    - exactly one item differs from the module, by 1 shilling or more;
    - the items exceed the positive recorded ``total`` by at least 1 shilling.  This gap
      and the item's excess differ by less than 1 shilling.  The module's separate
      reported total does not enter this calculation.
    - the item was only bought.  The module asks what the household spent, so an amount
      received free or taken from own stock says nothing about an error.

    An absent household or a missing amount for the disputed item cannot supply a
    replacement. A zero removes the purchase from this positive-only table.
    See ``_module_items`` for the separate inference from education answers."""
    amount = rows.groupby([hhid, item])[[value, bought]].sum()
    whole = amount[value].unstack(item).fillna(0)
    other = (amount[value] - amount[bought]).unstack(item).fillna(0)
    codes = list(module.columns)
    recorded = whole.reindex(columns=codes, fill_value=0)
    recorded = recorded[recorded.index.isin(module.index)]
    said = module.reindex(recorded.index).fillna(0)
    whole = whole.reindex(columns=[total], fill_value=0)[total].reindex(recorded.index)
    excess = (recorded - said).where((recorded - said).abs() >= 1)
    over = recorded.sum(axis=1) - whole
    right = (excess.notna().sum(axis=1).eq(1) & whole.gt(0) & over.ge(1)
             & (excess.sum(axis=1) - over).abs().lt(1))
    found = excess[right].stack().dropna().index
    free = other.reindex(columns=codes, fill_value=0).stack()
    # A blank contributes nothing to the comparison but cannot by itself justify
    # deleting a purchase. Take the replacement from the original member sums.
    chosen = found[free.reindex(found).eq(0).to_numpy()]
    return module.stack().reindex(chosen).dropna()


def _module_total(fn, module):
    """The household's sum of the member-by-member totals in ``fn``."""
    rows = get_dataframe(fn, convert_categoricals=False)
    amount = pd.to_numeric(rows[module['value']], errors='coerce')
    return amount.groupby(rows[module['hhid']]).sum(min_count=1)


def _module_items(fn, module):
    """The household's sum of the member-by-member answers in ``fn``, one column per item code."""
    rows = get_dataframe(fn, convert_categoricals=False)
    answers = pd.DataFrame({code: pd.to_numeric(rows[name], errors='coerce')
                            for code, name in module['items'].items()})
    household = rows[module['hhid']]
    sums = answers.groupby(household).sum(min_count=1)
    if 'attendance' in module:
        # Education 2015-16 and 2018-19. GSEC4 has no recorded item zeros.
        # Infer no spending for an entirely blank item only if every current
        # student accounted for the full total in other items, and everyone
        # else was routed past Q15. Keep the original blanks in the inputs.
        gate = pd.to_numeric(rows[module['attendance']], errors='coerce')
        total = pd.to_numeric(rows[module['value']], errors='coerce')
        spent = answers.sum(axis=1, min_count=1)
        complete = gate.eq(3) & spent.gt(0) & spent.eq(total)
        skipped = gate.isin([1, 2]) & spent.isna() & total.isna()
        eligible = (complete | skipped).fillna(False)
        if 'h4q15g_1' in rows:
            lump = pd.to_numeric(rows['h4q15g_1'], errors='coerce')
            eligible &= lump.fillna(0).eq(0)
        infer = eligible.groupby(household).all() & complete.groupby(household).any()
        sums.loc[infer] = sums.loc[infer].fillna(0)
    return sums


def nonfood_expenditures(*, last_365_days=None, **last_30_days):
    """Both non-food sections of one round, LONG: ``_nonfood_section`` on each.

    The keyword arguments describe the 30-day section, ``last_365_days`` (a dict of the same
    arguments) the 365-day one.  No label is in both sections, so ``(i, j)`` stays unique."""
    parts = [_nonfood_section(**last_30_days)]
    if last_365_days is not None:
        parts.append(_nonfood_section(**last_365_days, window='12 months',
                                      labels='../../_/nonfood_items_365.org'))
    out = pd.concat(parts)
    assert out.index.is_unique, 'an item label is in both non-food sections'
    return out


def _nonfood_section(fn='', purchased=None, away=None, produced=None,
                     given=None, item='item', HHID='HHID',
                     recode=None, total=None, window='30 days',
                     labels='../../_/nonfood_items.org'):
    """One non-food section from a single .dta file, LONG.

    Aggregates across three or four source columns (purchased, away,
    produced, given) at the (household, item) level and returns the
    canonical long frame: index ``(i, j)`` -- ``i`` the household id,
    ``j`` the ``nonfood_items.org`` Preferred Label -- and the columns
    ``Expenditure`` and ``RecallWindow``.  The caller (the wave script) stamps ``t`` and sets
    the ``(t, i, j)`` index, exactly as the sibling ``food_acquired``
    path does (``Uganda/2013-14/_/food_acquired.py``).

    ``RecallWindow`` is ``window`` on every row: '30 days' for GSEC14B / GSEC15C ("Non-Durable
    Goods and Frequently Purchased Services (During the last 30 days)") and '12 months' for
    GSEC14C / GSEC15D ("Semi-Durable Goods and Durable Goods and Service (During the last 365
    days)").  ``labels`` is the section's own label table: the two sections use the same
    numbers for different items.  Sources by round: CONTENTS.org, "RecallWindow by section".

    ``recode`` maps a round's own item codes to the codes of the label table where the
    round uses a number for something else.  ``total`` (from ``recorded_total``) names a
    code that is a total of other codes: only the part no item accounts for is served, with
    its ``Derivation`` key, so that adding up a household's items counts nothing twice.  Where
    it also names the module that asks the same member by member, an item that is too high gets
    the module's amount and its own key (``derive_item_from_members``).

    SPARSITY (GH #817).  A household that did not report an item has NO
    ROW.  This used to return a wide HHID x item matrix built with
    ``groupby().sum().unstack().fillna(0)``, which fabricated a 0 for
    every (household, item) pair the survey never recorded -- making
    "not reported" and "reported zero" the same number, against the
    convention ``transformations.food_expenditures_from_acquired``
    documents for food.  ``sum(min_count=1)`` keeps the two apart (an
    all-NaN group stays NaN), and only strictly positive expenditures
    are kept.  Dropping the non-positive rows costs no money: measured
    across all eight waves there is not one negative value, and the
    genuine reported zeros (0 in six waves, 76 in 2019-20) sum to zero.

    NOTE ON THE OLD NAMES.  The wide frame carried ``index.name = 'j'``
    for the HOUSEHOLD and ``columns.name = 'i'`` for the ITEM -- both
    backwards.  Downstream code compensated (``id_walk`` fell back to
    the ``j`` level and renamed it ``i``).  The long frame uses the
    canonical names, so those compensations are gone.

    Replaces the prior lsms.tools.get_food_expenditures-based
    implementation with an inline pandas groupby+sum; the upstream
    lsms dependency is being retired.
    """
    if __name__ == '__main__':
        from local_tools import get_dataframe
    else:
        from lsms_library.local_tools import get_dataframe

    nonfood_items = harmonized_food_labels(
        fn=labels, key='Code', value='Preferred Label')

    # Read source file via the repo's standard entry point.
    df = get_dataframe(fn, convert_categoricals=False)

    # Gather source columns (skip None entries).
    source_cols = {
        'purchased': purchased,
        'away':      away,
        'produced':  produced,
        'given':     given,
    }
    source_cols = {k: v for k, v in source_cols.items() if v is not None}

    # Project down to the columns we need and rename.
    keep = [HHID, item] + list(source_cols.values())
    df = df[keep].copy()
    rename_map = {HHID: 'HHID', item: 'itmcd'}
    rename_map.update({v: k for k, v in source_cols.items()})
    df = df.rename(columns=rename_map)

    # Coerce itmcd to numeric, drop missing item codes, cast to int.
    df['itmcd'] = pd.to_numeric(df['itmcd'], errors='coerce')
    df = df.dropna(subset=['itmcd'])
    df['itmcd'] = df['itmcd'].astype(int)

    # Handle HHID-as-float-string (see upstream lsms.tools lines 101-108).
    try:
        first = df['HHID'].iloc[0]
        if isinstance(first, str) and first.split('.')[-1] == '0':
            df['HHID'] = df['HHID'].apply(lambda x: '%d' % int(float(x)))
    except (ValueError, AttributeError, IndexError):
        pass

    active_sources = list(source_cols.keys())
    df['total'] = df[active_sources].sum(axis=1, min_count=1)

    if total is not None:
        asked = total['module'] if total.get('module_fn') else {}
        module = _module_total(total['module_fn'], asked) if 'value' in asked else None
        rest = derive_not_itemised(df, 'HHID', 'itmcd', 'total', total['total'], total['parts'],
                                   module)
        rest = rest.rename('total').rename_axis('HHID').reset_index().assign(
            itmcd=total['total'], Derivation=total['key'])
        df = df.assign(Derivation=None)
        if asked:   # the module's amount in place of the one item that is too high
            fixed = derive_item_from_members(df, 'HHID', 'itmcd', 'total', 'purchased',
                                             total['total'], _module_items(total['module_fn'],
                                                                           asked))
            pairs = pd.MultiIndex.from_frame(df[['HHID', 'itmcd']])
            fixed = fixed.rename('total').rename_axis(['HHID', 'itmcd']).reset_index()
            df = pd.concat([df[~pairs.isin(pd.MultiIndex.from_frame(fixed[['HHID', 'itmcd']]))],
                            fixed.assign(Derivation=total['item_key'])], ignore_index=True)
        df = pd.concat([df[df['itmcd'] != total['total']], rest], ignore_index=True)
    if recode:
        df['itmcd'] = df['itmcd'].map(lambda code: recode.get(code, code))

    # Replace itmcd codes with preferred labels BEFORE groupby so that
    # items sharing a label are merged naturally by the groupby.
    # Keep only rows with a recognized item code.
    df['itmcd'] = df['itmcd'].replace(nonfood_items)
    df = df[df['itmcd'].isin(nonfood_items.values())]

    # Sum source columns, groupby HHID+itmcd (now label names).
    # min_count=1 on BOTH sums: a row whose every source column is NaN
    # stays NaN, and so does a (household, item) group made only of such
    # rows.  Without it pandas returns 0.0 for an all-NaN group and the
    # sparsity distinction is lost before it can be used.
    long = df.groupby(['HHID', 'itmcd'])['total'].sum(min_count=1)

    # Keep reported, positive expenditures only (GH #817).  NaN is "not
    # reported"; 0 is a reported zero, which carries no expenditure and
    # would otherwise be indistinguishable from the fabricated zeros this
    # function used to emit.
    long = long.dropna()
    long = long[long > 0]

    out = long.rename('Expenditure').reset_index()
    out = out.rename(columns={'HHID': 'i', 'itmcd': 'j'})
    out = out.set_index(['i', 'j'])[['Expenditure']]
    out['RecallWindow'] = window
    if total is not None:
        keyed = df.dropna(subset=['Derivation']).set_index(['HHID', 'itmcd'])['Derivation']
        out['Derivation'] = keyed.reindex(out.index).astype('string')

    # `j` is an index level, so two items sharing a Preferred Label would be
    # silently pooled by the framework collapse (GH #323, harmonize_seed_crop).
    # The groupby above already pools them -- deliberately, it is how the label
    # map is meant to work -- so what must hold here is that the pooling was
    # complete: one row per (household, label).
    assert out.index.is_unique, (
        f'{fn}: non-unique (i, j) in nonfood_expenditures')
    return out


def _recorded_total_rows(group, wave, which):
    """A group's rows, as the file holds them, indexed ``(t, i)``.

    ``which`` is ``'not-itemised'`` (every row of the group in the households with a
    served remainder), ``'contradicted'`` (the same for the households whose remainder is not
    served, see ``total_contradicted``), ``'from-members'`` or ``'not-with-members'`` (a
    purchase replaced or removed by ``derive_item_from_members``) or ``'total'`` (every
    recorded total). For replacements return members with spending. For omissions
    return all members, including the answers that routed some past the questions.
    Select households using the same decoded amounts as the build. Return the
    original answers."""
    from lsms_library import missing_codes as _mc
    from lsms_library.paths import countries_root
    rounds = RECORDED_TOTALS[group]
    by_member = which in ('from-members', 'not-with-members')
    if by_member:
        rounds = {w: spec for w, spec in rounds.items() if 'module' in spec}
    if which == 'not-with-members' and group == 'education':
        rounds = {w: spec for w, spec in rounds.items() if 'attendance' in spec['module']}
    if wave is not None and wave not in rounds:
        raise ValueError(f'the {group} check covers {sorted(rounds)}, not {wave!r}')
    frames = []
    for w in ([wave] if wave else rounds):
        spec = rounds[w]
        path = str(countries_root().joinpath('Uganda', w, 'Data', *spec['source']))
        hhid, item, values = spec['hhid'], spec['item'], list(spec['values'])
        rows = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        code = pd.to_numeric(rows[item], errors='coerce')
        recorded = rows[values].fillna(0).ne(0).any(axis=1)
        if which == 'total':
            rows = rows[code.eq(spec['total']) & recorded]
        else:
            token = _mc._NATIVE.set(False)
            try:
                read = get_dataframe(path, convert_categoricals=False)
                asked = spec.get('module', {})
                module_fn = asked and str(countries_root().joinpath(
                    'Uganda', w, 'Data', *asked['source']))
                if by_member:
                    module = _module_items(module_fn, asked)
                else:
                    module = _module_total(module_fn, asked) if 'value' in asked else None
            finally:
                _mc._NATIVE.reset(token)
            read = read.assign(amount=read[values].sum(axis=1, min_count=1))
            if by_member:
                read = read.assign(**{item: pd.to_numeric(read[item], errors='coerce')})
                fixed = derive_item_from_members(read, hhid, item, 'amount', values[0],
                                                 spec['total'], module)
                chosen = fixed.gt(0) if which == 'from-members' else fixed.eq(0)
                households = fixed[chosen].index.get_level_values(0)
            else:
                households = derive_not_itemised(
                    read, hhid, item, 'amount', spec['total'], spec['parts'], module,
                    contradicted=which == 'contradicted').index
            rows = rows[code.isin([spec['total'], *spec['parts']]) & recorded
                        & rows[hhid].isin(households)]
            if by_member:
                members = get_dataframe(module_fn, convert_categoricals=False,
                                        missing_codes=False)
                pid = [c for c in members if c.lower() == 'pid']
                answers = [*asked['items'].values(),
                           *(c for c in ('h4q15g', 'h4q15g_1', 'h5q12g', 'h5q12f_1')
                             if c in members)]
                keep = members[asked['hhid']].isin(households)
                if which == 'from-members':
                    keep &= members[answers].fillna(0).ne(0).any(axis=1)
                elif group == 'education':
                    answers.append(asked['attendance'])
                else:
                    answers.extend(['s5q04', 's5q08'])  # illness or injury, consultation
                members = members.loc[keep, [asked['hhid'], *pid, *answers]]
                rows = pd.concat([rows, members.assign(**{hhid: members[asked['hhid']]})])
        rows = rows.copy()
        ids = rows[hhid]
        if 'ids' in spec:
            name, old, new = spec['ids']
            key = get_dataframe(str(countries_root().joinpath('Uganda', w, 'Data', name)))
            ids = ids.map(key.set_index(old)[new].to_dict())
        rows.index = pd.MultiIndex.from_arrays(
            [[w] * len(rows), ids.to_numpy()], names=['t', 'i'])
        frames.append(rows)
    return pd.concat(frames)


def inputs_health_not_itemised(wave=None):
    """The health rows, total included, of each household with a served remainder."""
    return _recorded_total_rows('health', wave, 'not-itemised')


def inputs_health_total(wave=None):
    """Every recorded health total (code 507), as the file holds it."""
    return _recorded_total_rows('health', wave, 'total')


def inputs_education_not_itemised(wave=None):
    """The education rows, total included, of each household with a served remainder."""
    return _recorded_total_rows('education', wave, 'not-itemised')


def inputs_education_contradicted(wave=None):
    """The education rows, total included, of each household whose remainder is not served."""
    return _recorded_total_rows('education', wave, 'contradicted')


def inputs_education_item(wave=None):
    """The education rows and the module's answers of each household with an item served at
    the module's amount."""
    return _recorded_total_rows('education', wave, 'from-members')


def inputs_health_item(wave=None):
    """The health rows and the illness module's answers of each household with an item served
    at the module's amount."""
    return _recorded_total_rows('health', wave, 'from-members')


def inputs_education_item_dropped(wave=None):
    """The education purchases omitted by inference, with blanks as recorded."""
    return _recorded_total_rows('education', wave, 'not-with-members')


def inputs_health_item_dropped(wave=None):
    """The health purchases omitted because the member answers are zero."""
    return _recorded_total_rows('health', wave, 'not-with-members')


def inputs_education_total(wave=None):
    """Every recorded education total (code 606), as the file holds it."""
    return _recorded_total_rows('education', wave, 'total')


def id_walk(df, updated_ids, hh_index='i'):
    '''
    Updates household IDs in panel data across different waves separately.

    Parameters:
        df (DataFrame): Panel data with a MultiIndex, including 't' for wave and 'i' (default) for household ID.
        updated_ids (dict): A dictionary mapping each wave to another dictionary that maps original household IDs to updated IDs.
            Format:
                {wave_1: {original_id: new_id, ...},
                 wave_2: {original_id: new_id, ...}, ...}
        hh_index (str): Index name for the household ID level (default is 'i').

    Example:
        updated_ids = {
            '2013-14': {'0001-001': '101012150028', '0009-001': '101015620053', '0005-001': '101012150022'},
            '2016-17': {'0001-002': '0001-001', '0003-001': '0005-001', '0005-001': '0009-001'}
        }

        In this example, IDs are updated independently for each wave.
        Because the same original household ID across different waves may not represent the same household.
        Specifically, household '0005-001' in wave '2016-17' corresponds to household '0009-001' from wave '2013-14', not '0005-001' from '2013-14'.

    The function handles these wave-specific mappings separately, ensuring accurate household identification over time.
    '''
    index_names = list(df.index.names or [])
    if not index_names:
        raise ValueError("Dataframe must have a named MultiIndex for id_walk.")
    if 't' not in index_names:
        raise KeyError("Index must contain a 't' level for wave identifiers.")

    household_level = hh_index
    fallback_used = False
    if household_level not in index_names:
        for candidate in ('i', 'j'):
            if candidate in index_names:
                household_level = candidate
                fallback_used = True
                break
        else:
            # fallback to the first non-'t' level (or level 0)
            non_wave_levels = [name for name in index_names if name != 't']
            if not non_wave_levels:
                raise KeyError("Cannot determine household index level for id_walk.")
            household_level = non_wave_levels[0]
            fallback_used = True

    household_level_pos = index_names.index(household_level)

    if fallback_used and household_level != hh_index:
        warnings.warn(
            f"id_walk expected index level '{hh_index}' but found '{household_level}'. "
            "Proceeding with the detected household index."
        )

    #seperate df into different waves:
    dfs = {}
    waves = df.index.get_level_values('t').unique()
    for wave in waves:
        dfs[wave] = df[df.index.get_level_values('t') == wave].copy()
    #update ids for each wave
    for wave, df_wave in dfs.items():
        #update ids
        if wave in updated_ids:
            df_wave = df_wave.rename(index=updated_ids[wave], level=household_level)
            #update the dataframe with the new ids
            dfs[wave] = df_wave
        else:
            continue
    #combine the updated dataframes
    df = pd.concat(dfs.values(), axis=0)

    if 'i' not in df.index.names or household_level != 'i':
        df.index = df.index.set_names('i', level=household_level_pos)

    # df= df.rename(index=updated_ids,level=['t', household_level])
    df.attrs['id_converted'] = True
    return df


# ---------------------------------------------------------------------
# plot_features (GH #167 Phase 1 pilot)
# ---------------------------------------------------------------------

ACRES_PER_HECTARE = 2.471053814671653  # 1 ha = 2.471... acres
HECTARES_PER_ACRE = 1.0 / ACRES_PER_HECTARE  # 0.404686 ha / acre


def _harmonized_codes(tablename, key='Code', value='Preferred Label', *, encoding=None):
    """Load a Code -> Preferred Label dict from categorical_mapping.org.

    Mirrors the shape of ``harmonized_unit_labels`` but returns integer
    keys directly (no '---' sentinel restoration; for our use NaN
    Preferred Labels mean "leave the column NaN").
    """
    from lsms_library.local_tools import get_categorical_mapping

    options = {value: value}
    if encoding is not None:
        options['encoding'] = encoding
    raw = get_categorical_mapping(tablename=tablename, idxvars=key,
                                  dirs=_country_mapping_dirs(), **options)
    out = {}
    for k, v in raw.items():
        try:
            int_k = int(k)
        except (TypeError, ValueError):
            int_k = k
        if pd.isna(v) or str(v).strip() in ('---', ''):
            out[int_k] = pd.NA
        else:
            out[int_k] = str(v).strip()
    return out


def _harmonize_acquire_table():
    """Load harmonize_acquire from categorical_mapping.org and return
    a {(Wave, File, Code): Preferred Label} dict for three-key lookup.

    The acquire codes mean different things across waves (GH #167), so
    the table is wave-keyed.  Codes absent from the table map to NaN
    (no silent default)."""
    from lsms_library.local_tools import df_from_orgfile

    # Resolve org file relative to this module (search ../../_ first so
    # wave-script CWDs still find it).
    import os
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, 'categorical_mapping.org'),
        os.path.abspath(os.path.join('..', '..', '_', 'categorical_mapping.org')),
        'categorical_mapping.org',
    ]
    orgfn = next((c for c in candidates if os.path.exists(c)), candidates[0])

    df = df_from_orgfile(orgfn, name='harmonize_acquire',
                         set_columns=True, to_numeric=True, encoding='utf-8')
    out = {}
    for _, row in df.iterrows():
        wv = str(row['Wave']).strip()
        f = str(row['File']).strip()
        c = row['Code']
        try:
            c = int(c)
        except (TypeError, ValueError):
            pass
        lab = row.get('Preferred Label')
        if pd.isna(lab):
            continue
        out[(wv, f, c)] = str(lab).strip()
    return out


def _map_codes(series, code_map):
    """Map a categorical or numeric Series through ``code_map`` (a
    {int: str} dict).  Returns a string Series with NaN where the
    code is not in the map."""
    if series is None:
        return None
    # Stata categoricals come through as strings if convert_categoricals
    # is True.  We need the underlying integer code for the map lookup.
    if isinstance(series.dtype, pd.CategoricalDtype) or series.dtype == object:
        # Reverse map: build {label: code} from the categorical, then
        # invert.  Easier path: re-read the value labels from the raw
        # data.  But for our purposes, the harmonized tables were
        # written against the integer codes; if the wave loaded
        # categoricals, the label string IS the value.  So we map
        # by code only when the dtype is numeric; otherwise treat the
        # string value as already canonical (lowercased + spelling
        # normalized via the harmonize table's *value* column).
        # ---
        # Simpler approach: build a reverse lookup of label_lower -> code,
        # then look up.  For tenure/soil/water tables, the value_labels
        # are the source-survey labels, not our preferred labels — so
        # the simple path doesn't work.  We require an int-keyed series.
        # If we received strings, attempt to recover the int code by
        # forcing convert_categoricals=False in the caller, OR by
        # parsing the label.  For now, raise — callers must pass
        # numeric codes.
        raise TypeError(
            f"_map_codes expects a numeric Series (raw Stata codes); "
            f"got dtype={series.dtype}.  Re-load the source with "
            f"convert_categoricals=False, or pass the integer-coded "
            f"underlying values.")
    # Numeric: convert to nullable Int64 (NaN-safe) and map
    out = series.astype('Int64').map(code_map)
    return out.astype('string').where(out.notna(), pd.NA)


def _served_area_acres(src, c):
    """A parcel's served ``Area`` in acres: the GPS reading, else the estimate.

    Shared by :func:`plot_features_for_wave` and the 2018-19 carry
    (:func:`unchanged_household_carry`), so one rule serves both.
    """
    # Area: prefer GPS-measured, fall back to farmer estimate.
    area_acres = pd.Series(pd.NA, index=src.index, dtype='Float64')
    if c.get('area_gps') in src.columns:
        area_acres = pd.to_numeric(src[c['area_gps']], errors='coerce').astype('Float64')
    if c.get('area_est') in src.columns:
        est = pd.to_numeric(src[c['area_est']], errors='coerce').astype('Float64')
        area_acres = area_acres.where(area_acres.notna(), est)
    # Plausibility clamp: > 2500 acres (~1000 ha) is a data-entry
    # error for Ugandan smallholder parcels (observed 8093 ha in
    # 2005-06); drop to NaN so AreaUnit follows, rather than poison
    # area-weighted aggregates downstream (GH #167).
    return area_acres.where((area_acres <= 2500) | area_acres.isna(), pd.NA)


def plot_features_for_wave(t, source_2a, source_2b, colmap):
    """Build canonical ``plot_features`` for one Uganda UNPS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2013-14"``), used as the ``t`` index value.
    source_2a, source_2b : pd.DataFrame | None
        Raw AGSEC2A (owned parcels) and AGSEC2B (use-rights parcels)
        DataFrames, loaded via ``get_dataframe(..., convert_categoricals=False)``
        so the categorical columns carry integer codes.  ``None`` is
        permitted when a wave lacks one of the source files.
    colmap : dict
        Per-wave column-name map.  Required keys (for any source the
        caller passes):
            hhid           — household id column
            parcel_id      — within-HH parcel sequence column
        Optional keys (NaN where omitted or absent in source):
            area_gps       — GPS-measured parcel area (acres)
            area_est       — farmer-estimated parcel area (acres)
            tenure_system  — Tenure System question (a2aq7 / s2aq7 / ...)
            acquire        — How-acquired question (a2aq8 / s2aq8 / ...)
            soil_type      — Soil-type question
            water_source   — Main-water-source question
            certificate    — Formal certificate-of-title question
                             (a2aq25 / a2aq23 / s2aq23; AGSEC2A only —
                             use-rights parcels in AGSEC2B are never
                             titled, so the question isn't asked there).
            erosion        — Erosion-control / water-harvesting-facility
                             question (a2aq24 / a2aq22a / s2aq22a in
                             AGSEC2A; a2bq23 / a2bq20a / s2aq22a in
                             AGSEC2B).  May be a numeric method code
                             (8/'None' -> no facility, other -> facility)
                             or, in 2009-10, a free-text method string
                             (empty -> NA, any non-empty code -> facility).
        Each value is the column name in the corresponding source df.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id)`` with columns
        ``Area`` (hectares, float), ``AreaUnit`` (str, always 'acres'),
        ``Tenure`` (str), ``TenureSystem`` (str), ``SoilType`` (str),
        ``Irrigated`` (bool nullable), and the GAP-6 parity item columns
        ``SelfReportedArea`` (hectares, float — the *reported* farmer
        estimate, distinct from ``Area`` which prefers the GPS measure),
        ``MeasuredArea`` (hectares, float -- the GPS reading alone, NA where
        it is blank or screened out, never filled from the estimate; GH
        #2101), ``PlotOwned`` (bool nullable), ``PlotCertificate`` (bool
        nullable), and ``ErosionProtection`` (bool nullable).  GPS
        columns (Latitude / Longitude) are reserved in the canonical
        Columns block but not emitted here — Uganda's DMS encoding in
        AGSEC2A is non-standard and mostly NaN; revisit in a follow-up.

    Notes on the GAP-6 reported item columns (audit add, 2026-06-14)
    ----------------------------------------------------------------
    These are REPORTED per-parcel attributes the UNPS questionnaire
    records, mirroring the WB LSMS-ISA harmonised Plot_dataset item
    fields ``self_reported_area`` / ``plot_owned`` / ``plot_certificate``
    / ``erosion_protection`` (UGA_UNPS1.do:396-650).  We store the
    reported booleans only; the WB aggregates ``farm_size`` (Σ area),
    ``nb_plots`` / ``nb_fallow_plots`` (counts) and ``soil_fertility_index``
    (PCA over geospatial soil-quality rasters) are transformations and are
    NOT stored.  ``plot_slope`` and the soil-quality tags are dropped
    entirely: they come from the GPS ``geovars`` raster file keyed on the
    household (not the parcel) and are not survey-reported plot attributes.
    """
    tenure_system_map = _harmonized_codes('harmonize_tenure_system', encoding='utf-8')
    soil_map = _harmonized_codes('harmonize_soil', encoding='utf-8')
    water_map = _harmonized_codes('harmonize_water', encoding='utf-8')
    acquire_map = _harmonize_acquire_table()

    pieces = []
    for letter, src in (('A', source_2a), ('B', source_2b)):
        if src is None or src.empty:
            continue

        # Build the per-row canonical frame
        c = colmap  # alias
        hh = _format_agsec_hhid(src[c['hhid']], t)
        parcel = src[c['parcel_id']].apply(format_id)
        plot_id = parcel.astype(str) + f'_{letter}'

        area_acres = _served_area_acres(src, c)
        area_ha = area_acres * HECTARES_PER_ACRE

        area_unit = pd.Series(['acres'] * len(src), index=src.index, dtype='string')
        # Where area is NaN, leave AreaUnit NaN too (no measurement = no unit).
        area_unit = area_unit.where(area_acres.notna(), pd.NA)

        # SelfReportedArea (GAP-6 parity): the farmer-estimated parcel
        # size, kept as its own REPORTED column in hectares.  Distinct
        # from Area, which prefers the GPS measure and only falls back to
        # this estimate.  WB: area_self_reported = A2aq5 * 0.404686.
        self_reported_ha = pd.Series(pd.NA, index=src.index, dtype='Float64')
        if c.get('area_est') in src.columns:
            sr_acres = pd.to_numeric(src[c['area_est']], errors='coerce').astype('Float64')
            # Same plausibility clamp as Area (drop > 2500 acres).
            sr_acres = sr_acres.where((sr_acres <= 2500) | sr_acres.isna(), pd.NA)
            self_reported_ha = sr_acres * HECTARES_PER_ACRE

        # MeasuredArea (ruling 2026-12-19, U9, GH #2101): the GPS reading
        # alone, in hectares, with no fallback to the farmer estimate, so a
        # missing reading is not hidden behind an estimate.  The same screen as
        # Area (> 2500 acres -> NA).  A recorded zero stays zero, as it does in
        # Area (whose GPS-first zero rule is unchanged).  NA where the reading
        # is blank or the wave's map names no GPS column.
        measured_ha = pd.Series(pd.NA, index=src.index, dtype='Float64')
        if c.get('area_gps') in src.columns:
            gps_acres = pd.to_numeric(src[c['area_gps']], errors='coerce').astype('Float64')
            gps_acres = gps_acres.where((gps_acres <= 2500) | gps_acres.isna(), pd.NA)
            measured_ha = gps_acres * HECTARES_PER_ACRE

        # TenureSystem (Freehold/Leasehold/Mailo/Customary/...)
        tenure_system = pd.Series(pd.NA, index=src.index, dtype='string')
        ts_col = c.get('tenure_system')
        if ts_col and ts_col in src.columns:
            tenure_system = _map_codes(src[ts_col], tenure_system_map)

        # Tenure: wave-keyed acquire-mode code -> canonical tenure.  The
        # same raw code means different things across waves (e.g. 2B
        # code 1 = 'purchased' in 2005-06 but 'agreement' in 2009-15),
        # so the lookup is keyed on (wave, File, Code).  Unmapped codes
        # ('Do not know', etc.) and absent acquire columns stay NaN --
        # NO silent file-letter default (GH #167; the old default
        # mislabelled ~85% of 2005-06 2B rows and made 2A content-free).
        acq_col = c.get('acquire')
        tenure = pd.Series(pd.NA, index=src.index, dtype='string')
        if acq_col and acq_col in src.columns:
            acq = src[acq_col].astype('Int64')
            tenure = acq.map(lambda code: acquire_map.get((t, f'2{letter}', int(code)))
                             if pd.notna(code) else pd.NA).astype('string')

        # SoilType
        soil_type = pd.Series(pd.NA, index=src.index, dtype='string')
        soil_col = c.get('soil_type')
        if soil_col and soil_col in src.columns:
            soil_type = _map_codes(src[soil_col], soil_map)

        # Irrigated boolean derived from water_source
        irrigated = pd.Series(pd.NA, index=src.index, dtype='boolean')
        water_col = c.get('water_source')
        if water_col and water_col in src.columns:
            water_label = _map_codes(src[water_col], water_map)
            irrigated = (water_label == 'Irrigated').astype('boolean')
            # Where water_label is NaN, leave irrigated as NaN too
            irrigated = irrigated.where(water_label.notna(), pd.NA)

        # PlotCertificate (GAP-6 parity): reported formal/customary
        # certificate-of-title flag.  Source codes 1-3 = a certificate
        # type (title / customary / occupancy) -> True; 4 = 'No document'
        # -> False; anything else / missing -> NA.  Only AGSEC2A (owned
        # parcels) asks this — use-rights AGSEC2B parcels are never
        # titled, so the column is absent there and stays NA.
        # WB: recode A2aq25 (1/3 = 1 "Yes") (4 = 0 "No").
        plot_certificate = pd.Series(pd.NA, index=src.index, dtype='boolean')
        cert_col = c.get('certificate')
        if cert_col and cert_col in src.columns:
            cert = pd.to_numeric(src[cert_col], errors='coerce').astype('Int64')
            plot_certificate = pd.Series(pd.NA, index=src.index, dtype='boolean')
            plot_certificate = plot_certificate.mask(cert.isin([1, 2, 3]), True)
            plot_certificate = plot_certificate.mask(cert.eq(4).fillna(False), False)

        # PlotOwned (GAP-6 parity): reported ownership flag derived from
        # the how-acquired question.  AGSEC2A acquire codes 1 (Purchased)
        # / 2 (Inherited/gift) -> owned (True); 3 (Leased-in) / 4 (Just
        # walked in) -> not owned (False); 5 (Do not know) / 6 (Other) ->
        # NA.  In the 2018-19+ merged code list, 6/7 (given by local
        # authorities / government) are treated as owned and 8/9
        # (agreement / without agreement) as use-rights (not owned).
        # AGSEC2B parcels are use-rights by construction -> False.
        # A parcel with a certificate is owned regardless of acquire
        # mode (WB: replace plot_owned = 1 if plot_certificate==1).
        plot_owned = pd.Series(pd.NA, index=src.index, dtype='boolean')
        acq_owned_codes = [1, 2, 6, 7]
        acq_notowned_codes = [3, 4, 8, 9]
        if letter == 'B':
            # Use-rights parcels: never owned (acquire codes are
            # agreement / without-agreement / other).
            plot_owned = pd.Series(False, index=src.index, dtype='boolean')
            # But leave NA where the source row carries no acquire info
            # at all (defensive — keeps parity with the 2A path).
            if acq_col and acq_col in src.columns:
                acq_b = src[acq_col].astype('Int64')
                plot_owned = plot_owned.where(acq_b.notna(), pd.NA)
        elif acq_col and acq_col in src.columns:
            acq_a = src[acq_col].astype('Int64')
            plot_owned = pd.Series(pd.NA, index=src.index, dtype='boolean')
            plot_owned = plot_owned.mask(acq_a.isin(acq_owned_codes), True)
            plot_owned = plot_owned.mask(acq_a.isin(acq_notowned_codes), False)
        # Only an affirmative certificate overrides the acquisition evidence.
        plot_owned = plot_owned.mask(plot_certificate.fillna(False), True)

        # ErosionProtection (GAP-6 parity): reported presence of an
        # erosion-control / water-harvesting facility on the parcel.
        # The source column is either a numeric method code (later
        # waves: 8 / 'none' -> no facility -> False, any other listed
        # method -> True) or, in 2009-10, a free-text multi-method
        # string (empty -> NA, any non-empty code -> a facility is
        # present -> True).  WB: encode then recode 'None' levels -> 0,
        # else -> 1 (UGA_UNPS1.do:644-648).
        erosion_protection = pd.Series(pd.NA, index=src.index, dtype='boolean')
        erosion_col = c.get('erosion')
        if erosion_col and erosion_col in src.columns:
            es = src[erosion_col]
            if pd.api.types.is_numeric_dtype(es):
                en = pd.to_numeric(es, errors='coerce').astype('Int64')
                erosion_protection = pd.Series(pd.NA, index=src.index, dtype='boolean')
                # Only reported code 8 means no facility; missing is unknown.
                erosion_protection = erosion_protection.mask(en.eq(8).fillna(False), False)
                erosion_protection = erosion_protection.mask(
                    en.notna() & (en != 8), True)
            else:
                # Free-text multi-method string (2009-10 / 2010-11).  The
                # column holds concatenated method-letter codes; a genuine
                # method present -> a facility exists (True).  Placeholder
                # non-answers ('', '0', '-', '.', 'none') carry no
                # facility information and stay NA.  We deliberately do
                # NOT reproduce the WB encode-then-recode-by-level logic
                # (UGA_UNPS2.do:641-648), which is brittle to the
                # alphabetical encode order.
                es_str = es.astype('string').str.strip()
                placeholder = {'', '0', '-', '.', 'none'}
                is_placeholder = es_str.isna() | es_str.str.lower().isin(placeholder)
                erosion_protection = pd.Series(pd.NA, index=src.index, dtype='boolean')
                erosion_protection = erosion_protection.mask(~is_placeholder, True)

        # GPS deferred for v1.  Uganda's DMS encoding in AGSEC2A is
        # non-standard (Minutes ranges 0-99, Seconds 0-999) and the
        # columns are mostly NaN; revisit when a maintainer with
        # Uganda-specific knowledge can confirm the encoding.
        # Canonical Latitude / Longitude in data_info.yml stay
        # reserved for future countries (e.g. Ethiopia ESS) that
        # have decimal-degree plot GPS.

        piece = pd.DataFrame({
            't':                t,
            'i':                hh.values,
            'plot_id':          plot_id.values,
            'Area':             area_ha.values,
            'AreaUnit':         area_unit.values,
            'Tenure':           tenure.values,
            'TenureSystem':     tenure_system.values,
            'SoilType':         soil_type.values,
            'Irrigated':        irrigated.values,
            'SelfReportedArea': self_reported_ha.values,
            'MeasuredArea':     measured_ha.values,
            'PlotOwned':        plot_owned.values,
            'PlotCertificate':  plot_certificate.values,
            'ErosionProtection': erosion_protection.values,
        })
        pieces.append(piece)

    if not pieces:
        return pd.DataFrame(
            columns=['Area','AreaUnit','Tenure','TenureSystem',
                     'SoilType','Irrigated','SelfReportedArea','MeasuredArea',
                     'PlotOwned','PlotCertificate','ErosionProtection'])

    df = pd.concat(pieces, ignore_index=True)
    df = df.set_index(['t', 'i', 'plot_id'])
    return df


# ---------------------------------------------------------------------
# plot_features 2018-19: the unchanged-household carry (GH #2126, U15)
# ---------------------------------------------------------------------
#
# 2018-19 asks of every parcel held at the last visit whether its size
# "increased, remained the same or decreased since last wave" (AGSEC2A
# s2aq3_1a, AGSEC2B s2aq03_1).  The question before it, "still own this parcel?
# / new parcel" (3.2), is not released, so a blank answer does not say why it is
# blank.  Of 1,740 blanks, 1,366 have an area or an answer the form preloads for
# a parcel held before (location, tenure, soil, topography): read as new.  The other 374
# have none of them.  They look like parcels held before whose answer is missing,
# which is an inference: a household with one carries nothing.  The
# questionnaire preloads an unchanged parcel's size, location, tenure, soil
# and topography from 2015-16 ("PRELOAD INFORMATION FOR COL 4 TO 9";
# "2=Remained the same (>> 10)"; 2018-19/Documentation/agriculture_qx.pdf,
# p. 3), and the release does not carry the preload: on the 3,662 unchanged
# parcels the area questions are blank on every row, so they are served with
# Area NA.  A parcel-ID link to 2015-16 failed its checks (CONTENTS.org).  The
# maintainer ruled (2026-12-20, G5 and G11) a HOUSEHOLD-level carry: where the
# household's whole 2015-16 parcel set is accounted for by its unchanged
# parcels, the 2015-16 total area is served once, on a plot_id='Farm-level'
# row, allocated to no parcel.

#: The registry key on the carried row.
_PLOT_CARRY_KEY = 'Uganda::plot_features::unchanged-household-carry'
#: The registry key on an unchanged parcel with no area whose household carries
#: nothing.  Its ``Area`` is NA: the key marks a missing value, not a constructed one.
_PLOT_NOT_CARRIED_KEY = 'Uganda::plot_features::unchanged-parcel-area-not-carried'
#: The wave the carry serves and the wave it reads.
_PLOT_CARRY_WAVE, _PLOT_CARRY_ORIGIN = '2018-19', '2015-16'
#: 2018-19 columns: household, parcel, the served area pair, the size-change
#: question (1 increased, 2 remained the same, 3 decreased), and ``new``, the
#: answers the form preloads for a parcel held before and asks of a new one
#: (location, tenure, soil, topography).  The release also holds a location on
#: 179 parcels that grew or shrank; no blank is read as new on location alone.  The area pair is the one
#: ``2018-19/_/plot_features.py`` serves (a test checks they agree).
_PLOT_CARRY_CURRENT = {
    'A': dict(hhid='hhid', parcel_id='parcelID', area_gps='s2aq4', area_est='s2aq5',
              change='s2aq3_1a', new=('s2aq6', 's2aq7', 's2aq16', 's2aq19')),
    'B': dict(hhid='hhid', parcel_id='parcelID', area_gps='s2aq04', area_est='s2aq05',
              change='s2aq03_1', new=('s2aq06', 's2aq07', 's2aq16', 's2aq19')),
}
#: The codes the form gives each of the ``new`` answers, in that order.
_PLOT_NEW_CODES = ((1, 2, 3, 4, 6), (1, 2, 3, 4, 6), (1, 2, 3, 4), (1, 2, 3, 4, 5, 6))
#: 2015-16 columns, as ``2015-16/_/plot_features.py`` serves them.
_PLOT_CARRY_PARENT = {
    'A': dict(hhid='HHID', parcel_id='parcelID', area_gps='a2aq4', area_est='a2aq5'),
    'B': dict(hhid='HHID', parcel_id='parcelID', area_gps='a2bq4', area_est='a2bq5'),
}
#: "Remained the same".
_PLOT_CARRY_SAME = 2
#: Why a household with an unchanged parcel carries nothing, in the order the
#: gates are applied; each such household is counted under its first failed gate.
#: The order moves no household into or out of ``'carried'``.  ``size_change_unanswered``
#: stands after ``some_parcel_changed``, which refuses whatever the blank answer
#: would have been, and before ``count_differs``, whose count of parcels held
#: before is not known while one parcel's status is not.
PLOT_CARRY_GATES = (
    'no_gsec1_link',            # the household is not in GSEC1 (or its t0_hhid is blank: none is)
    'parent_has_no_parcels',    # the 2015-16 household has no AGSEC2A/2B parcel
    'parent_shared',            # another 2018-19 household names the same parent
    'some_parcel_changed',      # a previously held parcel increased or decreased
    'size_change_unanswered',   # a parcel's size-change answer is blank and nothing shows it is new
    'count_differs',            # previously held parcels != the parent's parcel count
    'parent_parcel_without_area',  # a 2015-16 parcel has no positive served Area
    'unchanged_parcel_has_area',   # 2018-19 serves an area on an unchanged parcel
)


class UnchangedCarryWarning(UserWarning):
    """Counts the 2018-19 households with an unchanged parcel left at Area NA."""


def _carry_change_table(current):
    """``(i, plot_id, change, unanswered, Area)`` of every 2018-19 parcel, keyed as served.

    *current* maps ``'A'`` / ``'B'`` to the raw 2018-19 AGSEC2A / AGSEC2B.  The
    size-change question is required: a release without it raises, rather
    than carrying nothing and reading as "no unchanged parcel".  So are the
    new-parcel answers, without which every blank would read as unanswered.

    ``unanswered`` is True where the size-change answer is blank and the parcel
    has no usable area (one ``plot_features`` would serve: positive, at most
    2,500 acres) and none of the new-parcel answers in a code of the form, so
    nothing in the release shows it is new.  That it was held before is an
    inference.
    """
    pieces = []
    for letter, src in current.items():
        c = _PLOT_CARRY_CURRENT[letter]
        if src is None or src.empty:
            continue
        shows_new = [c['area_gps'], c['area_est'], *c['new']]
        missing = [k for k in (c['hhid'], c['parcel_id'], c['change'], *shows_new)
                   if k not in src.columns]
        if missing:
            raise KeyError(f'Uganda {_PLOT_CARRY_WAVE} AGSEC2{letter}: no {missing} '
                           f'(columns the unchanged-parcel carry reads, GH #2126)')
        area = _served_area_acres(src, c) * HECTARES_PER_ACRE
        new = area.gt(0).fillna(False).astype(bool)
        for column, codes in zip(c['new'], _PLOT_NEW_CODES, strict=True):
            new = new | pd.to_numeric(src[column], errors='coerce').isin(codes)
        pieces.append(pd.DataFrame({
            'i': _format_agsec_hhid(src[c['hhid']], _PLOT_CARRY_WAVE).values,
            'plot_id': (src[c['parcel_id']].apply(format_id).astype(str) + f'_{letter}').values,
            'change': pd.to_numeric(src[c['change']], errors='coerce').values,
            'unanswered': (src[c['change']].isna() & ~new).values,
            'Area': area.values,
        }))
    out = pd.concat(pieces, ignore_index=True)
    if out.duplicated(['i', 'plot_id']).any():
        raise ValueError(f'Uganda {_PLOT_CARRY_WAVE}: a parcel key repeats in AGSEC2A/2B')
    return out


def _unchanged_carry(current, read_links, read_parent):
    """The 2015-16 parcels a 2018-19 household carries, and every household's gate.

    Returns ``(parcels, gates)``.  ``parcels`` is the 2015-16 AGSEC2A/2B rows of
    the carrying households, raw columns as stored, indexed ``(t, i)`` on the
    2018-19 household, with ``_source`` naming the file.  ``gates`` maps each
    2018-19 household with an unchanged parcel to ``'carried'`` or the first of
    :data:`PLOT_CARRY_GATES` it fails.

    *read_links* returns 2018-19 ``GSEC1`` (``hhid``, ``t0_hhid``) and
    *read_parent* the 2015-16 ``(AGSEC2A, AGSEC2B)``.  Neither is called when no
    parcel is unchanged: there is nothing to carry.
    """
    change = _carry_change_table(current)
    unchanged = change['change'].eq(_PLOT_CARRY_SAME).fillna(False).astype(bool)
    candidates = pd.Index(change.loc[unchanged, 'i'].unique(), name='i')
    empty = pd.DataFrame(index=pd.MultiIndex.from_tuples([], names=['t', 'i']))
    if candidates.empty:
        return empty, pd.Series(dtype='string', name='gate')

    held = change['change'].notna()
    area_on_unchanged = unchanged & (change['Area'] > 0).fillna(False).astype(bool)
    by_hh = pd.DataFrame({'i': change['i'], 'held': held, 'unchanged': unchanged,
                          'unanswered': change['unanswered'],
                          'area_on_unchanged': area_on_unchanged}).groupby('i').sum()

    links = read_links()[['hhid', 't0_hhid']]
    links = pd.DataFrame({'i': _format_agsec_hhid(links['hhid'], _PLOT_CARRY_WAVE),
                          't0': _format_agsec_hhid(links['t0_hhid'], _PLOT_CARRY_ORIGIN)})
    links = links.dropna(subset=['i'])
    links['t0'] = links['t0'].where(links['t0'].ne('').fillna(False), None)  # blank is no key
    if links['i'].duplicated().any():
        raise ValueError(f'Uganda {_PLOT_CARRY_WAVE} GSEC1: a household id repeats')
    parents = links['t0'].dropna()
    shared = set(parents[parents.duplicated(keep=False)])
    t0 = links.set_index('i')['t0']

    parent_rows = []
    parent_a, parent_b = read_parent()
    for letter, src in (('A', parent_a), ('B', parent_b)):
        c = _PLOT_CARRY_PARENT[letter]
        raw = src[[c['hhid'], c['parcel_id'], c['area_gps'], c['area_est']]].copy()
        raw['_source'] = f'AGSEC2{letter}.dta'
        raw['_t0'] = _format_agsec_hhid(src[c['hhid']], _PLOT_CARRY_ORIGIN).values
        raw['_area_ha'] = (_served_area_acres(src, c) * HECTARES_PER_ACRE).values
        parent_rows.append(raw)
    parent = pd.concat(parent_rows, ignore_index=True)
    positive = (parent['_area_ha'] > 0).fillna(False).astype(bool)
    by_parent = pd.DataFrame({'_t0': parent['_t0'], 'n': 1, 'positive': positive}
                             ).groupby('_t0').sum()

    gates = {}
    for i in candidates:
        h = by_hh.loc[i]
        p = t0.get(i)
        if p is None or pd.isna(p):
            gate = 'no_gsec1_link'
        elif p not in by_parent.index:
            gate = 'parent_has_no_parcels'
        elif p in shared:
            gate = 'parent_shared'
        elif h['unchanged'] < h['held']:
            gate = 'some_parcel_changed'
        elif h['unanswered'] > 0:
            gate = 'size_change_unanswered'
        elif h['held'] != by_parent.at[p, 'n']:
            gate = 'count_differs'
        elif by_parent.at[p, 'positive'] < by_parent.at[p, 'n']:
            gate = 'parent_parcel_without_area'
        elif h['area_on_unchanged'] > 0:
            gate = 'unchanged_parcel_has_area'
        else:
            gate = 'carried'
        gates[i] = gate
    gates = pd.Series(gates, dtype='string', name='gate').rename_axis('i').sort_index()

    carried = gates.index[gates.eq('carried')]
    owner = pd.Series(carried, index=t0.loc[carried].values)
    rows = parent.loc[parent['_t0'].isin(owner.index)].copy()
    rows['t'] = _PLOT_CARRY_WAVE
    rows['i'] = rows['_t0'].map(owner).values
    rows = rows.drop(columns=['_t0', '_area_ha']).set_index(['t', 'i']).sort_index(kind='stable')
    return rows, gates


def derive_unchanged_household_carry(inputs):
    """The total served ``Area`` (ha) of a household's carried 2015-16 parcels.

    *inputs* is :func:`inputs_unchanged_household_carry`'s frame: one row per
    2015-16 parcel, its raw area pair under the file's own names.  Each row's
    area follows the served rule (GPS, else the estimate, > 2,500 acres
    screened); the household's rows are summed.
    """
    area = pd.Series(pd.NA, index=inputs.index, dtype='Float64')
    for letter, c in _PLOT_CARRY_PARENT.items():
        rows = np.flatnonzero(inputs['_source'].eq(f'AGSEC2{letter}.dta').to_numpy())
        if rows.size:
            area.iloc[rows] = (_served_area_acres(inputs.iloc[rows], c)
                               * HECTARES_PER_ACRE).to_numpy()
    return area.groupby(level=['t', 'i']).sum(min_count=1).rename('Area')


def inputs_unchanged_household_carry(wave):
    """The 2015-16 parcels behind each carried total, keyed to the 2018-19 household.

    One row per 2015-16 AGSEC2A/2B parcel of a carrying household, the raw
    columns as stored (``HHID``, ``parcelID``, ``a2aq4``/``a2aq5`` or
    ``a2bq4``/``a2bq5``), ``_source`` naming the file, indexed
    ``(t, i)`` on the 2018-19 household.  A household the gates refuse has
    nothing here, because nothing was computed for it.
    """
    _, _, rows, _ = _held_unchanged_carry(wave)
    return rows


def _held_unchanged_carry(wave):
    """``(current, links, parcels, gates)`` read from the held 2018-19 and 2015-16 files."""
    if wave != _PLOT_CARRY_WAVE:
        raise ValueError(f'Uganda unchanged-parcel carry: {wave} carries no area '
                         f'(only {_PLOT_CARRY_WAVE}; GH #2126)')
    current = {'A': _uganda_cover('2018-19/Data/AGSEC2A.dta'),
               'B': _uganda_cover('2018-19/Data/AGSEC2B.dta')}
    links = _uganda_cover('2018-19/Data/GSEC1.dta')
    rows, gates = _unchanged_carry(
        current, lambda: links,
        lambda: (_uganda_cover('2015-16/Data/AGSEC2A.dta'),
                 _uganda_cover('2015-16/Data/AGSEC2B.dta')))
    return current, links, rows, gates


def unchanged_parcels_not_carried(change, gates):
    """The unchanged parcels whose area is served nowhere, and why.

    *change* is :func:`_carry_change_table`'s frame and *gates*
    :func:`_unchanged_carry`'s.  A Series on ``(i, plot_id)``: one row per
    2018-19 parcel that "remained the same", has no served ``Area`` of its own,
    and belongs to a household that carries no total.  The value ``reason`` is
    the household's first failed gate (:data:`PLOT_CARRY_GATES`).  This is the
    registered function of :data:`_PLOT_NOT_CARRIED_KEY`.  It selects rows and
    computes no area.
    """
    rows = change.loc[change['change'].eq(_PLOT_CARRY_SAME).fillna(False).astype(bool)
                      & change['Area'].isna()]
    reason = rows['i'].map(gates).astype('string')
    if reason.isna().any():
        raise ValueError(f'Uganda {_PLOT_CARRY_WAVE}: an unchanged parcel has no gate')
    out = pd.Series(reason.array, name='reason',
                    index=pd.MultiIndex.from_frame(rows[['i', 'plot_id']]))
    return out[out.ne('carried')]


def _not_carried_inputs(current, links, gates):
    """The raw rows of :func:`unchanged_parcels_not_carried`'s parcels."""
    reason = unchanged_parcels_not_carried(_carry_change_table(current), gates)
    t0 = pd.Series(links['t0_hhid'].values,
                   index=_format_agsec_hhid(links['hhid'], _PLOT_CARRY_WAVE).values)
    pieces = []
    for letter, src in current.items():
        c = _PLOT_CARRY_CURRENT[letter]
        raw = src[[c[k] for k in ('hhid', 'parcel_id', 'change', 'area_gps', 'area_est')]].copy()
        i = _format_agsec_hhid(src[c['hhid']], _PLOT_CARRY_WAVE)
        raw['t0_hhid'] = src['t0_hhid'].values
        raw['GSEC1_t0_hhid'] = i.map(t0).values
        raw['_source'] = f'AGSEC2{letter}.dta'
        plot = src[c['parcel_id']].apply(format_id).astype(str) + f'_{letter}'
        raw.index = pd.MultiIndex.from_arrays([i, plot], names=['i', 'plot_id'])
        pieces.append(raw)
    rows = pd.concat(pieces).loc[lambda x: x.index.isin(reason.index)]
    rows['reason'] = reason.reindex(rows.index).array
    rows = pd.concat({_PLOT_CARRY_WAVE: rows}, names=['t'])
    return rows.sort_index(kind='stable')


def inputs_unchanged_parcel_not_carried(wave):
    """The 2018-19 parcels left without an area, with the reason for each.

    One row per parcel, indexed ``(t, i, plot_id)`` as served: the raw
    AGSEC2A/2B household, parcel, size-change and (blank) area columns as
    stored, the file's own ``t0_hhid``, ``_source`` naming the file,
    ``GSEC1_t0_hhid`` (the link the carry reads; missing where the household is
    not in GSEC1), and ``reason``, the first condition its household failed
    (:data:`PLOT_CARRY_GATES`).  Two more rows than are keyed: two parcels with
    no answer in any served column, whose empty rows the library does not serve.
    Counting the distinct households by ``reason`` gives the partition of
    refused households.
    """
    current, links, _, gates = _held_unchanged_carry(wave)
    return _not_carried_inputs(current, links, gates)


def unchanged_household_carry(served, current, read_links, read_parent):
    """*served* (2018-19 ``plot_features``) with the carried ``Farm-level`` rows.

    One row per carrying household, ``plot_id='Farm-level'``: ``Area`` is the
    total served area of its 2015-16 parcels (:func:`derive_unchanged_household_carry`),
    ``AreaUnit`` ``'acres'`` (the unit every summed area was recorded in), every
    other column NA, and ``Derivation`` the registry key.  The household's own
    unchanged parcels keep their rows with ``Area`` NA, so the total is counted
    once.  In a household that carries nothing, an unchanged parcel with no area
    is keyed :data:`_PLOT_NOT_CARRIED_KEY` (:func:`unchanged_parcels_not_carried`);
    its ``Area`` stays NA.  A parcel with no answer at all is not keyed, because
    the library does not serve its empty row.  ``attrs['unchanged_household_carry']`` counts every
    household with an unchanged parcel by its gate, and those keyed parcels; an
    :class:`UnchangedCarryWarning` says both.  With no unchanged parcel,
    *served* is returned as it is.
    """
    parcels, gates = _unchanged_carry(current, read_links, read_parent)
    if gates.empty:
        return served
    area = derive_unchanged_household_carry(parcels)
    index = pd.MultiIndex.from_tuples(
        [(t, i, _FARM_LEVEL) for t, i in area.index], names=served.index.names)
    carry = served.iloc[:0].reindex(index)
    carry['Area'] = pd.Series(area.to_numpy(), index=index, dtype=served['Area'].dtype)
    carry['AreaUnit'] = pd.Series('acres', index=index, dtype=served['AreaUnit'].dtype)
    out = pd.concat([served, carry])
    if not out.index.is_unique:
        raise ValueError(f'Uganda {_PLOT_CARRY_WAVE}: a carried row repeats a served key')
    out = _add_derivation(out, out.index.get_level_values('plot_id') == _FARM_LEVEL,
                          _PLOT_CARRY_KEY)
    counts = gates.value_counts()
    change = _carry_change_table(current)
    unchanged = change.loc[change['change'].eq(_PLOT_CARRY_SAME), 'i']
    not_carried = unchanged_parcels_not_carried(change, gates)
    parcels_left = int(len(not_carried))
    keyed = out.index.droplevel('t').isin(not_carried.index)
    if keyed.sum() != parcels_left or out.loc[keyed, 'Area'].notna().any():
        raise ValueError(f'Uganda {_PLOT_CARRY_WAVE}: the unchanged parcels left without '
                         f'an area are not the served rows with Area NA')
    # A parcel with no answer in any column is dropped by _finalize_result.  The key
    # would make its row non-empty and so serve it: a new plot in nb_plots.  Not keyed.
    answered = out.drop(columns='Derivation').notna().any(axis=1).to_numpy()
    out = _add_derivation(out, keyed & answered, _PLOT_NOT_CARRIED_KEY)
    report = {
        'households_with_unchanged_parcel': int(len(gates)),
        'unchanged_parcels': int(len(unchanged)),
        'unchanged_parcels_left_na': parcels_left,
        'unchanged_parcels_left_na_no_answer': int((keyed & ~answered).sum()),
        'carried': int(counts.get('carried', 0)),
        'carried_parcels_2015_16': int(len(parcels)),
        'carried_ha': float(area.sum()),
        'left_na': {g: int(counts.get(g, 0)) for g in PLOT_CARRY_GATES},
    }
    out.attrs['unchanged_household_carry'] = report
    left = int(len(gates) - report['carried'])
    if left:
        named = ', '.join(f'{g} {n:,}' for g, n in report['left_na'].items() if n)
        warnings.warn(
            f"Uganda/plot_features {_PLOT_CARRY_WAVE}: {left:,} of "
            f"{len(gates):,} households with a parcel whose size 'remained the "
            f"same' carry no 2015-16 area, so {parcels_left:,} of "
            f"{len(unchanged):,} unchanged parcels have an area nowhere "
            f"({named}); {report['carried']:,} carry it on a Farm-level row "
            f"({_PLOT_CARRY_KEY}).", UnchangedCarryWarning, stacklevel=2)
    return out


# ----------------------------------------------------------------------
# Crop visits and their reference cropping seasons (GH #2151)
# ----------------------------------------------------------------------
#
# The ``season`` level of crop_production, plot_inputs and plot_labor is the
# VISIT: 'A' is the first-visit module (AGSEC3A / 4A / 5A), 'B' the
# second-visit module (3B / 4B / 5B).  It is NOT a calendar cropping season.
# Uganda has two cropping seasons a year (first ~Jan-Jun, second ~Jul-Dec), and
# which one each visit asks about changes across waves: from 2009-10 to 2013-14
# visit A is the first season of the year; in 2005-06 and from 2015-16 on it is
# the SECOND season of the previous year.  Reading A as "first season" therefore swaps the
# two seasons (and their weather) from 2015-16 on.
#
# Value: (reference year, cropping season 1 | 2), only where verified.
# Evidence, from the release's own variable labels unless a questionnaire,
# manual or recorded date is cited:
#   2005-06  The UNHS agriculture questionnaire (2005-06/Documentation/
#            "UNHS.2005-06. AgricQuest_final new.pdf") heads Section 7A
#            "Disposition of Crops: Second Crop Season 2004 (July - December
#            2004) FIRST VISIT" (p. 8) and 7B "... First Crop Season 2005
#            (January - June 2005) SECOND VISIT" (p. 12); 4A / 4B (pp. 5, 9)
#            agree.  The .dta labels of 7B are copies of 7A's and say "second
#            season" (a7bq4a, a7bq7-a7bq12); the questionnaire is the
#            evidence.  These are household-by-crop modules with no plot
#            (FARM_CROP_COLMAPS, GH #2152).
#   2009-10  Ruled 2026-12-19 (U6): A = first season of 2009 (Jan-Jun), B =
#            second season of 2009 (Jul-Dec).  The labels conflict: AGSEC5A and
#            5B both say "the first season of 2009" (5B's are a copy of 5A's),
#            while the DDI (2009-10/Documentation/ddi-documentation-english_
#            microdata-1001.pdf, pp. 103-110) says 3A / 5A "first season of
#            2010" and 3B / 5B "second season of 2010".  The fieldwork dates
#            settle the year.  GSEC1 h1bq2a-c (date of full administration of
#            the household questionnaire) puts visit 1 in Sep 2009 - Feb 2010
#            (1,499 households) and visit 2 in Mar - Aug 2010 (1,432); only the
#            44 households of `visit` 3, "Interviewed in Oct-Dec 2010 in 1
#            Visit", fall later.  Of the 2,348 AGSEC5B households, 2,320 were
#            interviewed by August 2010, 25 in Oct - Dec 2010 and 3 have no
#            date, so the DDI's "second season of 2010" (Jul - Dec 2010) had not
#            been harvested when nearly all of them answered.  AGSEC1's a2aq1
#            names "the last completed cropping season (Jan - June. 2009)".
#            2010-11, the same design a year later, is A = (2010, 1),
#            B = (2010, 2).  LIMIT: no AGSEC file carries its own visit date;
#            the windows are the household questionnaire's, and the release
#            records no harvest month or year for 2009-10.
#   2010-11  a5aq6a / a5bq6a "harvest during the first / second seaon of 2010";
#            a3aq41 / a3bq41 agree.
#   2011-12  The questionnaire (2011-12/Documentation/
#            Uganda2011-12AgricultureQuestionnaire.pdf) heads 5A "FIRST VISIT
#            ... First Crop Season of 2011" (p. 12), 3B "SECOND VISIT ... second
#            cropping season of 2011" (p. 18) and 5B "SECOND VISIT ... Second
#            Crop Season of 2011" (p. 20); the interviewer manual
#            (UNPS2011-12_AgricultureQx_Manual.pdf, pp. 2 and 22) gives
#            "SECOND CROPPING SEASON OF 2011 (JULY - DECEMBER 2011)".  AGSEC4A /
#            4B record planting dates: of crops planted in 2011, 95% of visit
#            A's (7,736 of 8,165) were planted in Jan-May and 77% of visit B's
#            (5,334 of 6,928) in Jul-Sep.  The .dta labels mislead: every 5B
#            harvest label and most 3B labels say "first season of 2011", as
#            does the 5B harvest question printed under the p. 20 heading
#            itself; only 3B's a3bq46 says "second season of 2011".
#   2013-14  a5aq12 / a5bq12 "first / second season of 2013"; a3aq34 / a3bq34
#            agree (questionnaire, catalogue 2663).
#   2015-16  a5aq6a "second season of 2014", a5bq6a "first season of 2015";
#            a3aq34 / a3bq34 agree (questionnaire, catalogue 3460).
#   2018-19  s5aq06a_1 "second season of 2017", s5bq06a_1 "first season of
#            2018".  AGSEC3A's s3aq34 label says "the 2nd season of 2016"; the
#            label is the error: the questionnaire (2018-19/Documentation/
#            agriculture_qx.pdf, pp. 8-9) heads module 3A "second cropping
#            season of 2017 (JUL TO DEC 2017)", and the recorded harvest start
#            years are 2017 (the 2018-19 labor files are GH #2143).
#   2019-20  agsec5a / 5b "(2018 ...)" / "(2019 ...)"; agsec4a s4aq01 "second
#            cropping season of 2018", agsec4b s4bq01 "First cropping season
#            (Jan - Jun 2019)"; 3A / 3B agree (questionnaire, catalogue 3902).
# Where harvest-end months are calendar months (2010-11, 2013-14, 2018-19,
# 2019-20), a first-season visit's harvests end mostly in Jun-Aug and a
# second-season visit's in Nov-Jan; tests/test_gh2151_uganda_crop_visits.py
# checks that on the held files, together with the recorded harvest start
# years and 2011-12's planting months.
CROP_VISIT_REFERENCE = {
    '2005-06': {'A': (2004, 2), 'B': (2005, 1)},
    '2009-10': {'A': (2009, 1), 'B': (2009, 2)},
    '2010-11': {'A': (2010, 1), 'B': (2010, 2)},
    '2011-12': {'A': (2011, 1), 'B': (2011, 2)},
    '2013-14': {'A': (2013, 1), 'B': (2013, 2)},
    '2015-16': {'A': (2014, 2), 'B': (2015, 1)},
    '2018-19': {'A': (2017, 2), 'B': (2018, 1)},
    '2019-20': {'A': (2018, 2), 'B': (2019, 1)},
}

# Waves with crop visits whose reference season is NOT recorded, and why.
# Empty since 2009-10 was mapped (ruling 2026-12-19, U6); kept so a wave whose
# visits cannot be settled is recorded with its reason rather than guessed.
CROP_VISIT_UNVERIFIED = {}


def crop_visit_reference(wave, visit):
    """Return ``(year, cropping_season)`` that crop visit ``visit`` of ``wave``
    asks about, where verified (``CROP_VISIT_REFERENCE``, GH #2151).

    ``visit`` is the native ``season`` value, ``'A'`` or ``'B'``.  Raises
    ``KeyError`` for a wave whose visits are not verified, naming why, and for
    any other visit label -- never a guess.
    """
    if visit not in ('A', 'B'):
        raise KeyError(f'Uganda crop visit must be A or B, not {visit!r}')
    if wave in CROP_VISIT_UNVERIFIED:
        raise KeyError(f'Uganda {wave}: crop visit reference season not verified: '
                       f'{CROP_VISIT_UNVERIFIED[wave]}')
    if wave not in CROP_VISIT_REFERENCE:
        raise KeyError(f'Uganda {wave}: no crop visit reference recorded')
    return CROP_VISIT_REFERENCE[wave][visit]



# ----------------------------------------------------------------------
# crop_production  (GAP 1 — item-level post-harvest crop module)
# ----------------------------------------------------------------------
#
# Grain: (t, i, plot, j, u, condition, season).  One row per *reported*
# harvest record for a crop on a plot.  Stores REPORTED values only —
# Quantity (native harvest unit u, in state `condition`), Quantity_sold,
# Value_sold, harvest_month and the intercropped / perennial flags.  No
# harvest_kg / yield / main_crop / value-share — those are transformations
# over these item rows.
#
# Source: AGSEC5A (visit A) + AGSEC5B (visit B), the UNPS post-harvest
# crop module.  2005-06 (UNHS) has no plot-level harvest: its AGSEC7A / 7B
# record harvests per household and crop, served on Farm-level rows
# (FARM_CROP_COLMAPS, GH #2152).  ``season`` is the visit, not a calendar cropping season: see
# CROP_VISIT_REFERENCE above (GH #2151).  Column names drift across waves, so each wave passes an
# explicit colmap.
#
# `condition` (GH #323 / #637) is the harvest CONDITION — UNPS question 6c,
# "how much did you harvest AND IN WHAT STATE/CONDITION".  It is a real
# level of the survey's grain, not a nuisance: the same plot-crop-season is
# reported once per state, so 240 kg of dry coffee and 100 kg of fresh
# coffee are two separate records.  Before it was indexed they collided and
# were SUMMED, adding dry weight to fresh weight.  The two vintages encode
# the same 20-code scheme differently:
#
#   2009-16 LONG   one column group per season; the condition is a VALUE in
#                  a5aq6b / a5bq6b, with multiple source rows per plot-crop.
#   2018-20 WIDE   parallel _1 / _2 slots; the condition for each slot is a
#                  value in its own column (s5aq06c_1 / s5aq06c_2, ...).
#                  The slot number is NOT an ordinal "first/second harvest"
#                  — you read the condition label out of the slot's own 6c
#                  column, which draws on the identical integer scheme.
#
# See Uganda/_/CONTENTS.org "Harvest condition on crop_production" for the
# per-wave source columns, the evidence, and the residual collisions.
#
# plot id mirrors the WB harmonised plot_id = hhid-parcel-plot; its parcel
# component (hhid-parcel) is the same parcel that plot_features keys on
# (plot_features uses the coarser parcel grain with an _A/_B source tag).

_CROP_TABLE = 'harmonize_crop'
_HARVEST_UNIT_TABLE = 'harvest_units'
_HARVEST_CONDITION_TABLE = 'harvest_conditions'

# Sentinel for a harvest record whose condition code is missing or outside
# the labelled scheme.  MUST be a real string, never pd.NA: the duplicate
# collapse below uses ``groupby(level=...)``, whose default ``dropna=True``
# silently DELETES rows with a null index key (this already costs 431 rows
# in 2009-10 via a null `plot`).  Mirrors the 'Unknown' sentinel on `u`.
_CONDITION_UNKNOWN = 'unknown_condition'

# The household-grain plot marker (GH #843 / #1457), spelled as
# ``transformations._PLOT_FARM_LEVEL`` (a test pins the two together; not
# imported, so this module stays out of the kg-inference closure).  A harvest
# a module records per household and crop, with no plot, sits on ONE row with
# this ``plot_id`` and is never allocated across the plot roster (GH #2152).
_FARM_LEVEL = 'Farm-level'


def _crop_label_map():
    return _harmonized_codes(_CROP_TABLE)


def _harvest_unit_map():
    return _harmonized_codes(_HARVEST_UNIT_TABLE)


def _harvest_condition_map():
    return _harmonized_codes(_HARVEST_CONDITION_TABLE)


class CropColmapError(KeyError):
    """A ``CROP_COLMAPS`` entry names a source column that does not exist.

    Raised rather than silently falling back, because every fallback in
    ``crop_production_for_wave`` is *invisible in the output*: a mis-typed
    condition column sentinels a whole wave-season to ``unknown_condition``,
    a mis-typed quantity column drops the slot entirely, and a mis-typed unit
    column sets ``u='Unknown'`` everywhere.  All three look exactly like
    "this wave genuinely does not record that", which is a claim the config
    is allowed to make — but only by writing ``None``, explicitly.
    """


def _require(df, name, where, why):
    """Return ``df[name]``; raise ``CropColmapError`` if the column is absent.

    ``name`` of ``None`` never reaches here — a ``None`` in the colmap is the
    declared, auditable way to say "this wave has no such column".
    """
    if name not in df.columns:
        near = [c for c in df.columns if str(c).lower().startswith(str(name)[:5].lower())]
        raise CropColmapError(
            f"CROP_COLMAPS[{where}] names {name!r} as the {why} column, but that "
            f"column is not in the source file (columns starting similarly: "
            f"{near or 'none'}).  Fix the colmap, or write None to declare "
            f"explicitly that this wave records no {why}."
        )
    return df[name]


def _to_int_code(series):
    """Coerce a (possibly categorical/float/str) code column to Int64."""
    if series is None:
        return None
    if isinstance(series.dtype, pd.CategoricalDtype):
        # When convert_categoricals=False the categories ARE the codes;
        # otherwise fall back to numeric coercion of the string form.
        try:
            return series.astype('Int64')
        except (TypeError, ValueError):
            return pd.to_numeric(series.astype(str), errors='coerce').astype('Int64')
    return pd.to_numeric(series, errors='coerce').astype('Int64')


def _production_observations(df, cm, cond, source_ref, slot, where):
    """Name source observations, before any selection (ledger GH1198 §3/§4).

    ``source_ref`` is supplied by the loader, not guessed from a wave name.
    Physical positions are release-order coordinates, never survey IDs.
    """
    if not isinstance(source_ref, str) or not source_ref.strip():
        raise ValueError('Uganda crop_production requires an explicit source reference')
    row = pd.Series(np.arange(len(df)), dtype='string')
    locator = 'row:' + source_ref + ':' + row
    if cm.get('production_id') is not None:
        native = _require(df, cm['production_id'], where, 'production id')
        native = native.apply(format_id).reset_index(drop=True).astype('string')
        native = native.mask(native.eq(''), pd.NA)
        token = ('reported:' + native).fillna('missing-id:' + locator)
        constructed = native.isna().any()
    elif cond.get('production_slot') is not None:
        token = pd.Series('slot:' + str(cond['production_slot']),
                          index=range(len(df)), dtype='string')
        constructed = False
    else:
        token = locator.copy()
        constructed = True
    if constructed and source_ref.startswith('missing:'):
        raise ValueError('Uganda crop_production constructed identity has no verified source')
    # The slot belongs to the physical locator even for long-form sources.
    physical_slot = cond.get('production_slot', slot)
    return token, locator, locator + '/slot:' + str(physical_slot)


# Where a crop's harvest status is recorded, by wave and visit (GH #2153,
# ruling 2026-12-19, U10).  Q5.2 "Is crop still immature?" {1 Yes, 2 No}
# from 2011-12; Q5.3 "Did you harvest [crop] from this plot?" {1 Yes, fully
# harvested; 2 Yes, partially harvested; 3 No} from 2018-19.  2005-06 to
# 2010-11 ask neither.  Passed to crop_production_for_wave as ``status=`` by
# the wave scripts.
CROP_STATUS = {
    '2011-12': {'A': {'immature': 'a5aq5_2'}, 'B': {'immature': 'a5bq5_2'}},
    '2013-14': {'A': {'immature': 'a5aq5_2'}, 'B': {'immature': 'a5bq5_2'}},
    '2015-16': {'A': {'immature': 'a5aq5_2'}, 'B': {'immature': 'a5bq5_2'}},
    '2018-19': {'A': {'immature': 's5aq05_2', 'harvested': 'harvest'},
                'B': {'immature': 's5bq05_2', 'harvested': 'harvest_b'}},
    '2019-20': {'A': {'immature': 's5aq05_2', 'harvested': 'harvest'},
                'B': {'immature': 's5bq05_2', 'harvested': 'harvest_b'}},
}

#: The served ``harvest_status`` values.  ``mature``: Q5.2 says the crop is
#: not immature and no Q5.3 answer is recorded (before 2018-19 Q5.3 is not
#: asked).
HARVEST_STATUS_IMMATURE = {1: 'immature', 2: 'mature'}
HARVEST_STATUS_HARVESTED = {1: 'fully_harvested', 2: 'partially_harvested', 3: 'not_harvested'}


def _harvest_status(df5, sc, where):
    """One AGSEC5 record's harvest status (U10): Q5.3's answer where recorded,
    else Q5.2's; NA where neither is (``sc`` names the two columns)."""
    out = pd.Series(pd.NA, index=df5.index, dtype='object')
    for key, labels in (('immature', HARVEST_STATUS_IMMATURE),
                        ('harvested', HARVEST_STATUS_HARVESTED)):
        if not (sc or {}).get(key):
            continue
        code = _to_int_code(_require(df5, sc[key], where, f'harvest status ({key})'))
        for c, label in labels.items():
            out = out.mask(code.eq(c).fillna(False).to_numpy(dtype=bool), label)
    return out


def _harvest_record_keys(df5, cm, t, w, crop_map):
    """``(hh, parcel, plot, plot_id, j)`` of every AGSEC5 row, for the two tables
    that serve its records (``crop_production``, ``crop_disposition``)."""
    hh = _format_agsec_hhid(_require(df5, cm['hhid'], w, 'household id'), t)
    farm_level = bool(cm.get('farm_level'))
    if farm_level:
        # A household-by-crop module (2005-06 AGSEC7A / 7B, GH #2152):
        # no parcel, no plot.  Every record is ONE Farm-level row; it is
        # never looked up in, or joined to, a plot roster.
        if cm.get('parcel') or cm.get('plot'):
            raise CropColmapError(
                f"CROP colmap [{w}]: a farm_level module names no parcel or plot")
        parcel = plot = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='object')
        plot_id = pd.Series(_FARM_LEVEL, index=df5.index, dtype='object')
    else:
        parcel = _require(df5, cm['parcel'], w, 'parcel id').apply(format_id)
        plot = (_require(df5, cm['plot'], w, 'plot id').apply(format_id)
                if cm.get('plot') else pd.Series(['']*len(df5), index=df5.index))
        plot_id = _plot_key(hh, parcel, plot)
    crop_code = _to_int_code(_require(df5, cm['crop'], w, 'crop code'))
    j = crop_code.map(lambda c: crop_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    return hh, parcel, plot, plot_id, j


def _harvest_answers(df5, cond, ws, unit_map, condition_map):
    """One slot's harvest and sale answers (Q6a-c, Q7a-c, Q8), decoded and
    NA-bearing, for the two tables that serve them.  No sentinel is filled here."""
    qty = pd.to_numeric(_require(df5, cond['qty'], ws, 'quantity'), errors='coerce')
    # SURVEY-REPORTED missing-value sentinel on the harvest quantity
    # (UNPS q6a).  2009-10's a5aq6a/a5bq6a use `99999` for "no
    # information reported" -- an EXACT-VALUE strip, never a range
    # (99998 / 100000 are real quantities and must survive).  EPAR's
    # own pipeline (EPAR_UW_Uganda_UNPS_W1.do:558,
    # `replace quantity_harv=. if quantity_harv==99999`) applies the
    # same unconditional rule to the coalesced A/B column; GH #861.
    # Declared per-condition via `qty_sentinel` in CROP_COLMAPS so it
    # stays wave-scoped -- only 2009-10 sets it (measured: no other
    # wave's Quantity carries this value as a sentinel).
    qty_sentinel = cond.get('qty_sentinel')
    if qty_sentinel is not None:
        qty = qty.where(qty != qty_sentinel, np.nan)

    # reported native unit
    if cond.get('unit'):
        ucode = _to_int_code(_require(df5, cond['unit'], ws, 'unit'))
        u = ucode.map(lambda c: unit_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    else:
        u = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='object')

    # reported harvest CONDITION (UNPS q6c).
    if cond.get('condition'):
        ccode = _to_int_code(_require(df5, cond['condition'], ws, 'condition'))
        condition = ccode.map(
            lambda c: condition_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    else:
        condition = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='object')
    qsold = (pd.to_numeric(_require(df5, cond['qty_sold'], ws, 'quantity sold'),
                           errors='coerce') if cond.get('qty_sold')
             else pd.Series([pd.NA]*len(df5), index=df5.index))
    vsold = (pd.to_numeric(_require(df5, cond['value_sold'], ws, 'value sold'),
                           errors='coerce') if cond.get('value_sold')
             else pd.Series([pd.NA]*len(df5), index=df5.index))

    # THE SALE HAS ITS OWN UNIT AND ITS OWN CONDITION (GH #824).
    # UNPS question 7 is compound -- "how much of the harvest was
    # sold, IN WHAT CONDITION and IN WHAT UNIT" -- so q7c is a
    # second unit code, on the SAME `harvest_units` scheme as the
    # harvest unit q6c but not the same answer: they disagree on
    # 2.0-10.4% of sale rows by wave.  `Value_sold / Quantity_sold`
    # is a price per ONE q7c unit; stamping it on a row whose `u`
    # advertises the harvest unit is what this wires away.
    # Mapped through the identical `unit_map` / `condition_map`, so
    # the vocabulary is the same one `u` and `condition` use.
    #
    # A code the scheme does not know becomes NA and is NOT
    # sentinel-filled: unlike `u` and `condition` these are plain
    # COLUMNS, so no `groupby(dropna=True)` can delete their rows,
    # and NA correctly says "the survey did not record a unit for
    # this sale" rather than inventing an 'Unknown' category.
    if cond.get('unit_sold'):
        uscode = _to_int_code(_require(df5, cond['unit_sold'], ws, 'unit sold'))
        usold = uscode.map(
            lambda c: unit_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    else:
        usold = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='object')

    if cond.get('condition_sold'):
        cscode = _to_int_code(_require(df5, cond['condition_sold'], ws,
                                       'condition sold'))
        csold = cscode.map(
            lambda c: condition_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    else:
        csold = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='object')
    return dict(qty=qty, u=u, condition=condition, qty_sold=qsold, value_sold=vsold,
                unit_sold=usold, condition_sold=csold)


# GH #829: the sale value of 2015-16 in shillings.
#
# `a5aq8` / `a5bq8` ("What was the value?") are shipped DIVIDED BY 100 in
# this wave, and in this wave only.  This is a defect in the distributed
# file, not a survey convention: the 2015-16 Agriculture & Livestock
# questionnaire (World Bank catalogue entry 3460; not held in this repository)
# asks "What was the value?  UShs" on p.13 (SECTION 5A CONT'D)
# and p.21 (SECTION 5B CONT'D) in words identical to the 2013-14
# questionnaire's pp.13/21 -- no "in '000", no "in hundreds", no changed
# answer box; and the DDI ships no variable codebook and an empty
# data-processing section.  The divisor is MEASURED, not assumed:
#
#   1. Storage type.  Of the 432 variables carried by the same name in both
#      2013-14 and 2015-16 across 16 AGSEC files, 38 change Stata storage
#      type and `a5aq8` / `a5bq8` are the ONLY two that go int32 -> double.
#      A currency answer key is not a double.
#   2. `a5aq8 x 100` is an exact integer on 100.00% of the 6 906 sale rows
#      (3 898 season A + 3 008 season B), and the roundness ladder of the
#      reconstruction matches 2013-14's raw column: divisible by
#      100 / 1 000 / 10 000 in 0.9949 / 0.9510 / 0.6690 of rows against
#      0.9988 / 0.9561 / 0.6701.  The non-integer share left behind
#      (0.51% / 0.30%) is exactly the neighbouring waves' share of values
#      that are not multiples of 100.
#   3. On rows whose SOLD unit is literally Kg -- no conversion factor in
#      the arithmetic at all -- the median implied price is 10 UGX/kg
#      against 1 000 (2011-12), 1 000 (2013-14) and 1 300 (2019-20).  It is
#      not a mixture: 99.25% of those rows imply under 100 UGX/kg.
#
# There is no fixed re-release to acquire: this repo's AGSEC5A.dta is
# byte-identical (md5 3117b28c356a480a896701efd7779b47) to
# agriculture/AGSEC5A.dta inside the World Bank's current live
# UGA_2015_UNPS_v02_M_STATA14.zip.  REMOVE THIS FUNCTION if the World Bank
# re-releases the wave with the column at its proper scale.
#
# See `Uganda/_/CONTENTS.org` (#829) for the full evidence.
#
# The revert instruction above is prose, and prose is not enforcement: if the
# World Bank re-releases this wave at the proper scale and someone re-acquires
# the data, an unremoved x100 makes 2015-16 a hundred times too LARGE -- same
# shape, so the coverage grader cannot see it.  So the guard below asserts the
# defect is STILL THERE before correcting it.  The median of positive
# `a5aq8` / `a5bq8` is ~855 / ~1000 in the defective file against 70 000 -
# 150 000 in every neighbouring wave; 10 000 sits in that gap.
_VALUE_SOLD_SCALE = 100
_DEFECT_MEDIAN_CEILING = 10_000


def restore_sale_value_2015_16(df5a, df5b):
    """``(df5a, df5b)`` of 2015-16 with Q8 (``a5aq8`` / ``a5bq8``) in shillings
    (GH #829).  ``crop_production`` and ``crop_disposition`` both read the sale
    through this, so the two serve one value."""
    out = []
    for df, col in ((df5a, 'a5aq8'), (df5b, 'a5bq8')):
        if df is not None:
            assert col in df.columns, (
                f"{col} absent from 2015-16 AGSEC5; #829 rescale would be silent")
            v = pd.to_numeric(df[col], errors='coerce')
            med = v[v > 0].median()
            assert med < _DEFECT_MEDIAN_CEILING, (
                f"GH #829: {col} median of positive values is {med:,.0f}, at or above "
                f"{_DEFECT_MEDIAN_CEILING:,} -- the divide-by-100 defect this function "
                f"corrects is NOT present.  The World Bank has most likely re-released the "
                f"wave; REMOVE the x100 rather than relaxing this assertion."
            )
            df = df.assign(**{col: v * _VALUE_SOLD_SCALE})
        out.append(df)
    return tuple(out)


def crop_production_for_wave(t, df5a, df5b, df4a, colmap, df4b=None,
                             *, source_refs, status=None):
    """Build canonical ``crop_production`` for one Uganda UNPS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2013-14"``).
    df5a, df5b : pd.DataFrame | None
        Raw AGSEC5A (visit A) / AGSEC5B (visit B) post-harvest crop
        modules, loaded with ``convert_categoricals=False`` so code
        columns carry integer codes.  ``None`` permitted.
    df4a : pd.DataFrame | None
        Raw AGSEC4A plot-crop roster -- the first VISIT's -- for season
        A's intercropped flag and, where available, the perennial flag.
        ``None`` permitted; when absent the season-A flags are NaN.
    df4b : pd.DataFrame | None
        Raw AGSEC4B plot-crop roster -- the second VISIT's -- for season
        B's intercropped flag.  ``None`` permitted; when absent season B's
        flag is NaN.  It is NEVER filled in from ``df4a``: the crop stand
        is asked separately per visit and the two answers differ on
        23.3-31.2% of plots (GH #872).
    colmap : dict
        Per-(season) column maps keyed by ``'A'`` / ``'B'``.  Each value
        is a dict with keys:
            hhid, parcel, plot, crop       — id columns
            production_id                 -- reported record ID, or None
            conditions : list of dicts, one per parallel harvest-record
                         set, each with keys:
                qty           — reported harvest quantity column
                production_slot -- actual wide condition slot, where present
                unit          — reported harvest unit code column (or None)
                condition     — reported harvest CONDITION/state code column
                                (UNPS q6c; None only if the wave has none)
                qty_sold      — reported quantity sold column (or None)
                unit_sold     -- reported unit OF THE SALE (UNPS q7c, "Unit
                                Code" on the sale block; or None).  A
                                SECOND unit, distinct from `unit` above:
                                UNPS asks question 7 as a compound
                                question ("how much was sold, in what
                                condition, and in what unit"), so
                                `qty_sold` is denominated in q7c and NOT in
                                the harvest unit q6c.  Emitted as
                                ``Unit_sold``, mapped through the SAME
                                `harvest_units` table as `u`.
                condition_sold -- reported CONDITION of the sold quantity
                                (UNPS q7b; or None).  Emitted as
                                ``Condition_sold`` on the same 20-code
                                `harvest_conditions` vocabulary as the
                                harvest `condition` index level.
                value_sold    -- reported sale value column (or None).
                                NOTE: `Value_sold / Quantity_sold` is a
                                price per ONE ``Unit_sold`` AS REPORTED.
                                Where ``Unit_sold`` and ``u`` DISAGREE the
                                two reports contradict each other and the
                                row is a data-quality FLAG, not an
                                identification of which unit is right --
                                ``Unit_sold`` is the closer denominator on
                                only ~40-45% of those rows (GH #824
                                red-team).  See data_info.yml.
                month         — harvest-end month code column (or None)
                kg_factor     — SURVEY-REPORTED kilograms per one unit of
                                the row's ``u`` (UNPS q6d, "Conversion
                                factor into kg?"; or None).  Emitted as the
                                ``KgFactor`` column; a value of 0 is read as
                                "not recorded" and becomes NaN, because 0 kg
                                per unit is not a weight.
    intercrop_map : (passed via ``colmap['intercrop']`` for season A and
        ``colmap['intercrop_B']`` for season B) optional dicts
            hhid, parcel, plot, flag, [crop], [perennial], [planting_month]
        describing how to read the intercropped flag from ``df4a`` /
        ``df4b`` respectively.  A season whose block is absent (or whose
        frame is None) serves NA for that season -- never the other
        season's answer.
    source_refs : dict
        Explicit A/B source identities computed by the loader with
        ``local_tools.source_fingerprint`` from the same paths it reads.
        A dvc identity contains the source name and SHA256 of its sidecar,
        not a raw-file MD5. Synthetic callers supply synthetic references.
    status : dict, optional
        Per-season ``{'immature': col, 'harvested': col}`` naming the
        harvest-status questions (``CROP_STATUS[t]``; GH #2153).  ``None``
        (the default, and any season it omits) serves ``harvest_status`` NA.

    Raises
    ------
    CropColmapError
        If the colmap NAMES a column that is not in the source file.  Every
        fallback here is invisible in the output — a wrong condition column
        sentinels a whole wave-season to ``unknown_condition``, a wrong
        quantity column drops the slot — so a name that does not resolve is
        a config bug, not a survey fact.  To state a survey fact ("this wave
        records no unit"), write ``None``, which is checked and auditable.
        See ``tests/test_uganda_crop_condition.py``.

    Returns
    -------
    pd.DataFrame indexed by
    ``(t, i, plot_id, j, u, condition, season, production_obs)`` with columns
        ``Quantity`` (Float64), ``Quantity_sold`` (Float64),
        ``Value_sold`` (Float64), ``Unit_sold`` (string, the unit the SALE
        was reported in -- GH #824), ``Condition_sold`` (string),
        ``harvest_month`` (Int64 1-12), ``harvest_year`` (Int64, the year
        the harvest ENDED as recorded, Q6f_1; 2013-14 on, NA where the wave
        or the slot records none, GH #2230), ``intercropped`` (boolean),
        ``KgFactor`` (Float64, NaN where the wave declares no ``kg_factor``
        column or the household reported none), ``KgFactor_sold`` (Float64,
        the sold unit's reported kg per unit, Q7d; 2015-16 only, GH #2146;
        NaN elsewhere and where 0 or blank) and
        ``harvest_status``
        (string: ``immature`` / ``mature`` / ``fully_harvested`` /
        ``partially_harvested`` / ``not_harvested``, the record's own
        answer, on the rows the record already yields; no row is added for a
        status alone, GH #2153).

        ``Unit_sold`` / ``Condition_sold`` are NA -- never a sentinel --
        where the wave records no such column, where the household reported
        no sale, or where the reported code is outside the labelled scheme.
        The ``'Unknown'`` / ``'unknown_condition'`` sentinels exist ONLY
        because ``u`` and ``condition`` are declared INDEX levels and a null
        index key is silently deleted by ``groupby(dropna=True)``; these two
        are ordinary columns and carry no such hazard, so NA is both safe
        and more honest (it distinguishes "no sale on this row" from a
        value).  The ``perennial`` / ``planting_month`` lookups are wired but
        not emitted — no current Uganda wave populates them cleanly (they
        would be all-null).
    """
    crop_map = _crop_label_map()
    unit_map = _harvest_unit_map()
    condition_map = _harvest_condition_map()
    if t == '2005-06':
        # UNHS AGSEC7A/B only (GH #2217). Keep the dictionaries used by
        # the later UNPS harvests, dispositions and seed rosters intact.
        crop_map = crop_map | _harmonized_codes('unhs_2005_crops')
        unit_map = unit_map | _harmonized_codes('unhs_2005_units')
        condition_map = condition_map | _harmonized_codes('unhs_2005_conditions')

    # --- intercropped / perennial / planting from AGSEC4A / AGSEC4B ---
    # ONE LOOKUP PER VISIT (GH #872 follow-up).  AGSEC4A rosters visit A's
    # plot-crops and AGSEC4B visit B's (which cropping season each visit
    # covers depends on the wave: CROP_VISIT_REFERENCE, GH #2151); the crop
    # stand is asked separately in each.  Reading the 4A answer for season-B
    # harvest rows -- which is what this did until the season key was added --
    # contradicts AGSEC4B on 23.3-31.2% of the rows where both are available,
    # because a plot really is planted differently in the two visits' seasons.  Measured
    # plot-level A-vs-B disagreement: 29.5 / 26.7 / 31.0 / 24.8 / 26.3 /
    # 27.9 / 23.3% by wave.  AGSEC4B also covers the AGSEC5B harvest rows far
    # better than AGSEC4A does (86.6-99.95% vs 54.8-88.1%).
    inter_lookup = {'A': {}, 'B': {}}   # season -> (hh, parcel, plot) -> bool
    perennial_lookup = {}  # (hh, parcel, plot, crop) -> bool
    planting_lookup = {}   # (hh, parcel, plot, crop) -> Int month
    for season4, key4a, df4 in (('A', 'intercrop', df4a),
                                ('B', 'intercrop_B', df4b)):
        ic = colmap.get(key4a)
        if df4 is None or ic is None:
            continue
        hh4 = _format_agsec_hhid(df4[ic['hhid']], t)
        pa4 = df4[ic['parcel']].apply(format_id)
        pl4 = df4[ic['plot']].apply(format_id)
        key3 = list(zip(hh4, pa4, pl4))
        w4 = f"{t!r}][{key4a!r}"
        if ic.get('flag'):
            flagcode = _to_int_code(_require(df4, ic['flag'], w4, 'intercrop flag'))
            # {1: Pure Stand, 2: Mixed/Inter cropped} -> 2 is True (GH #872).
            for k, c in zip(key3, flagcode):
                if pd.notna(c):
                    inter_lookup[season4][k] = bool(int(c) == 2)
        if ic.get('crop'):
            crop4 = _to_int_code(_require(df4, ic['crop'], w4, 'intercrop crop'))
            key4 = list(zip(hh4, pa4, pl4, crop4))
            if ic.get('perennial'):
                per = _to_int_code(_require(df4, ic['perennial'], w4, 'perennial'))
                for k, c in zip(key4, per):
                    if pd.notna(c):
                        perennial_lookup[k] = bool(int(c) == 2)
            if ic.get('planting_month'):
                pm = _to_int_code(_require(df4, ic['planting_month'], w4,
                                           'planting month'))
                for k, m in zip(key4, pm):
                    if pd.notna(m) and 1 <= int(m) <= 12:
                        planting_lookup[k] = int(m)

    pieces = []
    for season, df5 in (('A', df5a), ('B', df5b)):
        if df5 is None or len(df5) == 0:
            continue
        cm = colmap.get(season)
        if cm is None:
            continue

        w = f"{t!r}][{season!r}"
        hstatus = _harvest_status(df5, (status or {}).get(season), w)
        hh, parcel, plot, plot_id, j = _harvest_record_keys(df5, cm, t, w, crop_map)

        for n, cond in enumerate(cm['conditions']):
            ws = f"{w}]['conditions'][{n}"
            qcol = cond.get('qty')
            if not qcol:
                continue
            observation, row_locator, slot_locator = _production_observations(
                df5, cm, cond, source_refs.get(season), n + 1, w)
            ans = _harvest_answers(df5, cond, ws, unit_map, condition_map)
            qty, u, condition = ans['qty'], ans['u'], ans['condition']
            qsold, vsold = ans['qty_sold'], ans['value_sold']
            usold, csold = ans['unit_sold'], ans['condition_sold']
            # `condition` is an index level here: sentinel-filled rather than
            # left NA -- see _CONDITION_UNKNOWN.
            condition = condition.astype('object').where(
                condition.notna(), _CONDITION_UNKNOWN)

            if cond.get('month'):
                hm = _to_int_code(_require(df5, cond['month'], ws, 'harvest month'))
                hm = hm.where((hm >= 1) & (hm <= 12), pd.NA)
            else:
                hm = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='Int64')

            # The year the harvest ENDED, as recorded (GH #2230): no range
            # mask -- an implausible year is served as the survey holds it
            # and counted in CONTENTS.org, as the other crop dates are.
            if cond.get('year'):
                hy = _to_int_code(_require(df5, cond['year'], ws, 'harvest year'))
            else:
                hy = pd.Series([pd.NA]*len(df5), index=df5.index, dtype='Int64')

            # SURVEY-REPORTED kg per one native unit (UNPS q6d).  Independent
            # of the unit LABEL, so it is the only kg basis available for a
            # wave-season whose unit column the extract dropped (2018-19
            # season A).  0 means "not recorded", NOT "weighs nothing" —
            # keeping it would zero out the row's kilograms, so it is NaN'd
            # here rather than downstream where the intent would be lost.
            if cond.get('kg_factor'):
                kgf = pd.to_numeric(
                    _require(df5, cond['kg_factor'], ws, 'kg conversion factor'),
                    errors='coerce')
                kgf = kgf.where(kgf > 0, np.nan)
            else:
                kgf = pd.Series([np.nan]*len(df5), index=df5.index, dtype='float64')
            # The SOLD unit's reported kg per unit (Q7d), served raw beside
            # Unit_sold (U12, GH #2146; 2015-16 only): never filled from
            # KgFactor, never inferred.  0 is not a weight -> NaN, as above.
            if cond.get('kg_factor_sold'):
                kgfs = pd.to_numeric(
                    _require(df5, cond['kg_factor_sold'], ws, 'sold kg conversion factor'),
                    errors='coerce')
                kgfs = kgfs.where(kgfs > 0, np.nan)
            else:
                kgfs = pd.Series([np.nan]*len(df5), index=df5.index, dtype='float64')

            piece = pd.DataFrame({
                't':             t,
                'i':             hh.values,
                'plot_id':          plot_id.values,
                'j':             j.values,
                'u':             u.values,
                'condition':     condition.values,
                'season':        season,
                'production_obs': observation.array,
                '_production_row': row_locator.array,
                '_production_locator': slot_locator.array,
                'Quantity':      qty.values,
                'Quantity_sold': qsold.values,
                'Value_sold':    vsold.values,
                'Unit_sold':     usold.values,
                'Condition_sold': csold.values,
                'harvest_month': hm.values,
                'harvest_year':  hy.values,
                'KgFactor':      kgf.values,
                'KgFactor_sold': kgfs.values,
                'harvest_status': hstatus.values,
            })
            # intercropped flag (plot-level) joined from THIS SEASON's crop
            # roster -- AGSEC4A for season A, AGSEC4B for season B.  A wave
            # that declares no roster for a season serves NA there; it never
            # borrows the other season's answer (GH #872).  The
            # perennial_lookup / planting_lookup hooks exist for future
            # waves but no current Uganda wave populates them cleanly, so
            # those columns are not emitted (they would be all-null).
            if cm.get('farm_level'):
                piece['intercropped'] = pd.NA
            else:
                k3 = list(zip(hh.values, parcel.values, plot.values))
                season_inter = inter_lookup[season]
                piece['intercropped'] = [season_inter.get(k, pd.NA) for k in k3]
            pieces.append(piece)

    cols = ['Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold',
            'Condition_sold', 'harvest_month', 'harvest_year', 'intercropped',
            'KgFactor', 'KgFactor_sold', 'harvest_status']
    if not pieces:
        return pd.DataFrame(columns=cols)

    df = pd.concat(pieces, ignore_index=True)

    # Drop rows with no crop label and no quantity at all (empty source
    # rows / land-status placeholders with nothing reported).
    df = df[df['j'].notna()]
    # Keep rows even when Quantity is NaN but a sale was reported; drop
    # only when ALL reported measures are missing.  A 2009-10 qty_sentinel
    # row that carries no Quantity_sold / Value_sold either (3,077 of
    # 3,097, measured -- GH #861 red-team) is therefore dropped HERE, by
    # the same filter and for the same reason as this wave's other 907
    # genuinely-blank rows: the survey recorded no measure of any kind.
    # (An earlier version of this fix tracked a pre-mask `_qty_reported`
    # flag to keep those rows with Quantity NaN.  Dropped: the framework's
    # `Country._finalize_result` dropna(how='all') deletes them anyway on
    # every read, so the flag was inert at the delivered table and only
    # produced a misleading "rows unchanged" claim in CONTENTS.org.)
    measure_cols = ['Quantity', 'Quantity_sold', 'Value_sold']
    df = df[df[measure_cols].notna().any(axis=1)]

    df['Quantity'] = pd.to_numeric(df['Quantity'], errors='coerce').astype('Float64')
    df['Quantity_sold'] = pd.to_numeric(df['Quantity_sold'], errors='coerce').astype('Float64')
    df['Value_sold'] = pd.to_numeric(df['Value_sold'], errors='coerce').astype('Float64')
    df['harvest_month'] = pd.to_numeric(df['harvest_month'], errors='coerce').astype('Int64')
    df['harvest_year'] = pd.to_numeric(df['harvest_year'], errors='coerce').astype('Int64')
    df['intercropped'] = df['intercropped'].astype('boolean')
    df['KgFactor'] = pd.to_numeric(df['KgFactor'], errors='coerce').astype('Float64')
    df['KgFactor_sold'] = pd.to_numeric(df['KgFactor_sold'], errors='coerce').astype('Float64')
    # `string` (not object): the values are label strings from the same two
    # org tables `u` and `condition` draw on, and a declared StringDtype
    # round-trips through `to_parquet` without entering its object-column
    # coercion branch at all (GH #645).
    df['Unit_sold'] = df['Unit_sold'].astype('string')
    df['Condition_sold'] = df['Condition_sold'].astype('string')
    df['harvest_status'] = df['harvest_status'].astype('string')

    # u may be NaN (e.g. 2018-19 harvest side has no unit label); fill
    # with a sentinel so it can be an index level without null-index
    # failures, but ONLY where Quantity is present (a reported quantity
    # with no unit).  Where there's no quantity at all, leave the unit
    # sentinel too.
    df['u'] = df['u'].astype('object').where(df['u'].notna(), 'Unknown')
    # Belt-and-braces: `condition` was already sentinel-filled per condition
    # slot above, but a slot that yields no rows must not reintroduce NA.
    df['condition'] = df['condition'].astype('object').where(
        df['condition'].notna(), _CONDITION_UNKNOWN)

    keys = ['t', 'i', 'plot_id', 'j', 'u', 'condition', 'season']
    df = df.set_index(keys)
    # The old reducer ran only for a nonunique seven-level index. Preserve
    # its null-key exclusion on that branch, including otherwise unique
    # null keys in the same frame. A wholly unique old index keeps its null
    # records. v is joined later and is outside this existing boundary.
    if not df.index.is_unique:
        df = df.loc[~df.index.to_frame(index=False).isna().any(axis=1).to_numpy()]
    if df['_production_locator'].duplicated().any():
        raise ValueError(f'Uganda crop_production {t}: repeated physical source locator')
    observation = df['production_obs'].copy()

    def extended_index(values):
        codes, level = pd.factorize(pd.Index(values, name='production_obs'), sort=False)
        return pd.MultiIndex(levels=list(df.index.levels) + [level],
                             codes=list(df.index.codes) + [codes],
                             names=keys + ['production_obs'], verify_integrity=True)

    index = extended_index(observation)
    repeated = index.duplicated(keep=False)
    if repeated.any():
        rows = df['_production_row']
        if rows.loc[repeated].str.startswith('row:missing:').any():
            raise ValueError('Uganda crop_production repeated identity has no verified source')
        observation.iloc[np.flatnonzero(repeated)] += '/' + rows.iloc[np.flatnonzero(repeated)].array
        index = extended_index(observation)
    if not index.is_unique:
        raise ValueError(f'Uganda crop_production {t}: observation identity is not unique')
    df.index = index
    return df[cols]


# Per-wave column maps for crop_production_for_wave.
#
# UNIT vs CONDITION.  The rule that decides which column is which is the
# VALUE-LABEL vocabulary, never the variable label: the unit column's labels
# decode to Kg / Sack (100 kgs) / Bunch (Big) (the `harvest_units` scheme);
# the condition column's decode to Green/Fresh/Dry ... (`harvest_conditions`).
# Verified per wave against the Stata metadata (2026-07-21, GH #323/#637):
#
#   2009-10, 2010-11   a5aq6b = condition, a5aq6c = unit.  Agrees with the
#                      files' own variable labels ("Condition/State at
#                      Harvest" / "Unit of Harvest").  NEITHER column carries
#                      value labels in these two waves, so the mapping was
#                      confirmed from the code DISTRIBUTIONS instead: 6b's
#                      modes are 20/45/24 (the condition scheme's modes),
#                      6c's are 22/1/10 (Plastic Basin / Kg / Sack 100kg).
#   2011-12, 2015-16   a5aq6b = condition, a5aq6c = unit.  Variable labels
#                      and value labels agree.
#   2013-14 AGSEC5A    the VARIABLE labels really are swapped here — a5aq6b
#                      is titled "Unit of quantity" but carries the CONDITION
#                      value labels, and a5aq6c is titled "Condition/state"
#                      but carries the UNIT value labels.  This single file
#                      is the whole basis of the old "the WB .do's A5aq6b/
#                      A5aq6c rename is inverted" comment, which overstated
#                      the problem: 2013-14 AGSEC5B is labelled correctly.
#                      Either way the wiring below (6c = unit) is right.
#   2018-19 AGSEC5A    NO unit column at all (-> u='Unknown').  Re-tested by
#                      VALUE RANGE for GH #842, because the variable labels
#                      cannot arbitrate here: BOTH a5aq6b and a5aq6c are
#                      titled "6c. Condition / state", and both carry the
#                      20-code condition scheme — 20 distinct values each,
#                      range 11-99, 100% inside `harvest_conditions`, 0%
#                      matching a unit-only code, same modes (20/45/24/23).
#                      They differ on 158 of 7 144 rows; a5aq6b is used.
#                      The 6b UNIT question WAS asked (form p.13) and 6d
#                      "conversion factor into kg" is populated on 7 123 of
#                      7 153 rows, so the unit exists in the instrument and
#                      was lost in the extract — `asked-not-distributed`,
#                      not `not-asked`.  The factor is carried as KgFactor
#                      (below), which is why this cell is still usable.
#   2018-19 AGSEC5B    a5bq6b = unit, a5bq6c = condition, a5bq6d = kg factor.
#                      Wired for GH #842 (it was `unit: None`, which served
#                      u='Unknown' on all 7 041 rows).  The decisive evidence
#                      is 6d, not the label: the MEDIAN reported kg factor
#                      per a5bq6b code reproduces the weight embedded in that
#                      code's own label on nine distinct units —
#                        1 Kg -> 1     10 Sack (100 kgs) -> 100
#                        9 Sack (120 kgs) -> 120          12 Sack (50 kgs) -> 50
#                       20 Tin (Debe) (20 lts) -> 20      22 Plastic Basin (15 lts) -> 15
#                       37 Basket (20 kg) -> 20           38 Basket (10 kg) -> 10
#                       39 Basket (5 kg) -> 5
#                      — while a5bq6c matches a unit-only code on 0.0% of
#                      rows.  Note 5A and 5B disagree about which of 6b / 6c
#                      is the unit, and the questionnaire disagrees with BOTH
#                      files (form: 5A p.13 Unit=6b, 5B p.24 Unit=6c).  Only
#                      the values decide.  See _/CONTENTS.org.
#                      SLOT 2 (s5bq06{a,b,c,d}_2, 1 436 harvest records) is
#                      wired since GH #848; it uses WB names while slot 1
#                      in the SAME file uses the legacy ones -- do not
#                      assume one prefix per file.  It is a second
#                      CONDITION of the same plot-crop in season B (harvest
#                      dates June/July 2018 like slot 1), not a season slot
#                      as its variable label claims.  Vocabulary decides
#                      again: s5bq06b_2 is 100% in `harvest_units`, 69.4%
#                      unit-only; s5bq06c_2 100% in `harvest_conditions`,
#                      91.1% condition-only.
#   2019-20            WB names throughout: s5{a,b}q06b_{1,2} = unit,
#                      s5{a,b}q06c_{1,2} = condition, one pair per slot;
#                      both slots wired in both seasons (season B's slot 2
#                      since GH #848; s5bq06b_2 64.2% unit-only, s5bq06c_2
#                      84.8% condition-only).
#
# KG FACTOR (`kg_factor` -> the KgFactor column).  UNPS asks q6d, "Record the
# conversion factor into kg", beside every harvest record.  It is a
# SURVEY-REPORTED kilograms-per-unit rate, independent of the unit label, so
# it is the only kg basis available for 2018-19 season A (no unit column).
# GH #849 adds the twelve source bindings for 2010-11, 2011-12, 2013-14,
# 2015-16 and 2019-20 after GH #1198 preserves native observations. The three
# 2018-19 bindings are unchanged. 2009-10's q6d and 2005-06's Q3d
# (FARM_CROP_COLMAPS) were kept from the kg ladder until its screen refused a
# report more than 10x from the mass its unit's label states (rulings
# 2026-12-20 and 2026-12-21, GH #2129); that rule is GH #2216's, and both are
# `kg_factor` since it landed. Reports use
# the existing builder normalization and downstream screen. Earlier measured
# non-null / rows: 2009-10 10 137/15 403 + 9 756/15 273; 2010-11 10 934/13 873
# + 9 403/9 413; 2011-12 7 963/12 361 + 7 125/10 348; 2013-14 6 603/10 774 +
# 6 665/10 424; 2015-16 10 675/10 678 + 6 610/8 971; 2019-20 (s5{a,b}q06d_1)
# 6 977/8 429 + 7 366/9 356.  The factor does NOT let you reconstruct 5A's
# missing unit: 20 is consistent with Tin (Debe) (20 lts), Basket (20 kg) and
# "Others specify", 10 with Basket (10 kg) and Jerrican (10 lts), and the
# within-unit spread on 5B is wide (Sack (100 kgs): 688 rows at 100, 122 at
# 80, 117 at 120, 80 at 110).
#
# THE SALE HAS ITS OWN UNIT AND ITS OWN CONDITION (`unit_sold` /
# `condition_sold` -> the Unit_sold / Condition_sold columns; GH #824).
# UNPS question 7 is compound -- "how much of the harvest was SOLD, in what
# CONDITION and in what UNIT" -- so q7c is a second unit code and q7b a
# second condition code, asked ON THE SAME SOURCE ROW as the harvest q6a/
# q6b/q6c.  Uganda therefore needs no merge (contrast Malawi, whose sale
# lives in a separate module at household-crop grain and had to be joined
# onto the harvest row by `u`, commit 85947ff5): these are two more columns
# read off the row that is already there, and the grain does not move.
#
# WHICH COLUMN IS WHICH, decided the same way as 6b/6c -- by the VALUE-LABEL
# vocabulary and the VALUE RANGE, never by the variable label.  Measured
# 2026-09-09 against `harvest_units` (46 codes) and `harvest_conditions`
# (20 codes); the discriminating statistics are the unit-only share (35
# codes) and the condition-only share (9 codes):
#
#   wave/file       7b (condition)                7c (unit)
#   2009-10 5A/5B   98.0/98.3% in-cond, 56.8/58.8% cond-only   69.2/65.3% unit-only
#   2010-11 5A/5B   98.4/98.8% in-cond, 56.1/55.2% cond-only   78.3/70.1% unit-only
#   2011-12 5A/5B   NO 7b COLUMN                  79.5/78.0% unit-only
#   2013-14 5A/5B   100% in-cond, 62.5/64.8% cond-only         76.1/80.5% unit-only
#   2015-16 5A/5B   100% in-cond, 66.1/67.1% cond-only         82.2/85.2% unit-only
#   2018-19 5A/5B   100% in-cond, 60.6/58.4% cond-only         84.8/87.0% unit-only
#   2019-20 5A/5B   100% in-cond, 53.1/55.7% cond-only         84.3/84.6% unit-only
#
# 7b = condition and 7c = unit in EVERY wave and EVERY season.  Three
# consequences worth stating because each is a trap someone has already
# fallen into:
#
#   * 2013-14 AGSEC5A's variable-label SWAP is confined to the HARVEST pair.
#     6b is titled "Unit of quantity" but carries condition labels and 6c
#     the reverse; the SOLD pair in the same file is labelled correctly
#     (a5aq7b titled "Condition/state", 100% inside the condition scheme;
#     a5aq7c titled "unit", 76.1% unit-only).  Do not generalise the swap.
#   * 2018-19 AGSEC5A HAS A SOLD UNIT even though it has no harvest unit at
#     all (GH #842).  `s5aq07c_1` is titled "7c. Unit", carries the full
#     40-label `harvest_units` value-label set, is 84.8% unit-only and 0.0%
#     condition-only on 2 734 rows.  The condition-as-unit trap that
#     EPAR_UW_Uganda_UNPS_W7.do:520-523 falls into on the harvest side (it
#     assigns the condition column a5aq6c to `unit_code_harv`, and all 20
#     condition codes also occur as unit codes in EPAR's own conversion
#     table, so the merge succeeds on a condition code) does NOT recur here:
#     the questionnaire (p.14/17 for 5A, p.25 for 5B), the Stata variable
#     labels and the VALUES all three agree that 7b is the condition and 7c
#     the unit.  Take the column from the survey's own vocabulary anyway.
#   * 2011-12 ships NO 7b column in either file -- but the questionnaire
#     asks it (p.13 and p.21 both print "7a Qty | 7b Condition/State Code |
#     7c Unit Code"), so this is `asked-not-distributed`, not `not-asked`,
#     and the colmap says so with an explicit None.
#
# KNOWN DEFECT, measured and NOT repaired here: 2010-11 AGSEC5A's `a5aq7c`
# is CAPPED AT CODE 20.  Its 2 115 non-null values span 0-20 with 18
# distinct codes, against 3 662 non-null for the same file's 7b and 3 266 /
# 52 distinct for 2010-11 AGSEC5B's `a5bq7c` (range 0-500).  Among the
# 3 657 rows with a positive sold quantity, P(sold unit null | harvest unit
# code >= 21) = 0.973 versus P(null | harvest code < 21) = 0.026, and the
# codes missing entirely are exactly the common high ones -- 22 Plastic
# Basin (15 lts), 68 Bunch (Medium), 69, 67.  So `Unit_sold` is legitimately
# NA on most 2010-11 season-A sales, and its non-nullity is NOT random:
# a consumer must not read a null here as "sold in the harvest unit".
#
# THE SOLD KG FACTOR IS WIRED FOR 2015-16 ONLY (`kg_factor_sold` ->
# KgFactor_sold; ruling 2026-12-19, U12, GH #2146).  `a5?q7d` / `A5?Q7D`
# ("Record conversion factor into KG of quantity/unit sold") is a
# household-reported kg rate for the SOLD unit and is shipped by 2011-12
# onward; the ruling serves 2015-16's, raw.  In 2015-16 it equals Q6d on 96%
# of the records whose sold and harvest units agree (2,434 of 2,534 in 5A,
# 1,758 of 1,830 in 5B), so it is often the harvest factor copied; that is
# recorded, not repaired.  The other waves' Q7d stay unwired.
#
# ALSO UNWIRED, for the same reason the matching harvest slots are: 2019-20
# AGSEC5A's `_11` / `_21` "PART HARVEST" slots -- s5aq07{a,b,c}_{11,21},
# the sale block belonging to the questionnaire's separate
# partially-harvested repeat page.  CROP_COLMAPS reads neither, on the
# harvest side or the sold side, so the two sides stay consistent.  (The
# 2018-19 AGSEC5B `_2` sold slot, s5bq07{a,b,c}_2, used to be listed here;
# it is wired with its harvest slot since GH #848.)
#
# A NAMED column that is absent from the source now RAISES (`_require` ->
# CropColmapError) instead of silently falling back.  Write `None` to declare
# that a wave records no such column -- that is a survey fact and is auditable;
# a name that does not resolve is a config bug and used to be invisible.
#
# `intercrop.flag` is the CROPPING-SYSTEM question, in every wave -- GH #872.
# It used to point at the SEED-USE question ("did you use any seed/
# seedlings?", {1: Yes, 2: No}: `a4aq3` 2011-12, `a4aq16` 2013-14/2015-16,
# `s4aq16` 2018-19/2019-20), so a served `intercropped=True` meant "did NOT
# use seed" and agreed with the real crop stand on 48.5/48.8/52.5/51.8/52.5%
# of rows -- a coin flip.  The right column was in the SAME file all along:
#   2009-10, 2010-11     `a4aq7`   "Cropping system"  {1 Pure Stand, 2 Inter cropped}
#   2011-12 .. 2015-16   `a4aq8`   "What type of crop stand was on the plot?"
#   2018-19, 2019-20     `s4aq08`  same wording       {1 Pure Stand, 2 Mixed Stand}
# All seven take values in {1, 2, NA} only (measured; no 9/99/0 sentinel),
# so the `2 -> True` recode is exactly right for them.
#
# The flag is keyed (hh, parcel, plot) while AGSEC4A is plot-CROP grain, so
# duplicate crop rows on one plot are last-write-wins.  For the crop-stand
# question that is near-harmless -- it is genuinely a plot-level question and
# 0.00-0.31% of plots disagree across their crop rows (vs 10-12% for the
# seed-use column it replaces, which was crop-level and so had no business
# being read at plot grain either).
#
# ONE ROSTER PER VISIT.  AGSEC4A rosters visit A's plot-crops, AGSEC4B
# visit B's (which cropping season each visit covers depends on the wave:
# CROP_VISIT_REFERENCE, GH #2151), and each asks the crop stand separately --
# `a4bq7` (2009-10, 2010-11), `a4bq8` (2011-12..2015-16), `s4bq08` (2018-19,
# 2019-20), same labels and same id columns as their 4A twins, {1, 2, NA}
# only.  So every wave declares BOTH `intercrop` and `intercrop_B`, and visit
# B is read from `intercrop_B`.  It used to be read from 4A, which contradicts
# 4B on 23.3-31.2% of comparable rows; AGSEC4B also covers the AGSEC5B
# harvest rows at 86.6-99.95% against AGSEC4A's 54.8-88.1%.  A visit with no
# block serves NA; it never borrows the other visit's answer.
# Household-by-crop harvest modules, served at their own grain with
# ``plot_id = 'Farm-level'`` (ruling 2026-12-19, U13, GH #2152).  Kept apart
# from CROP_COLMAPS, whose every entry is a plot-grain 5A / 5B module with a
# crop roster.  2005-06 (UNHS) asks the harvest per household, crop line and
# season in AGSEC7A (second season of 2004, first visit) and 7B (first season
# of 2005, second visit): line number (Q1, `production_id` -> reported:<line>,
# unique within a household in both files), crop code (Q2b; Q2a is the written
# name), unit (Q3a), quantity (Q3b; "IF NONE, WRITE 0"), condition/state
# (Q3c), kg per ONE unit (Q3d; the factor equals the stated weight of a
# labelled container, e.g. Sack (100 kgs) median 100; served as KgFactor
# since GH #2216's stated-mass rule), quantity sold (Q4a) and
# its condition (Q4b), and the sale value (Q5, UShs).  The sale has no unit of
# its own on the form: Unit_sold is NA, and a sold-unit consumer falls back to
# `u`.  No harvest month, crop stand or status is asked.  The files carry no
# value labels; the codes are the manual's annexes (unit, Annex 7; crop,
# Annex 9; condition/state, Annex 10), which harmonize_crop, harvest_units
# and harvest_conditions follow.  Q6-Q12 (buyer, other dispositions, producer
# price) are not served (U16, #2108).
FARM_CROP_COLMAPS = {
    '2005-06': {
        s: {'farm_level': True, 'production_id': f'a7{x}q1', 'hhid': 'HHID',
            'parcel': None, 'plot': None, 'crop': f'a7{x}q2b',
            'conditions': [{'qty': f'a7{x}q3b', 'unit': f'a7{x}q3a',
                            'condition': f'a7{x}q3c', 'kg_factor': f'a7{x}q3d',
                            'qty_sold': f'a7{x}q4a', 'unit_sold': None,
                            'condition_sold': f'a7{x}q4b', 'value_sold': f'a7{x}q5',
                            'month': None}]}
        for s, x in (('A', 'a'), ('B', 'b'))},
}

CROP_COLMAPS = {
    '2009-10': {
        # `qty_sentinel: 99999` -- GH #861.  a5aq6a/a5bq6a use 99999 as a
        # missing-value sentinel for "no information reported on this
        # harvest row" (measured: 1400 rows season A, 1697 season B, none
        # of them in Quantity_sold, Value_sold or KgFactor).  Exact-value
        # strip only; see crop_production_for_wave's qty_sentinel handling.
        'A': {'production_id': None, 'hhid': 'HHID', 'parcel': 'a5aq1', 'plot': 'a5aq3', 'crop': 'a5aq5',
              'conditions': [{'qty': 'a5aq6a', 'unit': 'a5aq6c', 'condition': 'a5aq6b',
                              'qty_sold': 'a5aq7a', 'unit_sold': 'a5aq7c',
                              'condition_sold': 'a5aq7b', 'value_sold': 'a5aq8',
                              'month': None, 'qty_sentinel': 99999,
                              'kg_factor': 'a5aq6d'}]},
        'B': {'production_id': None, 'hhid': 'HHID', 'parcel': 'a5bq1', 'plot': 'a5bq3', 'crop': 'a5bq5',
              'conditions': [{'qty': 'a5bq6a', 'unit': 'a5bq6c', 'condition': 'a5bq6b',
                              'qty_sold': 'a5bq7a', 'unit_sold': 'a5bq7c',
                              'condition_sold': 'a5bq7b', 'value_sold': 'a5bq8',
                              'month': None, 'qty_sentinel': 99999,
                              'kg_factor': 'a5bq6d'}]},
        # 2009-10 AGSEC4A is the one wave with question-numbered id columns
        # (`a4aq2` Parcel ID, `a4aq4` Plot ID, `a4aq6` Crop Code) instead of
        # parcelID/plotID/cropID.  A comment here used to claim they were
        # "not in the form the join needs"; measured, they are -- 100.00% of
        # AGSEC5A and 74.45% of AGSEC5B rows hit an AGSEC4A key (5B is the
        # SECOND visit; AGSEC4A rosters the first, so the shortfall is a
        # survey fact, not a key mismatch).  GH #872.  (Both 2009-10 visits'
        # harvest labels say "first season"; the visits are the first and
        # second seasons of 2009, CROP_VISIT_REFERENCE, GH #2151.)
        'intercrop': {'hhid': 'HHID', 'parcel': 'a4aq2', 'plot': 'a4aq4',
                      'flag': 'a4aq7', 'crop': 'a4aq6'},
        # AGSEC4B, the second-visit roster: same question-numbered id
        # layout (`a4bq2`/`a4bq4`/`a4bq6`), same `Cropping system` question.
        'intercrop_B': {'hhid': 'HHID', 'parcel': 'a4bq2', 'plot': 'a4bq4',
                        'flag': 'a4bq7', 'crop': 'a4bq6'},
    },
    '2010-11': {
        # `month` -- GH #1987.  a5aq6f / a5bq6f, "In what month did the harvest
        # end?", value-labelled Jan..Dec (a month of the year, not the running
        # index 2015-16 uses).  Read as the other waves are: the existing 1-12
        # mask leaves the one recorded 20 (a5aq6f) unresolved.  A month alone
        # names no harvest year.  2009-10 records no harvest month (None above).
        'A': {'production_id': None, 'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid', 'crop': 'cropID',
              'conditions': [{'qty': 'a5aq6a', 'unit': 'a5aq6c', 'condition': 'a5aq6b',
                              'qty_sold': 'a5aq7a', 'unit_sold': 'a5aq7c',
                              'condition_sold': 'a5aq7b', 'value_sold': 'a5aq8',
                              'month': 'a5aq6f', 'kg_factor': 'a5aq6d'}]},
        'B': {'production_id': None, 'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid', 'crop': 'cropID',
              'conditions': [{'qty': 'a5bq6a', 'unit': 'a5bq6c', 'condition': 'a5bq6b',
                              'qty_sold': 'a5bq7a', 'unit_sold': 'a5bq7c',
                              'condition_sold': 'a5bq7b', 'value_sold': 'a5bq8',
                              'month': 'a5bq6f', 'kg_factor': 'a5bq6d'}]},
        # 2010-11 AGSEC4A ships ['HHID','prcid','pltid','cropID',
        # 'a4aq7'..'a4aq14'] and has NO `a4aq3` -- the seed-use column this
        # entry named until 2026-07 does not exist here, so the flag silently
        # resolved to nothing and `intercropped` was NaN on the whole wave.
        # It was set to None (a provable no-op) pending GH #872; now wired to
        # `a4aq7` "Cropping system" {1: Pure Stand, 2: Inter cropped}, the
        # question that was there all along.  This ADDS data to the wave.
        # Join coverage measured: 99.25% of AGSEC5A rows, 88.15% of AGSEC5B.
        'intercrop': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
                      'flag': 'a4aq7', 'crop': 'cropID'},
        'intercrop_B': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
                        'flag': 'a4bq7', 'crop': 'cropID'},
    },
    '2011-12': {
        'A': {'production_id': 'productionID', 'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
              'conditions': [{'qty': 'a5aq6a', 'unit': 'a5aq6c', 'condition': 'a5aq6b',
                              'qty_sold': 'a5aq7a', 'unit_sold': 'a5aq7c',
                              # 2011-12 ships NO 7b column in either file.  The
                              # SOLD condition WAS asked -- the questionnaire
                              # prints '7a Qty | 7b Condition/State Code |
                              # 7c Unit Code' on p.13 (5A) and p.21 (5B) -- so
                              # this is `asked-not-distributed`, declared with
                              # an explicit None rather than by omission.
                              'condition_sold': None,
                              'value_sold': 'a5aq8',
                              'month': 'a5aq6f', 'kg_factor': 'a5aq6d'}]},
        'B': {'production_id': 'production2ID', 'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
              'conditions': [{'qty': 'a5bq6a', 'unit': 'a5bq6c', 'condition': 'a5bq6b',
                              'qty_sold': 'a5bq7a', 'unit_sold': 'a5bq7c',
                              # 2011-12 ships NO 7b column in either file.  The
                              # SOLD condition WAS asked -- the questionnaire
                              # prints '7a Qty | 7b Condition/State Code |
                              # 7c Unit Code' on p.13 (5A) and p.21 (5B) -- so
                              # this is `asked-not-distributed`, declared with
                              # an explicit None rather than by omission.
                              'condition_sold': None,
                              'value_sold': 'a5bq8',
                              'month': 'a5bq6f', 'kg_factor': 'a5bq6d'}]},
        'intercrop': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                      'flag': 'a4aq8', 'crop': 'cropID'},
        'intercrop_B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                        'flag': 'a4bq8', 'crop': 'cropID'},
    },
    '2013-14': {
        # `year` -- GH #2230.  a5aq6f_1 / a5bq6f_1, "In what year did the
        # harvest end?" (2013-14 and 2015-16), beside the month a5?q6f.  The
        # START year (a5?q6e_1) is not served.  2009-10 to 2011-12 record no
        # harvest year, so harvest_year is NA there.
        'A': {'production_id': 'Production_ID', 'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
              'conditions': [{'qty': 'a5aq6a', 'unit': 'a5aq6c', 'condition': 'a5aq6b',
                              'qty_sold': 'a5aq7a', 'unit_sold': 'a5aq7c',
                              'condition_sold': 'a5aq7b',
                              'value_sold': 'a5aq8',
                              'month': 'a5aq6f', 'year': 'a5aq6f_1', 'kg_factor': 'a5aq6d'}]},
        'B': {'production_id': 'Production2_ID', 'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
              'conditions': [{'qty': 'a5bq6a', 'unit': 'a5bq6c', 'condition': 'a5bq6b',
                              'qty_sold': 'a5bq7a', 'unit_sold': 'a5bq7c',
                              'condition_sold': 'a5bq7b',
                              'value_sold': 'a5bq8',
                              'month': 'a5bq6f', 'year': 'a5bq6f_1', 'kg_factor': 'a5bq6d'}]},
        'intercrop': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                      'flag': 'a4aq8', 'crop': 'cropID'},
        'intercrop_B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                        'flag': 'a4bq8', 'crop': 'cropID'},
    },
    '2015-16': {
        # kg_factor_sold: Q7d, 2015-16 only (U12, GH #2146); 5A spells it
        # in capitals.  `month` here is a running index (1 = January 2014,
        # GH #1955) masked to 1-12; `year` (a5?q6f_1) is the recorded end
        # year, served on its own (GH #2230).
        'A': {'production_id': 'Production_ID', 'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
              'conditions': [{'qty': 'a5aq6a', 'unit': 'a5aq6c', 'condition': 'a5aq6b',
                              'qty_sold': 'a5aq7a', 'unit_sold': 'a5aq7c',
                              'condition_sold': 'a5aq7b',
                              'value_sold': 'a5aq8',
                              'month': 'a5aq6f', 'year': 'a5aq6f_1', 'kg_factor': 'a5aq6d',
                              'kg_factor_sold': 'A5AQ7D'}]},
        'B': {'production_id': 'Production2_ID', 'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
              'conditions': [{'qty': 'a5bq6a', 'unit': 'a5bq6c', 'condition': 'a5bq6b',
                              'qty_sold': 'a5bq7a', 'unit_sold': 'a5bq7c',
                              'condition_sold': 'a5bq7b',
                              'value_sold': 'a5bq8',
                              'month': 'a5bq6f', 'year': 'a5bq6f_1', 'kg_factor': 'a5bq6d',
                              'kg_factor_sold': 'a5bq7d'}]},
        'intercrop': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                      'flag': 'a4aq8', 'crop': 'cropID'},
        'intercrop_B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                        'flag': 'a4bq8', 'crop': 'cropID'},
    },
    '2018-19': {
        # `year` -- GH #2230.  The end year of each condition slot,
        # s5?q06f_1_<slot> ("6f_1. In what year did the harvest end? (YY)";
        # 2019-20 "6f1. Year harvest ended (..., condition<slot>)"), beside
        # the slot's month s5?q06f_<slot>.  The 2019-20 5A part-harvest
        # dates (s5aq06f_11 / _21) belong to no wired slot and are not read.
        'A': {'production_id': None, 'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
              'conditions': [{'production_slot': 1, 'qty': 's5aq06a_1', 'unit': None, 'condition': 'a5aq6b',
                              'qty_sold': 's5aq07a_1', 'unit_sold': 's5aq07c_1',
                              'condition_sold': 's5aq07b_1',
                              'value_sold': 's5aq08_1',
                              'month': 's5aq06f_1', 'year': 's5aq06f_1_1', 'kg_factor': 'a5aq6d'}]},
        'B': {'production_id': None, 'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
              'conditions': [
                  # Slot 1: LEGACY a5bq6{b,c,d} names for unit / condition /
                  # kg factor beside WB s5bq0?_1 names for everything else.
                  {'production_slot': 1, 'qty': 's5bq06a_1', 'unit': 'a5bq6b', 'condition': 'a5bq6c',
                   'qty_sold': 's5bq07a_1', 'unit_sold': 's5bq07c_1',
                   'condition_sold': 's5bq07b_1',
                   'value_sold': 's5bq08_1',
                   'month': 's5bq06f_1', 'year': 's5bq06f_1_1', 'kg_factor': 'a5bq6d'},
                  # Slot 2 (GH #848): the SAME plot-crop harvested in a
                  # SECOND CONDITION within season B -- NOT a season slot,
                  # although s5bq06a_2 is variable-labelled "during the
                  # second season of 2017": its harvest-end dates are
                  # June/July 2018 on 1 423 of 1 435 rows, the same window
                  # as slot 1, whereas AGSEC5A (the real 2017 second
                  # season) ends Nov/Dec 2017.  All-WB names.  Unit vs
                  # condition by value-label vocabulary: s5bq06b_2 is 100%
                  # inside `harvest_units` (69.4% unit-only, 0% cond-only,
                  # decodes Kg / Sack (100 kgs) / Plastic Basin); s5bq06c_2
                  # is 100% inside `harvest_conditions` (91.1% cond-only,
                  # modal 45 "Dry - grain" vs slot 1's modal 20).
                  {'production_slot': 2, 'qty': 's5bq06a_2', 'unit': 's5bq06b_2', 'condition': 's5bq06c_2',
                   'qty_sold': 's5bq07a_2', 'unit_sold': 's5bq07c_2',
                   'condition_sold': 's5bq07b_2',
                   'value_sold': 's5bq08_2',
                   'month': 's5bq06f_2', 'year': 's5bq06f_1_2', 'kg_factor': 's5bq06d_2'},
              ]},
        'intercrop': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                      'flag': 's4aq08', 'crop': 'cropID'},
        'intercrop_B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                        'flag': 's4bq08', 'crop': 'cropID'},
    },
    '2019-20': {
        'A': {'production_id': None, 'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
              'conditions': [
                  {'production_slot': 1, 'qty': 's5aq06a_1', 'unit': 's5aq06b_1', 'condition': 's5aq06c_1',
                   'qty_sold': 's5aq07a_1', 'unit_sold': 's5aq07c_1',
                   'condition_sold': 's5aq07b_1', 'value_sold': 's5aq08_1',
                   'month': 's5aq06f_1', 'year': 's5aq06f_1_1', 'kg_factor': 's5aq06d_1'},
                  {'production_slot': 2, 'qty': 's5aq06a_2', 'unit': 's5aq06b_2', 'condition': 's5aq06c_2',
                   'qty_sold': 's5aq07a_2', 'unit_sold': 's5aq07c_2',
                   'condition_sold': 's5aq07b_2', 'value_sold': 's5aq08_2',
                   'month': 's5aq06f_2', 'year': 's5aq06f_1_2', 'kg_factor': 's5aq06d_2'},
              ]},
        'B': {'production_id': None, 'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
              'conditions': [
                  {'production_slot': 1, 'qty': 's5bq06a_1', 'unit': 's5bq06b_1', 'condition': 's5bq06c_1',
                   'qty_sold': 's5bq07a_1', 'unit_sold': 's5bq07c_1',
                   'condition_sold': 's5bq07b_1', 'value_sold': 's5bq08_1',
                   'month': 's5bq06f_1', 'year': 's5bq06f_1_1', 'kg_factor': 's5bq06d_1'},
                  # Slot 2 (GH #848), labelled "(2019, condition2)" in the
                  # file: the same shape as season A's slot 2 above.
                  # GH #849 carries each slot's own q6d report, before
                  # any explicit per-observation kg conversion/aggregation.
                  {'production_slot': 2, 'qty': 's5bq06a_2', 'unit': 's5bq06b_2', 'condition': 's5bq06c_2',
                   'qty_sold': 's5bq07a_2', 'unit_sold': 's5bq07c_2',
                   'condition_sold': 's5bq07b_2', 'value_sold': 's5bq08_2',
                   'month': 's5bq06f_2', 'year': 's5bq06f_1_2', 'kg_factor': 's5bq06d_2'},
              ]},
        'intercrop': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                      'flag': 's4aq08', 'crop': 'cropID'},
        'intercrop_B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                        'flag': 's4bq08', 'crop': 'cropID'},
    },
}


# ---------------------------------------------------------------------------
# crop_disposition  (GH #2108; design SkunkWorks/crop_disposition.org)
# ---------------------------------------------------------------------------

def _uses(stem, stored, *, feed='14b'):
    """``{use: question stem}`` of one AGSEC5 file, every use the UNPS form asks."""
    return {'given': f'{stem}12', 'consumed': f'{stem}13',
            'processed_for_sale': f'{stem}14a', 'animal_feed': f'{stem}{feed}',
            'seed': f'{stem}15', 'lost': f'{stem}16', 'stored': f'{stem}{stored}'}


#: The uses of the harvest, by wave and visit: ``uses`` maps each shipped use to its
#: question, ``sold`` names question 7.  A wave with condition slots (CROP_COLMAPS
#: ``production_slot``) spells the column ``<question>_<slot>``.  ``lost`` (Q16) is a
#: percentage.  The amount in store is Q22 in 2009-10 and 2010-11 (Q21 there is the
#: PURPOSE of storing) and Q21 from 2011-12 (Q22 there is why nothing was harvested).
#: 2018-19's first-visit file ships Q12 only, although its form asks them all.
#: ``coded``: an answer that is no amount.  99999 in the 2010-11 first-visit seed
#: question (28 records) is UNEXPLAINED: that file's form does not define it, the
#: second visit's prints "IF NO HARVEST & NO LOSS WRITE 99999" beside the harvest.
CROP_USES = {
    '2009-10': {'A': {'sold': 'a5aq7', 'uses': _uses('a5aq', 22)},
                'B': {'sold': 'a5bq7', 'uses': _uses('a5bq', 22)}},
    '2010-11': {'A': {'sold': 'a5aq7', 'uses': _uses('a5aq', 22), 'coded': {'seed': 99999}},
                'B': {'sold': 'a5bq7', 'uses': _uses('a5bq', 22)}},
    '2011-12': {'A': {'sold': 'a5aq7', 'uses': _uses('a5aq', 21, feed='114b')},
                'B': {'sold': 'a5bq7', 'uses': _uses('a5bq', 21)}},
    '2013-14': {'A': {'sold': 'a5aq7', 'uses': _uses('a5aq', 21)},
                'B': {'sold': 'a5bq7', 'uses': _uses('a5bq', 21)}},
    '2015-16': {'A': {'sold': 'a5aq7', 'uses': _uses('a5aq', 21, feed='114b')},
                'B': {'sold': 'a5bq7', 'uses': _uses('a5bq', 21, feed='114b')}},
    '2018-19': {'A': {'sold': 's5aq07', 'uses': {'given': 's5aq12'}},
                'B': {'sold': 's5bq07', 'uses': _uses('s5bq', 21)}},
    '2019-20': {'A': {'sold': 's5aq07', 'uses': _uses('s5aq', 21)},
                'B': {'sold': 's5bq07', 'uses': _uses('s5bq', 21)}},
}

#: Waves whose interviewer manual tells the enumerator to count under Q12 what the
#: household still expects to give.  No manual is held for the other four; the
#: catalogue has 2009-10's (entry 1001), which reads the same way, so that wave could
#: be added here.
_GIVEN_MAY_BE_PLANNED = ('2010-11', '2011-12', '2019-20')
_NO_MANUAL = ('2009-10', '2013-14', '2015-16', '2018-19')

_DISPOSITION_INDEX = ['t', 'i', 'plot_id', 'j', 'season', 'production_obs', 'use']


def _use_timing(t, use):
    """``use_timing`` (crop_disposition_uses.USE_TIMINGS) of one use in one wave."""
    if use != 'given':
        return 'realised'
    if t in _GIVEN_MAY_BE_PLANNED:
        return 'realised-or-planned'
    if t in _NO_MANUAL:
        return pd.NA
    raise CropColmapError(f'crop_disposition: no use_timing decided for {t!r}')


def crop_disposition_for_wave(t, df5a, df5b, colmap, uses, *, source_refs, labelled=None):
    """What was done with each AGSEC5 harvest record (GH #2108; rulings 2026-12-21).

    One row per harvest record and use the file ships, for every record that answers
    a use.  ``i``, ``plot_id``, ``j``, ``season``, ``production_obs`` and the sale are
    decoded by crop_production's own functions, so a record links to the
    crop_production row with the same keys.  Three classes do not link: a record whose
    harvest and sale are all blank (crop_production has no row for it), a record with
    no crop the crop table knows (``unknown_crop``), and records that repeat the index
    here because it has no ``u`` / ``condition`` level.  The last take
    crop_production's own suffix, ``/row:<file row>``, for a repeated identity.

    The form gives the uses no unit: an answered use takes the harvest record's unit
    and condition (``u_source = 'harvest-record'``), NA where the harvest has none.
    ``sold`` keeps the sale's own (``recorded``).  ``lost`` is ``Percent`` only, as
    recorded.  Blank and 0 stay apart.

    ``labelled``: the two files read with value labels, for ``u_native`` /
    ``condition_native``; without them the codes are served.
    """
    import lsms_library.crop_disposition as _cd

    crop_map, unit_map = _crop_label_map(), _harvest_unit_map()
    condition_map = _harvest_condition_map()
    blocks = []
    for season, df5 in (('A', df5a), ('B', df5b)):
        cm, spec = colmap.get(season), uses.get(season)
        if df5 is None or len(df5) == 0 or cm is None:
            continue
        df5 = df5.reset_index(drop=True)
        lab = (labelled or {}).get(season)
        lab = df5 if lab is None else lab.reset_index(drop=True)
        if len(lab) != len(df5):
            raise CropColmapError(f'crop_disposition [{t}][{season}]: the labelled and '
                                  f'coded reads differ in length')
        w = f"{t!r}][{season!r}"
        hh, _, _, plot_id, j = _harvest_record_keys(df5, cm, t, w, crop_map)

        def native(name):
            return None if not name else _cd.native_units(lab[name], df5[name])

        for n, cond in enumerate(cm['conditions']):
            ws = f"{w}]['conditions'][{n}"
            token, row, _ = _production_observations(
                df5, cm, cond, source_refs.get(season), n + 1, w)
            ans = _harvest_answers(df5, cond, ws, unit_map, condition_map)
            slot = cond.get('production_slot')
            u_native, c_native = native(cond.get('unit')), native(cond.get('condition'))
            rows = [_cd.UseAnswers(
                use='sold', source_variable=spec['sold'], quantity=ans['qty_sold'],
                unit=ans['unit_sold'], unit_native=native(cond.get('unit_sold')),
                condition=ans['condition_sold'],
                condition_native=native(cond.get('condition_sold')),
                value=ans['value_sold'])]
            for use, stem in spec['uses'].items():
                name = stem if slot is None else f'{stem}_{slot}'
                amount = pd.to_numeric(_require(df5, name, ws, f'use {use}'), errors='coerce')
                if use == 'lost':
                    rows.append(_cd.UseAnswers(use=use, source_variable=stem,
                                               quantity=None, percent=amount))
                    continue
                code = (spec.get('coded') or {}).get(use)
                coded = None if code is None else amount.eq(code)
                blank = amount.isna().to_numpy()

                def of_harvest(values):
                    return (None if values is None else
                            pd.Series(np.asarray(values, dtype=object)).mask(blank, pd.NA))

                rows.append(_cd.UseAnswers(
                    use=use, source_variable=stem,
                    quantity=amount if coded is None else amount.mask(coded),
                    coded=coded, unit=of_harvest(ans['u']), unit_native=of_harvest(u_native),
                    condition=of_harvest(ans['condition']),
                    condition_native=of_harvest(c_native), unit_source='harvest-record'))
            keys = pd.DataFrame({
                't': t, 'i': hh.to_numpy(), 'plot_id': plot_id.to_numpy(),
                'j': j.astype('object').where(j.notna(), 'unknown_crop').to_numpy(),
                'season': season, 'production_obs': token.to_numpy(dtype=object)})
            blocks.append((keys, row.to_numpy(dtype=object), rows))

    # A record is answered where any use is.  Among those, a repeated identity takes
    # its file row, in both of its members (crop_production's rule).
    answered = [~np.logical_and.reduce(
        [_cd.use_rows(keys, a)['Response'].eq(_cd.BLANK).to_numpy() for a in rows])
        for keys, _, rows in blocks]
    every = pd.concat([k.assign(_row=r)[a] for (k, r, _), a in zip(blocks, answered)],
                      keys=range(len(blocks)))
    if every[['i', 'plot_id', 'season', 'production_obs']].isna().any(axis=None):
        raise ValueError(f'Uganda crop_disposition {t}: an answering record has no key')
    repeated = every.duplicated(_DISPOSITION_INDEX[:-1], keep=False)
    if every.loc[repeated, '_row'].str.startswith('row:missing:').any():
        raise ValueError('Uganda crop_disposition repeated identity has no verified source')
    pieces = []
    for b, (keys, row, rows) in enumerate(blocks):
        at = np.array([k for c, k in every.index[repeated.to_numpy()] if c == b], dtype=int)
        if len(at):
            keys.loc[at, 'production_obs'] = [
                f'{obs}/{where}' for obs, where in zip(keys.loc[at, 'production_obs'], row[at])]
        pieces.append(_cd.assemble(keys, rows, _DISPOSITION_INDEX))
    # No use is asked in grams, and nothing here is constructed.
    df = pd.concat(pieces).drop(columns=['Quantity_g', 'Derivation'])
    if not df.index.is_unique:
        raise ValueError(f'Uganda crop_disposition {t}: observation identity is not unique')
    df['percent_of'] = pd.array(np.where(df['Percent'].notna(), 'production', None),
                                dtype='string')
    use = df.index.get_level_values('use')
    df['use_timing'] = pd.array(use.map({x: _use_timing(t, x) for x in set(use)}),
                                dtype='string')
    return df


def _agsec5_paths(t):
    """``{visit: path}`` of the wave's two harvest files."""
    from lsms_library.paths import countries_root
    data = countries_root() / 'Uganda' / t / 'Data'
    if t == '2019-20':
        return {'A': data / 'Agric' / 'agsec5a.dta', 'B': data / 'Agric' / 'agsec5b.dta'}
    return {'A': data / 'AGSEC5A.dta', 'B': data / 'AGSEC5B.dta'}


def crop_disposition(df):
    """df_edit hook of every wave's ``crop_disposition`` block: the block names the two
    files so that the wave hash covers them; they are read here, coded and labelled."""
    from lsms_library.local_tools import source_fingerprint
    t = df.index.get_level_values('t') if 't' in df.index.names else df['t']
    waves = sorted(set(pd.Series(t).astype(str)))
    if len(waves) != 1:
        raise ValueError(f'Uganda crop_disposition: one wave per frame, got {waves}')
    t = waves[0]
    paths = _agsec5_paths(t)
    num = {s: get_dataframe(str(p), convert_categoricals=False) for s, p in paths.items()}
    labelled = {s: get_dataframe(str(p), convert_categoricals=True) for s, p in paths.items()}
    if t == '2015-16':
        num['A'], num['B'] = restore_sale_value_2015_16(num['A'], num['B'])
    return crop_disposition_for_wave(
        t, num['A'], num['B'], CROP_COLMAPS[t], CROP_USES[t], labelled=labelled,
        source_refs={s: source_fingerprint(p) for s, p in paths.items()})


# ---------------------------------------------------------------------------
# plantings  (GH #2293 -- the plot-crop roster: planted area and crop share)
# ---------------------------------------------------------------------------
#
# One row per line of the plot-crop roster, AGSEC4A (visit A) and AGSEC4B
# (visit B), harvested or not.  The area is the planted area of the whole PLOT,
# asked in acres and served in hectares, as plot_features.Area; it is repeated on
# every crop of the plot ("answer should not vary across crops on the same
# plot").  Then the plot's stand, and the crop's percent of the plot.  Apart
# from the unit of the area all three are served as recorded: nothing is
# renormalised or filled.  `season` is the visit (CROP_VISIT_REFERENCE).
PLANTING_COLMAPS = {
    wave: {'A': dict(hhid='hhid', parcel='parcelID', plot='pltid', crop='cropID',
                     area='s4aq07', stand='s4aq08', share='s4aq09'),
           'B': dict(hhid='hhid', parcel='parcelID', plot='pltid', crop='cropID',
                     area='s4bq07', stand='s4bq08', share='s4bq09')}
    for wave in ('2018-19', '2019-20')}
PLANTING_COLMAPS.update({
    wave: {visit: dict(hhid='HHID', parcel='parcelID', plot='plotID', crop='cropID',
                       area=f'a4{v}q7', stand=f'a4{v}q8', share=f'a4{v}q9')
           for visit, v in (('A', 'a'), ('B', 'b'))}
    for wave in ('2011-12', '2013-14', '2015-16')})
#: `text` is the crop as written, for _PLANTING_LAND_USE_TEXTS.  The other rounds
#: have no such column, or write no land use on a line without a crop.
for _v, _text in (('A', 'Crop_Other1'), ('B', 'Crop_Other2')):
    PLANTING_COLMAPS['2011-12'][_v]['text'] = _text
    for _wave in ('2013-14', '2015-16'):
        PLANTING_COLMAPS[_wave][_v]['text'] = 'cropID_other'
PLANTING_COLMAPS['2009-10'] = {
    visit: dict(hhid='HHID', parcel=f'a4{v}q2', plot=f'a4{v}q4', crop=f'a4{v}q6',
                area=f'a4{v}q8', stand=f'a4{v}q7', share=f'a4{v}q9')
    for visit, v in (('A', 'a'), ('B', 'b'))}
#: Visit B asks for both GPS and farmer areas. Keep the estimate in the
#: same column as other visits and the independent reading alongside it.
PLANTING_COLMAPS['2005-06'] = {
    visit: dict(hhid='HHID', parcel=f'a4{v}q1', plot=f'a4{v}q2', crop=f'a4{v}q5b',
                area=area, stand=f'a4{v}q4', share=f'a4{v}q6', text=f'a4{v}q5a')
    for visit, v, area in (('A', 'a', 'a4aq3'), ('B', 'b', 'a4bq3b'))}
PLANTING_COLMAPS['2005-06']['B']['area_gps'] = 'a4bq3a'
PLANTING_COLMAPS['2010-11'] = {
    visit: dict(hhid='HHID', parcel='prcid', plot='pltid', crop='cropID',
                area=f'a4{v}q8', stand=f'a4{v}q7', share=f'a4{v}q9')
    for visit, v in (('A', 'a'), ('B', 'b'))}

#: Codes of the crop list that name a use of land and not a crop: natural and
#: improved pasture, fallow, bush, natural forest.  2005-06, 2009-10 and
#: 2010-11 list them.  Plantation trees (960) and other forest trees (990) stay.
_PLANTING_LAND_USE = (910, 920, 930, 940, 950)
#: The same written out on a line that has no code of a crop.  These are values
#: found in the files, compared whole.  "forest" (2015-16, two lines) is not
#: among them: it can mean planted trees, which the table keeps (960, 990), and
#: one of the two has a harvest that was sold.
_PLANTING_LAND_USE_TEXTS = ('fallow', 'under fallow', 'grass', 'pasture', 'grazing land')
_PLANTING_OTHER_CROP = 890
#: The rosters that hold codes their crop list does not have.
_PLANTING_UNLISTED_CODES = {('2005-06', 'A'), ('2005-06', 'B'), ('2009-10', 'B')}

#: "What type of crop stand was on the plot?"
_PLANTING_STAND = {1: False, 2: True}


def _planting_lines(t, season, df, cm):
    """Read a roster's keys, crop code and planting answers as recorded."""
    column = {k: _require(df, name, f'plantings {t}/{season}', k) for k, name in cm.items()}
    hh = _format_agsec_hhid(column['hhid'], t)
    parcel, plot = (column[k].apply(format_id) for k in ('parcel', 'plot'))
    return pd.DataFrame({
        'i': hh, 'plot_id': _plot_key(hh, parcel, plot), 'code': _to_int_code(column['crop']),
        **{k: pd.to_numeric(column[k], errors='coerce') for k in ('area', 'stand', 'share')},
        # Keep the stored precision through the acre conversion (#2575, ledger §2).
        'area_gps': pd.Series(column.get('area_gps', pd.NA), index=hh.index, dtype='Float64'),
        'text': (column['text'].astype('string').str.strip().str.lower()
                 if 'text' in column else pd.NA)})


def planting_lines_left_out(t, season, lines):
    """The lines ``plantings`` does not serve: ``{derivation name: mask}``.

    ``empty-lines-left-out``: no area, stand or share, and no crop; in
    ``_PLANTING_UNLISTED_CODES`` a code outside the crop list names no crop either.
    ``land-use-lines-left-out``: ``_PLANTING_LAND_USE``, or one of
    ``_PLANTING_LAND_USE_TEXTS`` where the code is missing, not in the list, 0 or
    "Other Crop".
    """
    known = lines['code'].isin(list(_crop_label_map()))
    crop = lines['code'].notna()
    if (t, season) in _PLANTING_UNLISTED_CODES:
        crop = known
    return {'empty-lines-left-out':
                ~crop & lines[['area', 'area_gps', 'stand', 'share']].isna().all(axis=1),
            'land-use-lines-left-out': lines['code'].isin(_PLANTING_LAND_USE) | (
                (~known | lines['code'].isin((0, _PLANTING_OTHER_CROP)))
                & lines['text'].isin(_PLANTING_LAND_USE_TEXTS))}


def plantings_for_wave(t, rosters, colmap, source_refs=None):
    """Build ``plantings`` for one wave.

    ``rosters`` and ``colmap`` are keyed by visit, ``'A'`` / ``'B'``: the raw
    AGSEC4A / AGSEC4B frames, read with ``convert_categoricals=False``, and
    ``PLANTING_COLMAPS[t]``.  ``planting_obs`` holds the crop code, because
    two codes can share one crop label on a plot (Coffee).

    Without ``source_refs`` a line that cannot be keyed, or a repeated line,
    stops the build.  The rounds that have such lines pass ``{visit:
    source_fingerprint(file)}``.  A line without a parcel or plot is then on
    ``unknown_plot``, as in ``crop_production``.  One without a crop, or with
    code 0, is ``unknown_crop``, as in ``crop_disposition``.  A repeated
    identity takes its file row, in each of its members.  A missing household
    or a code outside its list always stops the build, except the crop codes of
    ``_PLANTING_UNLISTED_CODES``, which are ``unknown_crop``; messages give counts only.
    """
    crop_map = _crop_label_map()
    pieces = []
    for season, cm in colmap.items():
        lines = _planting_lines(t, season, rosters[season].reset_index(drop=True), cm)
        ref = (source_refs or {}).get(season)
        row = 'row:' + str(ref) + ':' + pd.Series(range(len(lines)), dtype='string')
        left_out = np.logical_or.reduce(list(
            planting_lines_left_out(t, season, lines).values()))
        lines, row = lines[~left_out], row[~left_out]
        code = lines['code']
        j = code.map(lambda c: crop_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
        no_crop = code.isna() | code.eq(0).fillna(False)
        if (t, season) in _PLANTING_UNLISTED_CODES:
            no_crop = j.isna()
        bad = {'an unknown crop stand code':
                   lines['stand'].notna() & ~lines['stand'].isin(list(_PLANTING_STAND))}
        if ref is None:
            bad['a missing household, parcel or plot'] = (
                lines['i'].isna() | lines['plot_id'].eq('unknown_plot'))
            bad['a missing or unknown crop code'] = j.isna()
        else:
            bad['a missing household'] = lines['i'].isna()
            bad['an unknown crop code'] = j.isna() & ~no_crop
        for what, flag in bad.items():
            if flag.any():
                raise ValueError(f'Uganda plantings {t}/{season}: {int(flag.sum())} '
                                 f'line(s) with {what}')
        pieces.append(pd.DataFrame({
            't': t, 'i': lines['i'], 'plot_id': lines['plot_id'],
            'j': j.astype('object').where(~no_crop, 'unknown_crop'), 'season': season,
            'planting_obs': ('reported:crop_code:' + code.astype('string')).fillna(
                'missing-id:' + row),
            'PlotAreaPlanted': (lines['area'] * HECTARES_PER_ACRE).astype('Float64'),
            'AreaUnit': pd.Series('acres', index=lines.index, dtype='string'),
            'intercropped': lines['stand'].map(_PLANTING_STAND).astype('boolean'),
            'percent_planted': lines['share'].astype('Float64'),
            'PlotAreaPlantedGPS': lines['area_gps'] * HECTARES_PER_ACRE,
            '_row': row}))
    out = pd.concat(pieces, ignore_index=True)
    index = ['t', 'i', 'plot_id', 'j', 'season', 'planting_obs']
    repeated = out.duplicated(index, keep=False)
    if repeated.any():
        refs = [(source_refs or {}).get(s) for s in out.loc[repeated, 'season'].unique()]
        if any(r is None or r.startswith('missing:') for r in refs):
            raise ValueError(f'Uganda plantings {t}: {int(out.duplicated(index).sum())} '
                             'repeated roster line(s)')
        out.loc[repeated, 'planting_obs'] += '/' + out.loc[repeated, '_row']
    return out.drop(columns='_row').set_index(index)


def _planting_lines_not_served(wave, name):
    """The AGSEC4A / 4B lines left out as *name*, every column as filed, at ``(t, i)``."""
    frames = []
    for w in ([wave] if wave is not None else list(PLANTING_COLMAPS)):
        if w not in PLANTING_COLMAPS:
            raise ValueError(f'Uganda plantings is built for {sorted(PLANTING_COLMAPS)}, not {w!r}')
        for (season, cm), path in zip(PLANTING_COLMAPS[w].items(), _seed_roster_paths(w)):
            raw = get_dataframe(str(path), convert_categoricals=False).reset_index(drop=True)
            lines = _planting_lines(w, season, raw, cm)
            out = planting_lines_left_out(w, season, lines)[name]
            frames.append(raw[out].assign(t=w, i=lines.loc[out, 'i'], season=season,
                                          source=path.name))
    return pd.concat([f for f in frames if len(f)] or frames[:1]).set_index(['t', 'i'])


def inputs_plantings_empty(wave=None):
    """The roster lines with no crop and no answer, which ``plantings`` leaves out."""
    return _planting_lines_not_served(wave, 'empty-lines-left-out')


def inputs_plantings_land_use(wave=None):
    """The roster lines of pasture, fallow, bush and natural forest, left out."""
    return _planting_lines_not_served(wave, 'land-use-lines-left-out')


# ---------------------------------------------------------------------------
# plot_inputs  (GAP 2 — item-level agricultural inputs)
# ---------------------------------------------------------------------------
#
# One row per REPORTED input applied to a plot, grain (t, i, plot_id, input,
# j, season, input_obs).  ``season`` is the VISIT (CROP_VISIT_REFERENCE,
# GH #2151).  Source: AGSEC3A (visit-A plot-input module) + AGSEC3B (visit B)
# for the fertilizer / pesticide blocks, and the plot-crop rosters AGSEC4A
# (visit A) and AGSEC4B (visit B, GH #1988) for the seed block.  ``plot_id``
# mirrors the crop_production / WB harmonised plot_id = hhid-parcel-plot, so
# a plot_inputs row joins crop_production on (t, i, plot_id) and
# plot_features on the parcel component.
#
# The UNPS plot-input module records four input *blocks* per plot, each a
# fixed column group:
#   organic fertilizer   used / qty / purchased? / purchased-qty / purch-value
#   inorganic fertilizer used / type / qty / purchased? / purch-qty / value
#   pesticide/herbicide  used / type / unit / qty / purchased? / purch-qty / value
# and the seed block (AGSEC4A / AGSEC4B, plot-crop grain):
#   seed                 qty / unit (2011-12 on) / seed-type(Trad/Improved) /
#                        improved-type / purchased? (Q10, every wave; read for
#                        visit A from 2011-12 on since GH #1989) /
#                        purchase-value
#
# ``input`` carries the FINEST identity the source records, via the
# harmonize_input table (Code | Preferred Label).  Fertilizer/pesticide
# sub-types live in distinct Code ranges so one table disambiguates:
#   10           Seed
#   20           Organic Fertilizer
#   30 / 31..34  Inorganic Fertilizer  (Nitrate/Phosphate/Potash/Mixed)
#   40 / 41..49  Pesticide             (Insecticide/Fungicide/...)
# Reported attribute columns: Quantity + native unit ``u``, Purchased (bool),
# Quantity_purchased, Improved (bool, seed rows only), crop (j, seed rows
# where the source records the seed's crop, on harmonize_crop labels).
# NO seed_kg / nitrogen_kg / any-use flags — those are transformations.

_INPUT_TABLE = 'harmonize_input'
# pesticide unit scheme is a tiny 1=Kg / 2=Litres code (a3aq24a / a3aq28a),
# distinct from the UNPS harvest/seed unit scheme reused for seed via
# harvest_units.  Stored in its own harmonize_pesticide_unit table.
_PEST_UNIT_TABLE = 'harmonize_pesticide_unit'

# input-block -> harmonize_input base Code.  Inorganic/pesticide refine by
# adding the source type code (1..4 / 1..6,96 -> 96 folds to 9) so e.g.
# Nitrate inorganic = 31, Fungicide pesticide = 43.
_INPUT_BASE = {'seed': 10, 'organic': 20, 'inorganic': 30, 'pesticide': 40}


def _input_label_map():
    return _harmonized_codes(_INPUT_TABLE)


def _pest_unit_map():
    return _harmonized_codes(_PEST_UNIT_TABLE)


def _input_code(block, type_code):
    """Resolve the harmonize_input Code for a block + native type code.

    ``type_code`` may be NaN (block used but type unreported -> base code).
    Pesticide ``96`` ("Other") folds to base+9 so the table stays compact.
    """
    base = _INPUT_BASE[block]
    if block in ('inorganic', 'pesticide') and pd.notna(type_code):
        tc = int(type_code)
        if tc == 96:
            tc = 9
        if 1 <= tc <= 9:
            return base + tc
    return base


def _recode_yes(series):
    """Map a 1/2 (Yes/No) coded column to a nullable boolean (1->True,
    2->False; everything else -> NA).  UNPS uses 1=Yes, 2=No."""
    code = _to_int_code(series)
    out = pd.Series(pd.NA, index=series.index, dtype='boolean')
    out[code == 1] = True
    out[code == 2] = False
    return out


def _input_seed_crop_labels(raw, crop_map):
    """Crop-specific identity from original answers (GH #1119 ledger §3/§5).

    Only exact integral codes are looked up. Preserve literal labels and
    fractional/unmapped numeric identities. Canonical data_info.yml explicitly
    identifies Uganda code zero (no value label) as an unrecorded crop.
    """
    from decimal import Decimal, InvalidOperation

    def label(value):
        if pd.isna(value) or (isinstance(value, str) and not value.strip()):
            return 'unknown_crop'
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            return value
        if not number.is_finite():
            return str(value)
        if number == 0:
            return 'unknown_crop'
        if number == number.to_integral_value() and int(number) in crop_map:
            return crop_map[int(number)]
        # Same numeric-token convention as Malawi._seed_crop_identity;
        # never truncate a fractional code or stringify through format_id.
        rendered = format(number, 'f')
        return rendered.rstrip('0').rstrip('.') if '.' in rendered else rendered

    return raw.map(label)


def _missing_plot_observations(raw, plot_id, source_ref):
    """Release-qualified original positions for D3; never invented plot IDs.

    Reuse the GH1198 physical-row convention and canonical input_obs axis.
    Known keys keep unresolved_observation and their existing reducers.
    """
    out = pd.Series('unresolved_observation', index=raw.index, dtype='string')
    missing = plot_id.eq('unknown_plot')
    if missing.any():
        if (not isinstance(source_ref, str) or not source_ref.strip()
                or source_ref.startswith('missing:')):
            raise ValueError('Uganda missing-plot inputs require a verified source reference')
        positions = pd.Series(np.arange(len(raw)), index=raw.index, dtype='string')
        out.loc[missing] = ('row:' + source_ref + ':' + positions).loc[missing]
    return out


def plot_inputs_for_wave(t, df3a, df3b, df4a, colmap, *, df4b=None, source_refs=None):
    """Build canonical ``plot_inputs`` for one Uganda UNPS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``).
    df3a, df3b : pd.DataFrame | None
        Raw AGSEC3A (visit A) / AGSEC3B (visit B) plot-input modules,
        loaded with ``convert_categoricals=False`` so code columns carry
        integer codes.  ``None`` permitted (season absent).
    df4a : pd.DataFrame | None
        Raw AGSEC4A plot-crop roster (visit A), for the season-A seed block.
        ``None`` permitted; when absent no season-A seed rows are emitted.
    colmap : dict
        Per-wave column map; see ``INPUT_COLMAPS``.
    df4b : pd.DataFrame | None
        Raw AGSEC4B plot-crop roster (visit B), for the season-B seed block
        read through ``colmap['seed_B']`` (GH #1988).  ``None`` permitted;
        when absent no season-B seed rows are emitted.  Never filled from
        ``df4a``: each visit's roster answers for its own crops.
    source_refs : dict, optional
        Source identities keyed ``'A'`` / ``'B'`` (AGSEC3A / 3B), ``'seed'``
        (AGSEC4A) and ``'seed_B'`` (AGSEC4B); required only where a source
        row has no plot key (``unknown_plot``, GH #1120 D3).

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot, input, j, season)`` with columns
    ``Quantity`` (Float64), ``u`` (object, native unit label), ``Purchased``
    (boolean), ``Quantity_purchased`` (Float64), ``Value_purchased``
    (Float64, UGX paid for the purchase on the same record: AGSEC3A/B Q8 /
    Q18 / Q27, Q8 / Q19 / Q31 before 2011-12, and the seed roster's Q15, Q11
    before 2011-12; a blank is NA and a reported 0 is 0; it admits no row;
    GH #2123), ``Improved`` (boolean, seed rows) and ``Applied`` (boolean,
    the crop's seed-use answer from 2011-12, GH #2252). Missing answers
    and fields outside their questionnaire scope are NA.

    ``season`` is part of the GRAIN (GH #637).  AGSEC3A and AGSEC3B are two
    DISTINCT plot-season questionnaires and the same plot id appears in both,
    so without it a fertilizer/pesticide applied in season A and again in
    season B collapses onto ONE row -- summing quantities across seasons and
    picking one native unit at random.  This is the identical argument the
    sibling ``plot_labor`` builder already states for the SAME two files
    ("collapsing the two seasons into one (plot, source) row would require
    summing across seasons (a transformation)"), and ``crop_production``
    likewise carries ``season``; ``plot_inputs`` was the only one of the
    three that did not.  Measured on the pre-fix build (cold, re-derived
    2026-07-21): of the 1,342 colliding 5-key tuples across the seven waves,
    1,196 -- 89%, NOT the "~95%" an earlier draft of this docstring claimed --
    were season-A/season-B pairs (2009-10: 230 of 242; 2013-14: 112 of 112,
    i.e. every collision in that wave).  In 33 of them the two seasons
    reported the same input in DIFFERENT units (Kg vs Litre), so ``sum()``
    added the quantities and ``.first()`` on ``u`` labelled the result with
    one of them.  Per wave that is 5 / 6 / 0 / 5 / 4 / 3 / 10 over
    2009-10 ... 2019-20 -- NOT "6 per wave"; 2011-12 has none at all.

    Seed rows come from the plot-crop rosters: AGSEC4A for ``season = 'A'``
    and, since GH #1988, AGSEC4B for ``season = 'B'``.  A and B are the two
    VISITS (modules), not calendar seasons.  Until #1988 AGSEC4B was not
    read, so no season-B seed row was served.  A planting AGSEC4B re-lists from
    AGSEC4A (same plot and crop, quantity, unit and full planting month and
    year) is served once, in visit A: the visit-B copy is dropped
    (``derive_seed_visit_b_repeat``, ruling 2026-12-19, U4).

    ONE SIDE EFFECT, stated rather than left silent.  Adding ``season`` makes
    the 2013-14 index unique, so the de-dup collapse at the end of this
    function no longer runs in that wave -- and therefore no longer deletes a
    row whose ``plot`` is NaN via ``groupby(..., dropna=True)``.  2013-14's
    ``Quantity`` total consequently rises by 3.0 (335,392.005 ->
    335,395.005); the row is wave-level ``i='H16306-04-01'`` (panel id
    2113000606), ``input='Seed'``, ``j='Cassava'``, ``Quantity=3.0``,
    ``u='Sack (100 kgs)'``.  Every other wave's total is unchanged, so the
    blanket claim "Quantity totals are unchanged" is FALSE and should not be
    repeated.  Note what this exposes: whether a NaN-``plot`` row survives
    depends on whether some UNRELATED tuple happened to collide in the same
    wave.  Resurrecting the row is the better outcome, but the inconsistency
    is real and pre-existing (see the collapse comment below).
    """
    input_map = _input_label_map()
    unit_map = _harvest_unit_map()        # seed unit reuses harvest scheme
    pest_unit_map = _pest_unit_map()
    crop_map = _crop_label_map()
    seed_label = input_map.get(_INPUT_BASE['seed'], 'Seed')

    pieces = []

    # ---- fertilizer / pesticide blocks from AGSEC3A / AGSEC3B ----
    for season, df3 in (('A', df3a), ('B', df3b)):
        if df3 is None or len(df3) == 0:
            continue
        cm = (colmap.get(season) or {}).get('inputs')
        if not cm:
            continue
        hh = _format_agsec_hhid(df3[cm['hhid']], t)
        parcel = df3[cm['parcel']].apply(format_id)
        plot = (df3[cm['plot']].apply(format_id)
                if cm.get('plot') and cm['plot'] in df3.columns
                else pd.Series([''] * len(df3), index=df3.index))
        plot_id = _plot_key(hh, parcel, plot)
        observation = _missing_plot_observations(
            df3, plot_id, (source_refs or {}).get(season))

        for block in ('organic', 'inorganic', 'pesticide'):
            b = cm.get(block)
            if not b:
                continue
            # A block "applies" to a plot when its used-flag is Yes, OR
            # (no used-flag column, e.g. inorganic in 2011+) when a type
            # or quantity is reported.
            type_code = (_to_int_code(df3[b['type']])
                         if b.get('type') and b['type'] in df3.columns
                         else pd.Series([pd.NA] * len(df3), index=df3.index, dtype='Int64'))
            qty = (pd.to_numeric(df3[b['qty']], errors='coerce')
                   if b.get('qty') and b['qty'] in df3.columns
                   else pd.Series([np.nan] * len(df3), index=df3.index))

            if b.get('used') and b['used'] in df3.columns:
                used = _recode_yes(df3[b['used']])
                applied = (used == True)
            else:
                applied = type_code.notna() | qty.notna()

            if not applied.any():
                continue

            # native unit: a 1=Kg/2=Litre unit column where the instrument
            # asks one (pesticide in every wave; organic / inorganic in
            # 2019-20, GH #2122).  A missing or unlabelled code is served NA,
            # never Kg.  Organic / inorganic in the other waves have no unit
            # question: their quantity is printed in kg, so u='Kg'.
            if b.get('unit'):
                if b['unit'] not in df3.columns:
                    raise CropColmapError(
                        f"INPUT_COLMAPS[{t!r}][{season!r}]['inputs'][{block!r}] "
                        f"names {b['unit']!r} as the unit column, but that column "
                        f"is not in the source file.  Serving the block without "
                        f"its unit would label every quantity {'Kg' if block != 'pesticide' else 'NA'} "
                        f"(GH #2122); fix the colmap or remove the unit key.")
                ucode = _to_int_code(df3[b['unit']])
                u = ucode.map(lambda c: pest_unit_map.get(int(c), pd.NA)
                              if pd.notna(c) else pd.NA)
            elif block in ('organic', 'inorganic'):
                u = pd.Series(['Kg'] * len(df3), index=df3.index, dtype='object')
            else:
                u = pd.Series([pd.NA] * len(df3), index=df3.index, dtype='object')

            purchased = (_recode_yes(df3[b['purchased']])
                         if b.get('purchased') and b['purchased'] in df3.columns
                         else pd.Series([pd.NA] * len(df3), index=df3.index, dtype='boolean'))
            qpur = (pd.to_numeric(df3[b['purchased_qty']], errors='coerce')
                    if b.get('purchased_qty') and b['purchased_qty'] in df3.columns
                    else pd.Series([np.nan] * len(df3), index=df3.index))
            # The purchase's value in UGX, on the same record (U11, GH #2123):
            # served as recorded -- a blank stays NA, a reported 0 stays 0.
            # A column the map names must exist (as for the unit, GH #2122).
            if b.get('value') and b['value'] not in df3.columns:
                raise CropColmapError(
                    f"INPUT_COLMAPS[{t!r}][{season!r}]['inputs'][{block!r}] names "
                    f"{b['value']!r} as the purchase value column, but that column "
                    f"is not in the source file (GH #2123).")
            vpur = (pd.to_numeric(df3[b['value']], errors='coerce')
                    if b.get('value')
                    else pd.Series([np.nan] * len(df3), index=df3.index))

            input_code = type_code.map(lambda c: _input_code(block, c))
            input_label = input_code.map(lambda c: input_map.get(int(c), pd.NA)
                                         if pd.notna(c) else pd.NA)

            piece = pd.DataFrame({
                't': t,
                'i': hh.values,
                'plot_id': plot_id.values,
                'input_obs': observation.array,
                'input': input_label.values,
                'season': season,
                'Quantity': qty.values,
                'u': u.values,
                'Purchased': purchased.values,
                'Quantity_purchased': qpur.values,
                'Value_purchased': vpur.values,
                'Improved': pd.Series([pd.NA] * len(df3), dtype='boolean').values,
                'Applied': pd.array([pd.NA] * len(df3), dtype='boolean'),
                'j': pd.Series([pd.NA] * len(df3), dtype='object').values,
                '_crop_label': '(not crop-specific)',
            })
            piece = piece[applied.values]
            pieces.append(piece)

    # ---- seed blocks from AGSEC4A (visit A) and AGSEC4B (visit B) ----
    # Plot-crop grain.  Each visit reads its own roster through its own map
    # and source identity (GH #1988); the B block is never filled from A.
    for season, df4, sc, ref_key in (('A', df4a, colmap.get('seed'), 'seed'),
                                     ('B', df4b, colmap.get('seed_B'), 'seed_B')):
        if df4 is None or not len(df4) or not sc:
            continue
        # A column the map names must exist.  The fallbacks below serve a
        # field NA, which reads exactly like "this wave does not ask it"; that
        # claim is made by leaving the key out, not by a typo (as for the
        # fertilizer unit, GH #2122).
        absent = {k: v for k, v in sc.items() if v and v not in df4.columns}
        if absent:
            raise CropColmapError(
                f"INPUT_COLMAPS[{t!r}][{ref_key!r}] names {absent}, which the "
                f"visit-{season} seed roster does not carry.  Fix the colmap, or "
                f"remove the key to declare that the wave does not record it.")
        hh = _format_agsec_hhid(df4[sc['hhid']], t)
        parcel = df4[sc['parcel']].apply(format_id)
        plot = (df4[sc['plot']].apply(format_id)
                if sc.get('plot') and sc['plot'] in df4.columns
                else pd.Series([''] * len(df4), index=df4.index))
        plot_id = _plot_key(hh, parcel, plot)
        observation = _missing_plot_observations(
            df4, plot_id, (source_refs or {}).get(ref_key))

        raw_crop = (df4[sc['crop']].copy()
                    if sc.get('crop') and sc['crop'] in df4.columns
                    else pd.Series(pd.NA, index=df4.index, dtype='object'))
        # Preserve the existing mapped-crop eligibility independently of the
        # new vocabulary. Fractional codes have no integral lookup identity.
        numeric_crop = pd.to_numeric(raw_crop, errors='coerce')
        crop_code = numeric_crop.where(numeric_crop.mod(1).eq(0))
        j = crop_code.map(lambda c: crop_map.get(int(c), pd.NA)
                         if pd.notna(c) else pd.NA)

        qty = (pd.to_numeric(df4[sc['qty']], errors='coerce')
               if sc.get('qty') and sc['qty'] in df4.columns
               else pd.Series([np.nan] * len(df4), index=df4.index))
        if sc.get('unit') and sc['unit'] in df4.columns:
            ucode = _to_int_code(df4[sc['unit']])
            u = ucode.map(lambda c: unit_map.get(int(c), pd.NA)
                          if pd.notna(c) else pd.NA)
        else:
            u = pd.Series([pd.NA] * len(df4), index=df4.index, dtype='object')

        # Improved: seed-type 1=Traditional, 2=Improved.
        stype = (_to_int_code(df4[sc['seed_type']])
                 if sc.get('seed_type') and sc['seed_type'] in df4.columns
                 else pd.Series([pd.NA] * len(df4), index=df4.index, dtype='Int64'))
        improved = pd.Series(pd.NA, index=df4.index, dtype='boolean')
        improved[stype == 2] = True
        improved[stype == 1] = False

        # The answer belongs to this crop on this visit. Keep a No beside
        # any quantity and leave eligibility to the existing measures below.
        seed_use = pd.Series(pd.NA, index=df4.index, dtype='boolean')
        if sc.get('used'):
            answer = pd.to_numeric(df4[sc['used']], errors='coerce')
            seed_use = _recode_yes(answer.where(answer.isin([1, 2])))

        purchased = (_recode_yes(df4[sc['purchased']])
                     if sc.get('purchased') and sc['purchased'] in df4.columns
                     else pd.Series([pd.NA] * len(df4), index=df4.index, dtype='boolean'))
        qpur = (pd.to_numeric(df4[sc['purchased_qty']], errors='coerce')
                if sc.get('purchased_qty') and sc['purchased_qty'] in df4.columns
                else pd.Series([np.nan] * len(df4), index=df4.index))
        # What was paid for the purchased seed of this crop, UGX (Q15; Q11 in
        # 2009-10 / 2010-11; U11, GH #2123).  It does not admit a row.
        vpur = (pd.to_numeric(df4[sc['value']], errors='coerce')
                if sc.get('value')
                else pd.Series([np.nan] * len(df4), index=df4.index))

        piece = pd.DataFrame({
            't': t,
            'i': hh.values,
            'plot_id': plot_id.values,
                'input_obs': observation.array,
            'input': seed_label,
            # The visit whose roster this is: AGSEC4A -> A, AGSEC4B -> B.
            'season': season,
            'Quantity': qty.values,
            'u': u.values,
            'Purchased': purchased.values,
            'Quantity_purchased': qpur.values,
            'Value_purchased': vpur.values,
            'Improved': improved.values,
            'Applied': seed_use.array,
            'j': j.values,
        })
        # Keep a seed row when any seed measure is reported (qty, improved,
        # purchased, or a crop label) — a plot-crop with a recorded seed.
        keep = (piece['Quantity'].notna() | piece['Improved'].notna()
                | piece['Purchased'].notna() | piece['j'].notna())
        # Classify only after freezing eligibility: a marker or a newly
        # preserved unmapped code must not admit an otherwise empty row.
        piece['_crop_label'] = _input_seed_crop_labels(raw_crop, crop_map).values
        pieces.append(piece[keep.values])

    cols = ['Quantity', 'u', 'Purchased', 'Quantity_purchased', 'Value_purchased',
            'Improved', 'Applied']
    if not pieces:
        return pd.DataFrame(columns=cols)

    df = pd.concat(pieces, ignore_index=True)
    df = df[df['input'].notna()]

    df['Quantity'] = pd.to_numeric(df['Quantity'], errors='coerce').astype('Float64')
    df['Quantity_purchased'] = pd.to_numeric(df['Quantity_purchased'], errors='coerce').astype('Float64')
    df['Value_purchased'] = pd.to_numeric(df['Value_purchased'], errors='coerce').astype('Float64')
    df['Purchased'] = df['Purchased'].astype('boolean')
    df['Improved'] = df['Improved'].astype('boolean')
    df['Applied'] = df['Applied'].astype('boolean')
    # u may be NaN (a reported pesticide with no unit label); sentinel so it
    # is not an issue for downstream code that strings the column.
    df['u'] = df['u'].astype('object').where(df['u'].notna(), 'Unknown')
    # Both branches classified j from source provenance before concatenation:
    # AGSEC3A/B has no crop allocation; AGSEC4A is always crop-specific.
    # Never infer structural status from a failed seed lookup.
    # Retain legacy keys THROUGH the existing reducer: changing their sort
    # order can move payloads even when no legacy group splits.
    df['j'] = df['j'].astype('object').where(df['j'].notna(), 'n/a')
    labels = df.pop('_crop_label')
    df = df.set_index(['t', 'i', 'plot_id', 'input', 'j', 'season', 'input_obs'])
    labels.index = df.index
    if not labels.index.is_unique:
        # Mirror the existing reducer's null-key exclusion as well.
        groups = labels.groupby(level=df.index.names, sort=False)
        if groups.nunique(dropna=False).gt(1).any():
            raise ValueError(
                'Uganda plot_inputs: legacy crop aggregation conflates distinct '
                'raw crop identities; cannot relabel losslessly (GH #1119)')
        labels = groups.first()

    # Collapse only EXACT-duplicate (t,i,plot,input,j,season) tuples — the same
    # input identity reported twice WITHIN one plot-season (e.g. a seed row
    # repeated in AGSEC4A).  This is de-duplication of the index grain, NOT
    # cross-item aggregation: Quantity / purchased quantity sum, flags/unit
    # take first.
    #
    # GH #637 key-soundness review: `season` was added to the grain precisely
    # so this collapse can no longer merge a season-A application with a
    # season-B one.  Before it, 1,196 of the 1,342 colliding 5-key tuples (89%)
    # were exactly that, and in 33 of them the two seasons reported the same
    # input in DIFFERENT units so the `.first()` on `u` below picked one.
    #
    # WHAT REMAINS -- measured, not assumed (cold build, frame captured
    # immediately before this block, 2026-07-21).  An earlier draft of this
    # comment said "the collapse no longer fires at all" and "what remains is
    # same-season repetition, which is genuinely a duplicate".  Both are false:
    #
    #   wave       built  returned  discarded  NaN-`plot` deleted  merged away
    #   2009-10   14,124    13,993        131                 130            1
    #   2010-11   13,561    13,554          7                   0            7
    #   2011-12   12,367    12,353         14                   5            9
    #   2013-14   11,834    11,834          0                   0            0
    #   2015-16   11,981    11,981          0                   0            0
    #   2018-19   10,485    10,367        118                   0          118
    #   2019-20   10,137    10,134          3                   0            3
    #   total     84,489    84,216        273                 135          138
    #
    # That table is 2026-07-21.  The 135 rows it counts as deleted, because
    # `plot` was NaN, are kept since GH #1120 D3 as `plot_id='unknown_plot'`, so
    # `returned` is now 14,123 in 2009-10, 12,358 in 2011-12 and 84,351 in all
    # (measured cold 2026-11-04).  The index is unique in only 2 of the 7 waves
    # (2013-14, 2015-16); this collapse still runs in the other five and merges
    # away 138 reported line-items by collapsing 135 duplicate groups.
    # This residual is PRE-EXISTING and much smaller than before (pre-fix the
    # same 84,489 rows returned 83,019, losing 1,470).
    #
    # And the residual is NOT self-evidently "genuine duplication".  All 135
    # groups are `input='Seed'`: two AGSEC4A plot-crop rows for the same
    # (plot, crop).  That is the SAME shape of missing identifier `season` just
    # fixed, one level further down -- WHICH AGSEC4A crop row a seed line came
    # from.  119 of the 135 carry no reported Quantity at all and 8 carry
    # exactly one, so nothing is summed there; but 8 groups (all 2011-12) sum
    # two or three reported quantities, and 4 of those sum DIFFERENT values:
    #
    #   2011-12  HH 2083000802  plot -1-2  Seed/Ground Nuts   9.0 + 8.0 -> 17.0 Kg
    #   2011-12  HH 3073002502  plot -1-1  Seed/Beans        20.0 + 4.0 -> 24.0
    #   2011-12  HH 3183000307  plot -2-2  Seed/Other Crop   0.5 + 0.25 -> 0.75
    #   2011-12  HH 3183000310  plot -3-5  Seed/Other Crop  32.0+0.25+0.25 -> 32.5
    #
    # The counts above were measured before GH #1988, on the visit-A roster
    # only.  Since #1988 reads AGSEC4B too, the merged visit-B rows include
    # ONE group whose quantity-bearing rows carry different real (non-'Unknown') units:
    # 2011-12 household 3103001004, parcel 6, plot 5, cassava, 5 Kg (improved,
    # purchased) beside 2 "Bundle (Unspecified)" (traditional, not purchased).
    # Summing that served "7 Kg" (PR #2170 review).  A group whose quantity-
    # bearing rows carry more than one unit ('Unknown' counts as a unit of its
    # own: a quantity of unrecorded unit cannot be added to kilograms either;
    # no held group has one) is never summed: its row and flags are kept and
    # its Quantity and Quantity_purchased are served NA, with the unit of its
    # first quantity-bearing row.  Tracked on GH #637; the grain itself is NOT
    # fixed here, because naming the missing AGSEC4A / 4B row identifier is a
    # grain decision of its own and per GH #323 D1 the answer is an index
    # level, never a reducer.
    #
    # Two more rules, ruled 2026-12-19 (U7, GH #637):
    #   (i)  Purchased is the group's one answer where its rows agree, and NA
    #        where one row says purchased and another says not.  `max()` used to
    #        serve "purchased" for the whole group (3 groups: 2010-11 household
    #        3183000304 plot 1-4 Other Crop, visit A, no quantity; 2011-12
    #        4083000206 plot 2-2 maize, 50 Kg bought + 10 Kg not; 2011-12
    #        3103001004 plot 6-5 cassava, the unit conflict above).  Improved
    #        still takes `max()` (any improved seed); not ruled.
    #   (ii) u is the unit of the row that holds the quantity, and the first
    #        row's unit only where no row holds one.  `first()` took the first
    #        row's unit whatever it was, so two 2018-19 coffee groups whose
    #        first row has no quantity and no unit served u='Unknown' beside the
    #        1,000 and 200 recorded on their second row, in "Number of Units
    #        (General)".
    if not df.index.is_unique:
        levels = df.index.names
        num = (df[['Quantity', 'Quantity_purchased', 'Value_purchased']]
               .groupby(level=levels).sum(min_count=1))
        improved = df[['Improved']].groupby(level=levels).max()
        bought = df['Purchased'].groupby(level=levels)
        purchased = bought.max()
        purchased[bought.nunique().gt(1)] = pd.NA
        # GH #2252. Every member must support a seed-use answer. A blank
        # alongside a No leaves the merged line's use unknown.
        usage = df['Applied'].groupby(level=levels)
        num['Applied'] = usage.first().mask(usage.nunique(dropna=False).gt(1))
        qty_u = df['u'].where(df['Quantity'].notna())
        us = qty_u.groupby(level=levels).first()
        us = us.where(us.notna(), df['u'].groupby(level=levels).first())
        unit_conflict = (qty_u.groupby(level=levels).nunique()
                         .reindex(num.index, fill_value=0).gt(1).to_numpy())
        num.loc[unit_conflict, ['Quantity', 'Quantity_purchased']] = pd.NA
        # Value_purchased (U11, GH #2123) sums over the same rows as the
        # quantities.  Where a group's rows report a purchased quantity and a
        # value on different rows, the two sums would describe different
        # purchases, so the value is served NA.  No held group does this:
        # every merged group is a seed group, and seed rows carry no
        # purchased quantity.
        has_qpur = df['Quantity_purchased'].notna()
        unpaired = has_qpur.ne(df['Value_purchased'].notna())
        unpaired = ((unpaired.groupby(level=levels).any()
                     & has_qpur.groupby(level=levels).any())
                    .reindex(num.index, fill_value=False).to_numpy())
        num.loc[unpaired, 'Value_purchased'] = pd.NA
        df = num.join(purchased.rename('Purchased')).join(improved).join(us.rename('u'))
        df = df[cols]
    # A planting reported in both visits is one planting: its visit-B copy is
    # dropped (ruling 2026-12-19, U4, GH #1988), a registered deletion
    # (SEED_REPEAT_KEY; inputs_seed_visit_b_repeat returns the dropped rows).
    # Each repeat is one AGSEC4B row with a (plot, crop) the roster lists once,
    # so it is exactly one served row, never a merged one.
    repeats = _seed_visit_b_repeats(t, df4a, df4b, colmap)
    if len(repeats):
        ix = df.index
        keys = pd.MultiIndex.from_frame(repeats[['plot_id', 'j']])
        drop = ((ix.get_level_values('input') == seed_label)
                & (ix.get_level_values('season') == 'B')
                & pd.MultiIndex.from_arrays([ix.get_level_values('plot_id'),
                                             ix.get_level_values('j')]).isin(keys))
        if int(drop.sum()) != len(repeats):
            raise ValueError(
                f'Uganda plot_inputs {t}: {len(repeats)} visit-B seed repeats name '
                f'{int(drop.sum())} served rows; each must be exactly one (GH #1988).')
        df = df[~drop]
    # Relabel only after the legacy membership, reductions and ordering are
    # settled. No source row is admitted, split or reordered by a new marker.
    axes = df.index.to_frame(index=False)
    axes['j'] = labels.reindex(df.index).to_numpy(dtype=object)
    df.index = pd.MultiIndex.from_frame(axes)
    return df


# Per-wave column maps for plot_inputs_for_wave.
#
# Two questionnaire vintages:
#   2009-10 / 2010-11 (older numbering):
#     organic   used a3aq4  qty a3aq5  purch a3aq6  pqty a3aq7
#     inorganic used a3aq14 type a3aq15 qty a3aq16 purch a3aq17 pqty a3aq18
#     pesticide used a3aq26 type a3aq27 unit a3aq28a qty a3aq28b purch a3aq29 pqty a3aq30
#     seed (AGSEC4A): NO qty/unit; purch a4aq10, seed_type a4aq13  (qty absent)
#     seed_B (AGSEC4B): purch a4bq10, seed_type a4bq13 (no value labels; 1/2)
#   2011-12 / 2013-14 / 2015-16 / 2018-19 / 2019-20 (newer numbering, s-prefix
#   for 2018+):
#     organic   used .4  qty .5  purch .6  pqty .7
#     inorganic used .13 type .14 qty .15 purch .16 pqty .17
#     (2019-20 only, GH #2122: organic unit .4a; inorganic unit .14a in 3A and
#      .13a in 3B; 1 Kg / 2 Lts.  Every other wave prints kg -> u='Kg'.)
#     pesticide used .22 type .23 unit .24a qty .24b purch .25 pqty .26
#     seed (AGSEC4A): qty .11a unit .11b seed_type .13 purch .10 (1 Yes / 2 No;
#                     read since GH #1989 -- until then this comment said there
#                     was no purchase y/n and Purchased was served NA)
#     seed_B (AGSEC4B, GH #1988): qty .11a (2015-16: abaq11a) unit .11b
#                     seed_type .13 purch .10 (1 Yes / 2 No)
#     both visits: use of seed or seedlings for this crop is .3 in
#     2011-12, then .16 (1 Yes / 2 No, GH #872 and GH #2252).
INPUT_COLMAPS = {
    '2009-10': {
        'A': {'hhid': 'HHID', 'parcel': 'a3aq1', 'plot': 'a3aq3',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'a3aq1', 'plot': 'a3aq3',
                  'organic':   {'used': 'a3aq4', 'qty': 'a3aq5', 'purchased': 'a3aq6', 'purchased_qty': 'a3aq7', 'value': 'a3aq8'},
                  'inorganic': {'used': 'a3aq14', 'type': 'a3aq15', 'qty': 'a3aq16', 'purchased': 'a3aq17', 'purchased_qty': 'a3aq18', 'value': 'a3aq19'},
                  'pesticide': {'used': 'a3aq26', 'type': 'a3aq27', 'unit': 'a3aq28a', 'qty': 'a3aq28b', 'purchased': 'a3aq29', 'purchased_qty': 'a3aq30', 'value': 'a3aq31'},
              }},
        'B': {'hhid': 'HHID', 'parcel': 'a3bq1', 'plot': 'a3bq3',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'a3bq1', 'plot': 'a3bq3',
                  'organic':   {'used': 'a3bq4', 'qty': 'a3bq5', 'purchased': 'a3bq6', 'purchased_qty': 'a3bq7', 'value': 'a3bq8'},
                  'inorganic': {'used': 'a3bq14', 'type': 'a3bq15', 'qty': 'a3bq16', 'purchased': 'a3bq17', 'purchased_qty': 'a3bq18', 'value': 'a3bq19'},
                  'pesticide': {'used': 'a3bq26', 'type': 'a3bq27', 'unit': 'a3bq28a', 'qty': 'a3bq28b', 'purchased': 'a3bq29', 'purchased_qty': 'a3bq30', 'value': 'a3bq31'},
              }},
        'seed': {'hhid': 'HHID', 'parcel': 'a4aq2', 'plot': 'a4aq4', 'crop': 'a4aq6',
                 'purchased': 'a4aq10', 'value': 'a4aq11', 'seed_type': 'a4aq13'},
        # AGSEC4B: the same question-numbered id layout as 4A.  Its seed type
        # a4bq13 ships no value labels; its codes are 1 / 2 only, read with
        # the 4A twin's {1 Traditional, 2 Improved} (GH #1988).  a4bq10 is
        # 1 Yes / 2 No; its one recorded 60 is neither and stays NA.
        'seed_B': {'hhid': 'HHID', 'parcel': 'a4bq2', 'plot': 'a4bq4', 'crop': 'a4bq6',
                   'purchased': 'a4bq10', 'value': 'a4bq11', 'seed_type': 'a4bq13'},
    },
    '2010-11': {
        'A': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
                  'organic':   {'used': 'a3aq4', 'qty': 'a3aq5', 'purchased': 'a3aq6', 'purchased_qty': 'a3aq7', 'value': 'a3aq8'},
                  'inorganic': {'used': 'a3aq14', 'type': 'a3aq15', 'qty': 'a3aq16', 'purchased': 'a3aq17', 'purchased_qty': 'a3aq18', 'value': 'a3aq19'},
                  'pesticide': {'used': 'a3aq26', 'type': 'a3aq27', 'unit': 'a3aq28a', 'qty': 'a3aq28b', 'purchased': 'a3aq29', 'purchased_qty': 'a3aq30', 'value': 'a3aq31'},
              }},
        'B': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
                  'organic':   {'used': 'a3bq4', 'qty': 'a3bq5', 'purchased': 'a3bq6', 'purchased_qty': 'a3bq7', 'value': 'a3bq8'},
                  'inorganic': {'used': 'a3bq14', 'type': 'a3bq15', 'qty': 'a3bq16', 'purchased': 'a3bq17', 'purchased_qty': 'a3bq18', 'value': 'a3bq19'},
                  'pesticide': {'used': 'a3bq26', 'type': 'a3bq27', 'unit': 'a3bq28a', 'qty': 'a3bq28b', 'purchased': 'a3bq29', 'purchased_qty': 'a3bq30', 'value': 'a3bq31'},
              }},
        'seed': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid', 'crop': 'cropID',
                 'purchased': 'a4aq10', 'value': 'a4aq11', 'seed_type': 'a4aq13'},
        # a4bq13 ships no value labels; codes 1 / 2 only, read as 4A's.
        'seed_B': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid', 'crop': 'cropID',
                   'purchased': 'a4bq10', 'value': 'a4bq11', 'seed_type': 'a4bq13'},
    },
    '2011-12': {
        'A': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                  'organic':   {'used': 'a3aq4', 'qty': 'a3aq5', 'purchased': 'a3aq6', 'purchased_qty': 'a3aq7', 'value': 'a3aq8'},
                  'inorganic': {'used': 'a3aq13', 'type': 'a3aq14', 'qty': 'a3aq15', 'purchased': 'a3aq16', 'purchased_qty': 'a3aq17', 'value': 'a3aq18'},
                  'pesticide': {'used': 'a3aq22', 'type': 'a3aq23', 'unit': 'a3aq24a', 'qty': 'a3aq24b', 'purchased': 'a3aq25', 'purchased_qty': 'a3aq26', 'value': 'a3aq27'},
              }},
        'B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                  'organic':   {'used': 'a3bq4', 'qty': 'a3bq5', 'purchased': 'a3bq6', 'purchased_qty': 'a3bq7', 'value': 'a3bq8'},
                  'inorganic': {'used': 'a3bq13', 'type': 'a3bq14', 'qty': 'a3bq15', 'purchased': 'a3bq16', 'purchased_qty': 'a3bq17', 'value': 'a3bq18'},
                  'pesticide': {'used': 'a3bq22', 'type': 'a3bq23', 'unit': 'a3bq24a', 'qty': 'a3bq24b', 'purchased': 'a3bq25', 'purchased_qty': 'a3bq26', 'value': 'a3bq27'},
              }},
        'seed': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
                 'qty': 'a4aq11a', 'unit': 'a4aq11b', 'seed_type': 'a4aq13',
                 'purchased': 'a4aq10', 'value': 'a4aq15', 'used': 'a4aq3'},
        'seed_B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
                   'qty': 'a4bq11a', 'unit': 'a4bq11b', 'seed_type': 'a4bq13',
                   'purchased': 'a4bq10', 'value': 'a4bq15', 'used': 'a4bq3'},
    },
    '2013-14': {
        'A': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                  'organic':   {'used': 'a3aq4', 'qty': 'a3aq5', 'purchased': 'a3aq6', 'purchased_qty': 'a3aq7', 'value': 'a3aq8'},
                  'inorganic': {'used': 'a3aq13', 'type': 'a3aq14', 'qty': 'a3aq15', 'purchased': 'a3aq16', 'purchased_qty': 'a3aq17', 'value': 'a3aq18'},
                  'pesticide': {'used': 'a3aq22', 'type': 'a3aq23', 'unit': 'a3aq24a', 'qty': 'a3aq24b', 'purchased': 'a3aq25', 'purchased_qty': 'a3aq26', 'value': 'a3aq27'},
              }},
        'B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                  'organic':   {'used': 'a3bq4', 'qty': 'a3bq5', 'purchased': 'a3bq6', 'purchased_qty': 'a3bq7', 'value': 'a3bq8'},
                  'inorganic': {'used': 'a3bq13', 'type': 'a3bq14', 'qty': 'a3bq15', 'purchased': 'a3bq16', 'purchased_qty': 'a3bq17', 'value': 'a3bq18'},
                  'pesticide': {'used': 'a3bq22', 'type': 'a3bq23', 'unit': 'a3bq24a', 'qty': 'a3bq24b', 'purchased': 'a3bq25', 'purchased_qty': 'a3bq26', 'value': 'a3bq27'},
              }},
        'seed': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
                 'qty': 'a4aq11a', 'unit': 'a4aq11b', 'seed_type': 'a4aq13',
                 'purchased': 'a4aq10', 'value': 'a4aq15', 'used': 'a4aq16'},
        'seed_B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
                   'qty': 'a4bq11a', 'unit': 'a4bq11b', 'seed_type': 'a4bq13',
                   'purchased': 'a4bq10', 'value': 'a4bq15', 'used': 'a4bq16'},
    },
    '2015-16': {
        'A': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                  'organic':   {'used': 'a3aq4', 'qty': 'a3aq5', 'purchased': 'a3aq6', 'purchased_qty': 'a3aq7', 'value': 'a3aq8'},
                  'inorganic': {'used': 'a3aq13', 'type': 'a3aq14', 'qty': 'a3aq15', 'purchased': 'a3aq16', 'purchased_qty': 'a3aq17', 'value': 'a3aq18'},
                  'pesticide': {'used': 'a3aq22', 'type': 'a3aq23', 'unit': 'a3aq24a', 'qty': 'a3aq24b', 'purchased': 'a3aq25', 'purchased_qty': 'a3aq26', 'value': 'a3aq27'},
              }},
        'B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'inputs': {
                  'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
                  'organic':   {'used': 'a3bq4', 'qty': 'a3bq5', 'purchased': 'a3bq6', 'purchased_qty': 'a3bq7', 'value': 'a3bq8'},
                  'inorganic': {'used': 'a3bq13', 'type': 'a3bq14', 'qty': 'a3bq15', 'purchased': 'a3bq16', 'purchased_qty': 'a3bq17', 'value': 'a3bq18'},
                  'pesticide': {'used': 'a3bq22', 'type': 'a3bq23', 'unit': 'a3bq24a', 'qty': 'a3bq24b', 'purchased': 'a3bq25', 'purchased_qty': 'a3bq26', 'value': 'a3bq27'},
              }},
        'seed': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
                 'qty': 'a4aq11a', 'unit': 'a4aq11b', 'seed_type': 'a4aq13',
                 'purchased': 'a4aq10', 'value': 'a4aq15', 'used': 'a4aq16'},
        # 2015-16 spells the 4B seed quantity `abaq11a` (sic; its label reads
        # "A4ba11a"), beside `a4bq11b` for its unit (GH #1988).
        'seed_B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID', 'crop': 'cropID',
                   'qty': 'abaq11a', 'unit': 'a4bq11b', 'seed_type': 'a4bq13',
                   'purchased': 'a4bq10', 'value': 'a4bq15', 'used': 'a4bq16'},
    },
    '2018-19': {
        'A': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'inputs': {
                  'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                  'organic':   {'used': 's3aq04', 'qty': 's3aq05', 'purchased': 's3aq06', 'purchased_qty': 's3aq07', 'value': 's3aq08'},
                  'inorganic': {'used': 's3aq13', 'type': 's3aq14', 'qty': 's3aq15', 'purchased': 's3aq16', 'purchased_qty': 's3aq17', 'value': 's3aq18'},
                  'pesticide': {'used': 's3aq22', 'type': 's3aq23', 'unit': 's3aq24a', 'qty': 's3aq24b', 'purchased': 's3aq25', 'purchased_qty': 's3aq26', 'value': 's3aq27'},
              }},
        'B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'inputs': {
                  'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                  'organic':   {'used': 's3bq04', 'qty': 's3bq05', 'purchased': 's3bq06', 'purchased_qty': 's3bq07', 'value': 's3bq08'},
                  'inorganic': {'used': 's3bq13', 'type': 's3bq14', 'qty': 's3bq15', 'purchased': 's3bq16', 'purchased_qty': 's3bq17', 'value': 's3bq18'},
                  'pesticide': {'used': 's3bq22', 'type': 's3bq23', 'unit': 's3bq24a', 'qty': 's3bq24b', 'purchased': 's3bq25', 'purchased_qty': 's3bq26', 'value': 's3bq27'},
              }},
        'seed': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
                 'qty': 's4aq11a', 'unit': 's4aq11b', 'seed_type': 's4aq13',
                 'purchased': 's4aq10', 'value': 's4aq15', 'used': 's4aq16'},
        'seed_B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
                   'qty': 's4bq11a', 'unit': 's4bq11b', 'seed_type': 's4bq13',
                   'purchased': 's4bq10', 'value': 's4bq15', 'used': 's4bq16'},
    },
    '2019-20': {
        'A': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'inputs': {
                  'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                  # GH #2122: 2019-20 asks a use unit for both fertilizers
                  # (1 Kg / 2 Lts): 4a and 14a in visit A.
                  'organic':   {'used': 's3aq04', 'unit': 's3aq04a', 'qty': 's3aq05', 'purchased': 's3aq06', 'purchased_qty': 's3aq07', 'value': 's3aq08'},
                  'inorganic': {'used': 's3aq13', 'type': 's3aq14', 'unit': 's3aq14a', 'qty': 's3aq15', 'purchased': 's3aq16', 'purchased_qty': 's3aq17', 'value': 's3aq18'},
                  'pesticide': {'used': 's3aq22', 'type': 's3aq23', 'unit': 's3aq24a', 'qty': 's3aq24b', 'purchased': 's3aq25', 'purchased_qty': 's3aq26', 'value': 's3aq27'},
              }},
        'B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'inputs': {
                  'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                  # Visit B's units are 4a and 13a (sic; both labelled "24a. ...
                  # UNIT"; there is no s3bq14a).  The purchase questions 7 / 17
                  # are printed in kg and carry no unit of their own.
                  'organic':   {'used': 's3bq04', 'unit': 's3bq04a', 'qty': 's3bq05', 'purchased': 's3bq06', 'purchased_qty': 's3bq07', 'value': 's3bq08'},
                  'inorganic': {'used': 's3bq13', 'type': 's3bq14', 'unit': 's3bq13a', 'qty': 's3bq15', 'purchased': 's3bq16', 'purchased_qty': 's3bq17', 'value': 's3bq18'},
                  'pesticide': {'used': 's3bq22', 'type': 's3bq23', 'unit': 's3bq24a', 'qty': 's3bq24b', 'purchased': 's3bq25', 'purchased_qty': 's3bq26', 'value': 's3bq27'},
              }},
        'seed': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
                 'qty': 's4aq11a', 'unit': 's4aq11b', 'seed_type': 's4aq13',
                 'purchased': 's4aq10', 'value': 's4aq15', 'used': 's4aq16'},
        'seed_B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid', 'crop': 'cropID',
                   'qty': 's4bq11a', 'unit': 's4bq11b', 'seed_type': 's4bq13',
                   'purchased': 's4bq10', 'value': 's4bq15', 'used': 's4bq16'},
    },
}


# Planting month and year columns of the seed rosters, by wave and visit
# (GH #1988, ruling 2026-12-19, U4).  2009-10 and 2010-11 record no seed
# quantity, so no visit-B row there can repeat a quantity.
#   month   1-12 January-December; 99 "Don't know" (2013-14, 2015-16).
#   year    2011-12: 1 = 2010, 2 = 2011.  2013-14 and 2015-16: coded, 1 = "2000 or
#           earlier", 2 = 2001, ...  2018-19 and 2019-20: the year itself, and
#           9998 (no value label) for a year not known.
SEED_PLANTING = {
    '2011-12': {'A': ('Crop_Planted_Month', 'Crop_Planted_Year'),
                'B': ('Crop_Planted_Month2', 'Crop_Planted_Year2')},
    '2013-14': {'A': ('a4aq9_1', 'a4aq9_2'), 'B': ('a4bq9_1', 'a4bq9_2')},
    '2015-16': {'A': ('a4aq9_1', 'a4aq9_2'), 'B': ('a4bq9_1', 'a4bq9_2')},
    '2018-19': {'A': ('s4aq09_1', 's4aq09_2'), 'B': ('s4bq09_1', 's4bq09_2')},
    '2019-20': {'A': ('s4aq09_1', 's4aq09_2'), 'B': ('s4bq09_1', 's4bq09_2')},
}

#: Planting-year codes that record no year: 9998, unlabelled, in 2018-19 and
#: 2019-20 (the coded waves label every code they use).
_PLANTING_YEAR_UNKNOWN = frozenset({9998})

#: The registry key of the visit-B seed repeat deletion (U4, GH #1988).
SEED_REPEAT_KEY = 'Uganda::plot_inputs::seed-visit-b-repeat'


def _seed_planting_roster(t, df4, sc, visit):
    """One visit's seed roster at the grain the repeat rule reads (U4, GH #1988).

    One row per roster row with a known plot and a mapped crop whose
    ``(plot_id, j)`` the visit rosters once: a key rostered twice is merged by
    the reducer and has no single planting date, so it can never be a repeat.
    ``j`` is the legacy crop label the reducer keys on.  Columns ``Quantity``,
    ``u`` (the served label, ``'Unknown'`` where none), ``month``, ``year``
    (codes, as recorded) and ``row`` (position in ``df4``).  Empty where the
    wave records no planting date or no seed quantity.
    """
    cols = SEED_PLANTING.get(t, {}).get(visit)
    empty = pd.DataFrame(columns=['plot_id', 'j', 'Quantity', 'u', 'month', 'year', 'row'])
    if df4 is None or not len(df4) or not sc or not cols or not sc.get('qty'):
        return empty
    absent = [c for c in cols if c not in df4.columns]
    if absent:
        raise CropColmapError(
            f"SEED_PLANTING[{t!r}][{visit!r}] names {absent}, which the visit-{visit} "
            f"seed roster does not carry.  Without a planting date no repeat is found "
            f"(GH #1988); fix the map rather than serve every repeat.")
    hh = _format_agsec_hhid(df4[sc['hhid']], t)
    plot = (df4[sc['plot']].apply(format_id)
            if sc.get('plot') and sc['plot'] in df4.columns
            else pd.Series([''] * len(df4), index=df4.index))
    plot_id = _plot_key(hh, df4[sc['parcel']].apply(format_id), plot)
    crop_map = _crop_label_map()
    code = pd.to_numeric(df4[sc['crop']], errors='coerce')
    code = code.where(code.mod(1).eq(0))
    j = code.map(lambda c: crop_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    unit_map = _harvest_unit_map()
    ucode = (_to_int_code(df4[sc['unit']]) if sc.get('unit') and sc['unit'] in df4.columns
             else pd.Series(pd.NA, index=df4.index, dtype='Int64'))
    u = ucode.map(lambda c: unit_map.get(int(c), pd.NA) if pd.notna(c) else pd.NA)
    out = pd.DataFrame({
        'plot_id': plot_id.to_numpy(), 'j': j.to_numpy(dtype=object),
        'Quantity': pd.to_numeric(df4[sc['qty']], errors='coerce').to_numpy(dtype=float),
        'u': u.astype(object).where(u.notna(), 'Unknown').to_numpy(dtype=object),
        'month': pd.to_numeric(df4[cols[0]], errors='coerce').to_numpy(dtype=float),
        'year': pd.to_numeric(df4[cols[1]], errors='coerce').to_numpy(dtype=float),
        'row': np.arange(len(df4)),
    })
    out = out[out['j'].notna() & out['plot_id'].ne('unknown_plot')]
    return out.drop_duplicates(['plot_id', 'j'], keep=False).reset_index(drop=True)


def _planting_date_known(month, year):
    """A full planting month and year: month 1-12 and a recorded year code."""
    return (month.between(1, 12) & month.mod(1).eq(0)
            & year.notna() & ~year.isin(_PLANTING_YEAR_UNKNOWN))


def derive_seed_visit_b_repeat(roster_a, roster_b):
    """Visit-B seed roster rows that repeat a visit-A planting (U4, GH #1988).

    A planting reported in both visits -- the same plot and crop, the same
    positive quantity in the same unit, and the same FULL planting month and
    year, recorded in each roster -- is one planting.  Its visit-B copy is
    dropped from ``plot_inputs`` (ruling 2026-12-19); this returns those
    visit-B rows (``_seed_planting_roster`` frames in, ``roster_b``'s columns
    out, with the visit-A ``row`` as ``row_a``).  A match on a "Don't know"
    month (99) or year (9998) is not a full date and is never a repeat.
    """
    cols = list(roster_b.columns)
    if roster_a.empty or roster_b.empty:
        return pd.DataFrame(columns=cols + ['row_a'])
    m = roster_b.merge(roster_a, on=['plot_id', 'j'], suffixes=('', '_a'))
    repeat = (m['Quantity'].gt(0) & m['Quantity'].eq(m['Quantity_a']) & m['u'].eq(m['u_a'])
              & _planting_date_known(m['month'], m['year'])
              & _planting_date_known(m['month_a'], m['year_a'])
              & m['month'].eq(m['month_a']) & m['year'].eq(m['year_a']))
    return m.loc[repeat, cols + ['row_a']].reset_index(drop=True)


def _seed_visit_b_repeats(t, df4a, df4b, colmap):
    """``derive_seed_visit_b_repeat`` over one wave's two seed rosters.

    A repeat needs both rosters; with either absent there is nothing to pair."""
    if df4a is None or df4b is None:
        return derive_seed_visit_b_repeat(pd.DataFrame(), pd.DataFrame(
            columns=['plot_id', 'j', 'Quantity', 'u', 'month', 'year', 'row']))
    return derive_seed_visit_b_repeat(
        _seed_planting_roster(t, df4a, colmap.get('seed'), 'A'),
        _seed_planting_roster(t, df4b, colmap.get('seed_B'), 'B'))


def _seed_roster_paths(wave):
    """AGSEC4A / 4B of ``wave`` under ``countries_root()``, as the wave script reads them."""
    from lsms_library.paths import countries_root
    data = countries_root() / 'Uganda' / wave / 'Data'
    if wave == '2019-20':
        return data / 'Agric' / 'agsec4a.dta', data / 'Agric' / 'agsec4b.dta'
    return data / 'AGSEC4A.dta', data / 'AGSEC4B.dta'


def inputs_seed_visit_b_repeat(wave):
    """The AGSEC4B rows dropped as visit-B repeats (``rows: 0``), at ``(t, i)``.

    Every column of each dropped row under its original name, plus ``plot_id``
    and ``j`` as the builder keys them and the matching visit-A row of AGSEC4A
    as ``a4_row`` (its position) and ``a4_<column>`` for the planting month,
    year, quantity and unit.  Raw household ids (``i``), as the wave script
    writes them.  Re-reads the files through ``get_dataframe``.
    """
    if wave not in INPUT_COLMAPS:
        raise ValueError(f'Uganda plot_inputs is built for {sorted(INPUT_COLMAPS)}, not {wave!r}')
    path_a, path_b = _seed_roster_paths(wave)
    df4a = get_dataframe(str(path_a), convert_categoricals=False)
    df4b = get_dataframe(str(path_b), convert_categoricals=False)
    rep = _seed_visit_b_repeats(wave, df4a, df4b, INPUT_COLMAPS[wave])
    raw = df4b.iloc[rep['row'].to_numpy(dtype=int)].reset_index(drop=True)
    sa = INPUT_COLMAPS[wave]['seed']
    a_cols = [c for c in (*SEED_PLANTING.get(wave, {}).get('A', ()), sa.get('qty'), sa.get('unit')) if c]
    a = df4a.iloc[rep['row_a'].to_numpy(dtype=int)][a_cols].reset_index(drop=True)
    out = pd.concat([raw, a.add_prefix('a4_')], axis=1)
    sb = INPUT_COLMAPS[wave]['seed_B']
    out = out.assign(t=wave, i=_format_agsec_hhid(raw[sb['hhid']], wave).to_numpy(),
                     plot_id=rep['plot_id'].to_numpy(), j=rep['j'].to_numpy(),
                     a4_row=rep['row_a'].to_numpy(), source=path_b.name)
    return out.set_index(['t', 'i'])


# ---------------------------------------------------------------------------
# livestock  (GAP 4 — item-level livestock roster)
# ---------------------------------------------------------------------------
#
# One row per REPORTED species/herd a household owns, grain (t, i, animal).
# Source: the UNPS livestock roster (AGSEC6A large ruminants / AGSEC6B small
# ruminants / AGSEC6C poultry & other) that UGA_UNPS1.do:710-720 reads only to
# collapse to a single engaged-livestock y/n binary.  We keep the PRE-collapse
# roster and harmonise the animal type to the canonical SPECIES axis via the
# harmonize_species table (Code | Preferred Label).
#
# Reported item-level columns (missing-in-wave -> NaN):
#   HeadCount      head owned now              (q5 / q5a / q3a / s..q03a)
#   HeadAcquired   head bought to raise        (q12 / q13a / s..q13a)
#   HeadSold       head sold alive             (q14 / q14a / s..q14a)
#   ValuePerAnimal reported PER-HEAD value  (q6 'value if sold one today',
#                  2009-10/2010-11; q14b 's..q14b' 'avg value of each sold' for
#                  2011-12+ which dropped the sell-today question).  Both
#                  variants are per head, so the column is NOT additive.
# Herd value (= ValuePerAnimal x HeadCount), TLU, and the WB engaged-livestock binary
# (= groupby.any over these rows) are TRANSFORMATIONS, never stored here.
#
# Per-wave the animal type lives in different columns and two encodings:
#   * integer codes 1-42 (2010-11 6B/6C via q3, all of 2011-12+) -> harmonize_species
#   * label STRINGS (2009-10 all sections; 2010-11 6A q2) -> _species_string_map()
# The COLMAP 'type' entry names the column; 'type_kind' is 'code' or 'string'.

_SPECIES_TABLE = 'harmonize_species'


def _species_code_map():
    """Code (int 1-42) -> canonical species Preferred Label."""
    return _harmonized_codes(_SPECIES_TABLE)


# 2009-10 (all sections) and 2010-11 AGSEC6A carry the animal type as a label
# string with NO integer value labels.  Map those wave-specific strings to the
# same canonical species the integer codes resolve to.  Keys are lower-cased
# and whitespace-stripped; truncated UNPS strings ('backyard chicke', 'parent
# stock fo', 'geese and other', 'behives') are included verbatim.
_SPECIES_STRING_MAP = {
    # cattle / draft
    'calves': 'Cattle', 'bulls': 'Cattle', 'oxen': 'Cattle',
    'bulls and oxen': 'Cattle', 'heifer': 'Cattle', 'cows': 'Cattle',
    'heifer and cows': 'Cattle',
    'donkeys': 'Donkeys',
    'mules / horses': 'Horses', 'mules/horses': 'Horses', 'horses': 'Horses',
    # small ruminants
    'male goats': 'Goats', 'female goats': 'Goats',
    'male sheep': 'Sheep', 'female sheep': 'Sheep',
    'pigs': 'Pigs',
    # poultry & other (2009-10 strings, some truncated)
    'backyard chicke': 'Chicken', 'backyard chicken': 'Chicken',
    'parent stock fo': 'Chicken', 'parent stock for broilers': 'Chicken',
    'parent stock for layers': 'Chicken',
    'layers': 'Chicken', 'pullet chicken': 'Chicken', 'growers': 'Chicken',
    'broilers': 'Chicken',
    'turkeys': 'Other Poultry', 'ducks': 'Other Poultry',
    'geese and other': 'Other Poultry', 'geese and other birds': 'Other Poultry',
    'rabbits': 'Rabbits',
    'behives': 'Bees', 'beehives': 'Bees',
}


def _species_string_map():
    return dict(_SPECIES_STRING_MAP)


def livestock_for_wave(t, df6a, df6b, df6c, colmap):
    """Build canonical ``livestock`` for one Uganda UNPS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2013-14"``).
    df6a, df6b, df6c : pd.DataFrame | None
        Raw AGSEC6A (large ruminants) / AGSEC6B (small ruminants) /
        AGSEC6C (poultry & other) livestock-roster modules.  ``None``
        permitted (section absent in a wave).  Code-typed sections must
        be loaded with ``convert_categoricals=False`` (integer codes);
        string-typed sections (2009-10, 2010-11 6A) with
        ``convert_categoricals=True`` (label strings) -- the wave script
        loads each section with the kind its colmap declares.
    colmap : dict
        Per-section column maps keyed by ``'A'`` / ``'B'`` / ``'C'``.  Each
        value is a dict with keys:
            hhid       — household id column
            type       — animal-type column (int code or label string)
            type_kind  — 'code' (map via harmonize_species) | 'string'
                         (map via _species_string_map)
            headcount  — head owned now column (or None)
            acquired   — head bought column (or None)
            sold       — head sold column (or None)
            value      — reported per-head value column (or None)

    Returns
    -------
    pd.DataFrame indexed ``(t, i, animal)`` with Float64 columns
        ``HeadCount``, ``HeadAcquired``, ``HeadSold``, ``ValuePerAnimal``.
        One row per (household, species) -- duplicate species rows within
        a household (e.g. exotic + indigenous cattle, both mapping to
        'Cattle') are summed for the head columns and value-weighted-mean
        for ``ValuePerAnimal`` so the (t, i, animal) index is unique.  NO
        TLU, NO herd-value total, NO engaged binary (all transformations).
    """
    code_map = _species_code_map()
    str_map = _species_string_map()

    pieces = []
    for section, df6 in (('A', df6a), ('B', df6b), ('C', df6c)):
        if df6 is None or len(df6) == 0:
            continue
        cm = colmap.get(section)
        if cm is None:
            continue

        hh = _format_agsec_hhid(df6[cm['hhid']], t)

        # --- resolve canonical species ---
        tcol = cm['type']
        if tcol not in df6.columns:
            continue
        if cm.get('type_kind') == 'string':
            keys = df6[tcol].astype('string').str.strip().str.lower()
            animal = keys.map(lambda s: str_map.get(s, pd.NA) if pd.notna(s) else pd.NA)
        else:
            # Per-section integer-code overrides (for waves whose code scheme
            # diverges from the shared harmonize_species table -- e.g. the
            # 2010-11 AGSEC6B roster, whose codes 17/19/20/21 mean different
            # species than the 2011-12+ scheme baked into the table).
            ov = cm.get('code_overrides') or {}
            wmap = {**code_map, **ov}
            code = _to_int_code(df6[tcol])
            animal = code.map(lambda c: wmap.get(int(c), pd.NA) if pd.notna(c) else pd.NA)

        def _num(key):
            col = cm.get(key)
            if col and col in df6.columns:
                return pd.to_numeric(df6[col], errors='coerce')
            return pd.Series([pd.NA] * len(df6), index=df6.index, dtype='Float64')

        piece = pd.DataFrame({
            't':            t,
            'i':            hh.values,
            'animal':       animal.values,
            'HeadCount':    _num('headcount').values,
            'HeadAcquired': _num('acquired').values,
            'HeadSold':     _num('sold').values,
            'ValuePerAnimal': _num('value').values,
        })
        pieces.append(piece)

    cols = ['HeadCount', 'HeadAcquired', 'HeadSold', 'ValuePerAnimal']
    if not pieces:
        return pd.DataFrame(columns=cols)

    df = pd.concat(pieces, ignore_index=True)

    # Drop rows that carry no species label and rows with nothing reported
    # at all (empty roster placeholders).  A household line that lists a
    # species but reports zero/NaN everywhere is dropped (it did not own
    # that animal -- the roster pre-lists every species).
    df = df[df['animal'].notna()]
    for c in cols:
        df[c] = pd.to_numeric(df[c], errors='coerce')
    measure = ['HeadCount', 'HeadAcquired', 'HeadSold']
    # Keep a row when ANY head measure is a positive number (owned now,
    # bought, or sold).  ValuePerAnimal alone (a per-head price with no
    # head count) is not evidence of ownership.
    has_head = (df[measure].fillna(0) > 0).any(axis=1)
    df = df[has_head]

    # Collapse to (t, i, animal): the roster splits a species across
    # exotic/indigenous and age/sex lines; those are the SAME species for
    # this axis, so sum the head columns and take a head-weighted mean of
    # the reported ValuePerAnimal (NaN where no line reported a value).
    df['_w'] = df['HeadCount'].fillna(0)
    df['_vw'] = df['ValuePerAnimal'] * df['_w']
    grouped = df.groupby(['t', 'i', 'animal'], dropna=False)
    out = grouped[measure].sum(min_count=1)
    vw_sum = grouped['_vw'].sum(min_count=1)
    w_sum = grouped['_w'].sum(min_count=1)
    value = vw_sum / w_sum.where(w_sum > 0, pd.NA)
    # Fall back to a simple mean of reported values where head weights are
    # all zero/NaN but a value was nonetheless reported.
    plain = grouped['ValuePerAnimal'].mean()
    out['ValuePerAnimal'] = value.where(value.notna(), plain)

    for c in cols:
        out[c] = pd.to_numeric(out[c], errors='coerce').astype('Float64')
    return out


# Per-wave column maps for livestock_for_wave.  ``type`` is the animal-type
# column; ``type_kind`` 'code' (harmonize_species) or 'string'
# (_species_string_map).  ValuePerAnimal is the reported per-head value: the
# 'sell one today' question (q6) where the wave asks it (2009-10, 2010-11),
# else the 'average value of each sold' (q14b) for 2011-12+.
LIVESTOCK_COLMAPS = {
    '2009-10': {
        'A': {'hhid': 'HHID', 'type': 'a6aq2', 'type_kind': 'string',
              'headcount': 'a6aq5', 'acquired': 'a6aq12', 'sold': 'a6aq14', 'value': 'a6aq6'},
        'B': {'hhid': 'HHID', 'type': 'a6bq2', 'type_kind': 'string',
              'headcount': 'a6bq5', 'acquired': 'a6bq12', 'sold': 'a6bq14', 'value': 'a6bq6'},
        'C': {'hhid': 'HHID', 'type': 'a6cq2', 'type_kind': 'string',
              'headcount': 'a6cq5', 'acquired': 'a6cq12', 'sold': 'a6cq14', 'value': 'a6cq6'},
    },
    '2010-11': {
        # 6A carries the type as a string (a6aq2); 6B/6C carry the integer
        # 'Livestock code' (a6bq3 / a6cq3, codes 13-21 / 31-42).
        'A': {'hhid': 'HHID', 'type': 'a6aq3', 'type_kind': 'code',
              'headcount': 'a6aq5a', 'acquired': 'a6aq12', 'sold': 'a6aq14', 'value': 'a6aq6'},
        # 2010-11 AGSEC6B code scheme diverges from 2011-12+: codes 17/19/20/21
        # mean (17=Indigenous male goats, 19=Indigenous male sheep, 20=Indig.
        # female sheep, 21=Indig. male goats [dup]) -- overridden here so they
        # resolve to the right species despite the shared table's 2011-12+
        # meanings (17=Pigs, 19=Goats, 20/21=Sheep).  Codes 13-16/18 already
        # agree with the table.  No Pigs code in 2010-11 6B.
        'B': {'hhid': 'HHID', 'type': 'a6bq3', 'type_kind': 'code',
              'headcount': 'a6bq5a', 'acquired': 'a6bq12', 'sold': 'a6bq14', 'value': 'a6bq6',
              'code_overrides': {17: 'Goats', 19: 'Sheep', 20: 'Sheep', 21: 'Goats'}},
        'C': {'hhid': 'HHID', 'type': 'a6cq3', 'type_kind': 'code',
              'headcount': 'a6cq5a', 'acquired': 'a6cq12', 'sold': 'a6cq14', 'value': 'a6cq6'},
    },
    '2011-12': {
        'A': {'hhid': 'HHID', 'type': 'lvstid', 'type_kind': 'code',
              'headcount': 'a6aq3a', 'acquired': 'a6aq13a', 'sold': 'a6aq14a', 'value': 'a6aq14b'},
        'B': {'hhid': 'HHID', 'type': 'lvstid', 'type_kind': 'code',
              'headcount': 'a6bq3a', 'acquired': 'a6bq13a', 'sold': 'a6bq14a', 'value': 'a6bq14b'},
        'C': {'hhid': 'HHID', 'type': 'lvstid', 'type_kind': 'code',
              'headcount': 'a6cq3a', 'acquired': 'a6cq13a', 'sold': 'a6cq14a', 'value': 'a6cq14b'},
    },
    '2013-14': {
        'A': {'hhid': 'HHID', 'type': 'LiveStockID', 'type_kind': 'code',
              'headcount': 'a6aq3a', 'acquired': 'a6aq13a', 'sold': 'a6aq14a', 'value': 'a6aq14b'},
        'B': {'hhid': 'HHID', 'type': 'ALiveStock_Small_ID', 'type_kind': 'code',
              'headcount': 'a6bq3a', 'acquired': 'a6bq13a', 'sold': 'a6bq14a', 'value': 'a6bq14b'},
        'C': {'hhid': 'HHID', 'type': 'APCode', 'type_kind': 'code',
              'headcount': 'a6cq3a', 'acquired': 'a6cq13a', 'sold': 'a6cq14a', 'value': 'a6cq14b'},
    },
    '2015-16': {
        'A': {'hhid': 'HHID', 'type': 'LiveStockID', 'type_kind': 'code',
              'headcount': 'a6aq3a', 'acquired': 'a6aq13a', 'sold': 'a6aq14a', 'value': 'a6aq14b'},
        'B': {'hhid': 'HHID', 'type': 'ALiveStock_Small_ID', 'type_kind': 'code',
              'headcount': 'a6bq3a', 'acquired': 'a6bq13a', 'sold': 'a6bq14a', 'value': 'a6bq14b'},
        'C': {'hhid': 'HHID', 'type': 'APCode', 'type_kind': 'code',
              'headcount': 'a6cq3a', 'acquired': 'a6cq13a', 'sold': 'a6cq14a', 'value': 'a6cq14b'},
    },
    '2018-19': {
        'A': {'hhid': 'hhid', 'type': 'LiveStockID', 'type_kind': 'code',
              'headcount': 's6aq03a', 'acquired': 's6aq13a', 'sold': 's6aq14a', 'value': 's6aq14b'},
        'B': {'hhid': 'hhid', 'type': 'ALiveStock_Small_ID', 'type_kind': 'code',
              'headcount': 's6bq03a', 'acquired': 's6bq13a', 'sold': 's6bq14a', 'value': 's6bq14b'},
        'C': {'hhid': 'hhid', 'type': 'APCode', 'type_kind': 'code',
              'headcount': 's6cq03a', 'acquired': 's6cq13a', 'sold': 's6cq14a', 'value': 's6cq14b'},
    },
    '2019-20': {
        'A': {'hhid': 'hhid', 'type': 'LiveStockID', 'type_kind': 'code',
              'headcount': 's6aq03a', 'acquired': 's6aq13a', 'sold': 's6aq14a', 'value': 's6aq14b'},
        'B': {'hhid': 'hhid', 'type': 'ALiveStock_Small_ID', 'type_kind': 'code',
              'headcount': 's6bq03a', 'acquired': 's6bq13a', 'sold': 's6bq14a', 'value': 's6bq14b'},
        'C': {'hhid': 'hhid', 'type': 'APCode', 'type_kind': 'code',
              'headcount': 's6cq03a', 'acquired': 's6cq13a', 'sold': 's6cq14a', 'value': 's6cq14b'},
    },
}


def _anthro_num(series, length):
    """Coerce an anthropometry measure column to Float64, treating
    non-positive sentinels (0 / negatives) as missing.

    Uganda's GSEC6 anthropometry records 0.0 in the height columns where
    a child was measured on the OTHER height instrument (lying vs.
    standing), and the WB cleaning code (UGA_UNPS{1..8}.do) treats those
    as ``.`` before feeding ``zscore06``.  Weight/height/MUAC are strictly
    positive physical quantities, so a 0 or negative reading is an absent
    or invalid measurement, not a real value.
    """
    if series is None:
        return pd.Series([pd.NA] * length, dtype='Float64')
    v = pd.to_numeric(series, errors='coerce')
    v = v.where(v > 0, other=pd.NA)
    return v.astype('Float64')


def anthropometry_for_wave(t, df, colmap):
    """Build the canonical ``anthropometry`` table for one Uganda UNPS wave.

    Item-level, individual-grain ``(t, i, pid)``.  Carries ONLY the
    REPORTED body measures the GSEC6 anthropometry module records:

        Weight     — kg            (q27 / q27a / s6q27a)
        Height     — cm            (lying-down q28a/s6q28a2 preferred,
                                    falling back to standing q28b/s6q28b2,
                                    matching the WB ``gen height = ...;
                                    replace height = ...b if height==.``)
        MUAC       — mid-upper-arm circumference, cm  (NaN for Uganda —
                     no UNPS wave records arm circumference; the column is
                     declared for cross-country schema parity only)
        Age_months — child age in months as recorded by the survey
                     (q04 / q4; <NA> in 2018-19 / 2019-20, which dropped
                     the in-module age-in-months question — the WB code
                     sets ``age_months=.`` for those waves and derives the
                     child age from the roster instead)

    NO z-scores (haz06/waz06/whz06/bmiz06), NO wasting/stunting: those are
    WHO-2006 reference-population TRANSFORMS computed at query time, never
    stored.  Sex is NOT carried here — the GSEC6 module records only the
    caregiver's relationship, not the child's sex; the child's ``Sex``
    (and integer ``Age``) join from ``household_roster`` on the shared
    ``(t, i, pid)`` key.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2009-10"``).
    df : pd.DataFrame
        Raw GSEC6 anthropometry module for the wave.
    colmap : dict
        Column map with keys ``hhid``, ``pid``, ``weight``,
        ``height_lying``, ``height_standing``, ``age_months`` (any of the
        measure keys may be ``None`` when the wave lacks that column).

    Returns
    -------
    pd.DataFrame indexed ``(t, i, pid)`` with Float64 columns
        ``Weight``, ``Height``, ``MUAC``, ``Age_months``.  One row per
        measured individual: a roster line is kept only when AT LEAST ONE
        of Weight / Height is reported (the module pre-lists every child,
        and rows with no measurement at all are empty placeholders).
    """
    n = len(df)
    hh = df[colmap['hhid']].apply(format_id)
    pid = df[colmap['pid']].apply(format_id)

    weight = _anthro_num(df.get(colmap.get('weight')), n)

    lying = _anthro_num(df.get(colmap.get('height_lying')), n)
    standing = _anthro_num(df.get(colmap.get('height_standing')), n)
    # Lying-down length is recorded for the youngest children; standing
    # height for older ones.  Prefer whichever is present (lying first,
    # mirroring the WB ``gen height = ...a; replace = ...b if height==.``).
    height = lying.where(lying.notna(), standing)

    muac = _anthro_num(df.get(colmap.get('muac')), n)

    age_months = _anthro_num(df.get(colmap.get('age_months')), n)

    out = pd.DataFrame({
        't':          t,
        'i':          hh.values,
        'pid':        pid.values,
        'Weight':     weight.values,
        'Height':     height.values,
        'MUAC':       muac.values,
        'Age_months': age_months.values,
    })

    # Keep only rows that carry at least one body measure.
    has_measure = out['Weight'].notna() | out['Height'].notna() | out['MUAC'].notna()
    out = out[has_measure]

    # Drop rows missing an id (cannot key into the roster).
    out = out[out['i'].notna() & out['pid'].notna()]

    # A roster may list a child twice (e.g. re-measured); keep the row with
    # the most non-null measures so the (t, i, pid) index is unique.
    out['_nn'] = out[['Weight', 'Height', 'MUAC', 'Age_months']].notna().sum(axis=1)
    out = (out.sort_values('_nn', ascending=False)
              .drop_duplicates(['t', 'i', 'pid'])
              .drop(columns='_nn'))

    out = out.set_index(['t', 'i', 'pid'])
    for c in ['Weight', 'Height', 'MUAC', 'Age_months']:
        out[c] = pd.to_numeric(out[c], errors='coerce').astype('Float64')
    return out


# Per-wave column maps for anthropometry_for_wave.  Source files / variable
# names from the GSEC6 anthropometry module, confirmed against the actual
# .dta via get_dataframe (Stata is case-insensitive but pandas is not, so
# the casing below is the real on-disk casing, NOT the WB .do casing):
#   2009-10  GSEC6.dta      weight h6q27   height h6q28a/b   age h6q04
#   2010-11  GSEC6.dta      weight h6q27   height h6q28a/b   age h6q4
#   2011-12  GSEC6A.dta     weight h6q27   height h6q28a/b   age h6q4
#   2013-14  GSEC6_1.dta    weight h6q27a  height h6q28a/b   age h6q4
#   2015-16  gsec6_1.dta    weight h6q27a  height h6q28a/b   age h6q4
#   2018-19  GSEC6_5.dta    weight s6q27a  height s6q28a2/b2 (no in-module age)
#   2019-20  HH/gsec6_5.dta weight s6q27a  height s6q28a2/b2 (no in-module age)
# No UNPS wave records MUAC (arm circumference); 'muac' is therefore None
# everywhere and Uganda's MUAC column is NaN throughout.
ANTHRO_COLMAPS = {
    '2009-10': {'hhid': 'HHID', 'pid': 'PID', 'weight': 'h6q27',
                'height_lying': 'h6q28a', 'height_standing': 'h6q28b',
                'muac': None, 'age_months': 'h6q04'},
    '2010-11': {'hhid': 'HHID', 'pid': 'PID', 'weight': 'h6q27',
                'height_lying': 'h6q28a', 'height_standing': 'h6q28b',
                'muac': None, 'age_months': 'h6q4'},
    '2011-12': {'hhid': 'HHID', 'pid': 'PID', 'weight': 'h6q27',
                'height_lying': 'h6q28a', 'height_standing': 'h6q28b',
                'muac': None, 'age_months': 'h6q4'},
    '2013-14': {'hhid': 'HHID', 'pid': 'PID', 'weight': 'h6q27a',
                'height_lying': 'h6q28a', 'height_standing': 'h6q28b',
                'muac': None, 'age_months': 'h6q4'},
    '2015-16': {'hhid': 'hhid', 'pid': 'pid', 'weight': 'h6q27a',
                'height_lying': 'h6q28a', 'height_standing': 'h6q28b',
                'muac': None, 'age_months': 'h6q4'},
    '2018-19': {'hhid': 'hhid', 'pid': 'PID', 'weight': 's6q27a',
                'height_lying': 's6q28a2', 'height_standing': 's6q28b2',
                'muac': None, 'age_months': None},
    '2019-20': {'hhid': 'hhid', 'pid': 'pid', 'weight': 's6q27a',
                'height_lying': 's6q28a2', 'height_standing': 's6q28b2',
                'muac': None, 'age_months': None},
}

# Per-wave anthropometry source file (relative to the wave's _/ dir).
ANTHRO_FILES = {
    '2009-10': '../Data/GSEC6.dta',
    '2010-11': '../Data/GSEC6.dta',
    '2011-12': '../Data/GSEC6A.dta',
    '2013-14': '../Data/GSEC6_1.dta',
    '2015-16': '../Data/gsec6_1.dta',
    '2018-19': '../Data/GSEC6_5.dta',
    '2019-20': '../Data/HH/gsec6_5.dta',
}


# ---------------------------------------------------------------------------
# plot_labor  (GAP 3 — item-level plot-labor person-days)
# ---------------------------------------------------------------------------
#
# One row per REPORTED labor source on a plot-season, grain
# (t, i, plot, source, season).  Source: the AGSEC3A (visit A) / AGSEC3B
# (visit B) plot-input modules -- the SAME files plot_inputs reads -- whose
# labor block the WB code (UGA_UNPS1.do:467-509, and the corresponding block
# in UNPS2..8) reads only to build the per-parcel SUM columns
# total_labor_days / total_family_labor_days / total_hired_labor_days and the
# median-wage hired_labor_value.  We keep the PRE-collapse REPORTED rows:
#   PersonDays  -- reported person-days of that source on the plot-season
#                  (NaN on a wage-only HIRED row: wage reported, no days)
#   Wage        -- reported cash paid to HIRED labor (NaN for family/other)
# The WB sums and median-wage valuation are TRANSFORMATIONS, never stored here
# (total_labor_days = groupby(['t','i']).PersonDays.sum(); hired_labor_value =
# median-wage x hired PersonDays).
#
# ``source`` is a tiny controlled vocabulary emitted directly by this builder
# (no per-wave code lookup needed) -- the three canonical labels below.  It is
# NOT a categorical_mapping table because the builder assigns the label, it is
# not decoded from a raw survey code.
LABOR_SOURCES = ('family', 'hired', 'other')

# ``season`` is carried in the grain (mirroring crop_production) because the
# SAME (hhid-parcel-plot) plot id appears in BOTH AGSEC3A and AGSEC3B for ~64%
# of plots, and the labor question is asked per plot-SEASON.  Collapsing the
# two seasons into one (plot, source) row would require summing across seasons
# -- a transformation.  Keeping ``season`` in {A, B} preserves the reported
# per-plot-season rows.  ``plot`` itself is the bare hhid-parcel-plot (no
# season suffix) so a plot_labor row joins crop_production / plot_inputs /
# plot_features on (t, i, plot) [+ season for crop_production].

# Per-wave column maps for plot_labor_for_wave.  Three questionnaire vintages:
#
#   2009-10 / 2010-11 (UNPS1/2):
#     family  q39  (single cell, person-days)   gate used q38 (q38==0 -> 0)
#     hired   q42a/q42b/q42c (man/woman/child)  gate hired-flag q41 (q41==2 -> 0)
#     wage    q43
#   2011-12 (UNPS3):
#     family  q32  (single cell)                no separate gate
#     hired   q35a/q35b/q35c                     gate q34 (q34==2 -> 0)
#     wage    q36
#     other   q47/q48/q49 (exchange man/woman/child days)  [only this wave]
#   2013-14 / 2015-16 (UNPS4/5):
#     family  q33a_1 .. q33e_1 (up to 5 family-worker day cells)  no gate
#     hired   q35a/q35b/q35c                     gate q34 (q34==2 -> 0)
#     wage    q36
#   2018-19 (UNPS7):
#     family  ABSENT  (the WB code sets total_family_labor_days = .)
#     hired   s3aq35a/b/c                        gate s3aq34 (==2 -> 0)
#     wage    s3aq36
#     season B: the AGSEC3B labor block is not present (only s3bq35b), so no
#               season-B labor rows are emitted for this wave.
#   2019-20 (UNPS8):
#     family  a SEPARATE per-member roster per visit, Data1/Agric/AGSEC3A_1 /
#             AGSEC3B_1 (``family_roster``; GH #2142): one row per (plot,
#             household member), gate s3aq33 / s3bq33 (1 Yes / 2 No -> 0),
#             days s3aq33_1 / s3bq33_1, summed over members per plot.  Until
#             #2142 this comment said the roster was not in-repo and no family
#             rows were emitted; both rosters had been tracked all along.
#     hired   s3aq35a/b/c                        gate s3aq34 (==2 -> 0)
#     wage    s3aq36
#
# Prefix is the only season-B difference (a3aq->a3bq, s3aq->s3bq) except the
# 2011-12 "other" cells, which are upper-case A3AQ47.. / A3BQ47.. in the raw
# .dta.  Each season sub-map names: hhid/parcel/plot id columns, the family
# day cell(s) (``family`` -> list), the hired day cells (``hired`` -> list) +
# its used-flag (``hired_flag``), the ``wage`` cell, and the optional ``other``
# day cells (``other`` -> list).  ``family_roster`` (2019-20 only) names the
# columns of a separate per-member family roster instead of ``family``; the
# two are never declared together.  A missing key means that source is not
# recorded for that wave/season.
LABOR_COLMAPS = {
    '2009-10': {
        'A': {'hhid': 'HHID', 'parcel': 'a3aq1', 'plot': 'a3aq3',
              'family': ['a3aq39'], 'family_flag': 'a3aq38',
              'hired': ['a3aq42a', 'a3aq42b', 'a3aq42c'], 'hired_flag': 'a3aq41',
              'wage': 'a3aq43'},
        'B': {'hhid': 'HHID', 'parcel': 'a3bq1', 'plot': 'a3bq3',
              'family': ['a3bq39'], 'family_flag': 'a3bq38',
              'hired': ['a3bq42a', 'a3bq42b', 'a3bq42c'], 'hired_flag': 'a3bq41',
              'wage': 'a3bq43'},
    },
    '2010-11': {
        'A': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
              'family': ['a3aq39'], 'family_flag': 'a3aq38',
              'hired': ['a3aq42a', 'a3aq42b', 'a3aq42c'], 'hired_flag': 'a3aq41',
              'wage': 'a3aq43'},
        'B': {'hhid': 'HHID', 'parcel': 'prcid', 'plot': 'pltid',
              'family': ['a3bq39'], 'family_flag': 'a3bq38',
              'hired': ['a3bq42a', 'a3bq42b', 'a3bq42c'], 'hired_flag': 'a3bq41',
              'wage': 'a3bq43'},
    },
    '2011-12': {
        'A': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'family': ['a3aq32'],
              'hired': ['a3aq35a', 'a3aq35b', 'a3aq35c'], 'hired_flag': 'a3aq34',
              'wage': 'a3aq36',
              'other': ['A3AQ47', 'A3AQ48', 'A3AQ49']},
        'B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'family': ['a3bq32'],
              'hired': ['a3bq35a', 'a3bq35b', 'a3bq35c'], 'hired_flag': 'a3bq34',
              'wage': 'a3bq36',
              'other': ['A3BQ47', 'A3BQ48', 'A3BQ49']},
    },
    '2013-14': {
        'A': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'family': ['a3aq33a_1', 'a3aq33b_1', 'a3aq33c_1', 'a3aq33d_1', 'a3aq33e_1'],
              'hired': ['a3aq35a', 'a3aq35b', 'a3aq35c'], 'hired_flag': 'a3aq34',
              'wage': 'a3aq36'},
        'B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'family': ['a3bq33a_1', 'a3bq33b_1', 'a3bq33c_1', 'a3bq33d_1', 'a3bq33e_1'],
              'hired': ['a3bq35a', 'a3bq35b', 'a3bq35c'], 'hired_flag': 'a3bq34',
              'wage': 'a3bq36'},
    },
    '2015-16': {
        'A': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'family': ['a3aq33a_1', 'a3aq33b_1', 'a3aq33c_1', 'a3aq33d_1', 'a3aq33e_1'],
              'hired': ['a3aq35a', 'a3aq35b', 'a3aq35c'], 'hired_flag': 'a3aq34',
              'wage': 'a3aq36'},
        'B': {'hhid': 'HHID', 'parcel': 'parcelID', 'plot': 'plotID',
              'family': ['a3bq33a_1', 'a3bq33b_1', 'a3bq33c_1', 'a3bq33d_1', 'a3bq33e_1'],
              'hired': ['a3bq35a', 'a3bq35b', 'a3bq35c'], 'hired_flag': 'a3bq34',
              'wage': 'a3bq36'},
    },
    '2018-19': {
        # No family-labor cells; season-B labor block absent (only s3bq35b).
        'A': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'hired': ['s3aq35a', 's3aq35b', 's3aq35c'], 'hired_flag': 's3aq34',
              'wage': 's3aq36'},
    },
    '2019-20': {
        # Family labor lives in separate per-member rosters, Data1/Agric/
        # AGSEC3A_1 and AGSEC3B_1 (GH #2142), passed as ``family_rosters``.
        'A': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'hired': ['s3aq35a', 's3aq35b', 's3aq35c'], 'hired_flag': 's3aq34',
              'wage': 's3aq36',
              'family_roster': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                                'worker': 'fam_labour__id',
                                'flag': 's3aq33', 'days': 's3aq33_1'}},
        'B': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
              'hired': ['s3bq35a', 's3bq35b', 's3bq35c'], 'hired_flag': 's3bq34',
              'wage': 's3bq36',
              'family_roster': {'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
                                'worker': 'fam_labour_3b__id',
                                'flag': 's3bq33', 'days': 's3bq33_1'}},
    },
}


def _gated_persondays(df, cols, flag_col, no_code):
    """Person-days of one gated labour question under rule (c), with the row's key.

    ``labor_days.member_day_sum`` of the REPORTED day cells: NaN where every
    cell is missing (Stata ``egen rowtotal(), missing``), otherwise their sum.
    The cells are the survey's own disaggregation of a SINGLE labour question
    (man / woman / child, or per family worker), so the sum is the reported
    person-day quantity that question measures, NOT a cross-row or cross-plot
    aggregate (those stay in transformations).

    The gate (``flag_col == no_code``: the hire question, 2 = No, in every
    wave; the 2009-10 / 2010-11 family worker count ``q38``, 0 = nobody)
    fills 0 only where every day cell is blank; that 0 carries
    ``::plot_labor::gate-zero``.  A No followed by a positive day count is
    served at the reported count and keyed ``::plot_labor::gate-overruled``; a
    No followed by a recorded 0 is served 0 with no gate key.  Hire gate:
    ruling A1 (c), 2026-12-19, GH #2115 (13 plot-visits, all 2009-10, 144
    days, were served 0 before).  Family gate: ruling Q1 (b), 2026-12-20 (18
    plot-visits, all 2009-10, 581 days, were served 0 before).  A missing or
    off-scheme flag is not No (GH #1250: Stata's ``flag==code`` is false for
    a missing flag; ``_to_int_code``'s ``<NA>`` is filled False here, never
    read as No).  Without ``flag_col`` nothing is gated.  The hired Wage is
    never gated.

    Where the question has more than one day cell (man / woman / child, or
    the five family-worker cells) a served day count is also keyed
    ``::plot_labor::member-day-sum`` (GH #2142, ruling U3).  Returns ``(days,
    derivation)`` aligned to *df*.
    """
    from lsms_library.labor_days import derivation_keys, gate_days
    present = [c for c in cols if c in df.columns]
    if not present:
        return (pd.Series([np.nan] * len(df), index=df.index),
                pd.Series(pd.NA, index=df.index, dtype='string'))
    block = df[present].apply(lambda s: pd.to_numeric(s, errors='coerce'))
    if flag_col is not None and flag_col in df.columns:
        said_no = (_to_int_code(df[flag_col]) == no_code).fillna(False).astype(bool)
    else:
        said_no = pd.Series(False, index=df.index)
    days, gate_zero, overruled = gate_days(block, said_no)
    keys = derivation_keys(days.notna(), summed=len(cols) > 1,
                           gate_zero=gate_zero, overruled=overruled)
    return days, keys


def _labor_source_reference(source_path, wave):
    """Bind a loader's literal path to one declared sidecar, never raw bytes.

    The generic source_fingerprint permits raw fallback. Constructed labor
    observations instead require a single matching DVC output (ledger §5).
    """
    from pathlib import Path
    import hashlib
    import re
    import yaml
    from lsms_library.paths import countries_root

    if not isinstance(source_path, (str, Path)) or not str(source_path).strip():
        raise ValueError('Uganda missing-plot labor requires an explicit source path')
    path = Path(source_path).resolve()
    try:
        declared = path.relative_to(countries_root().resolve()).as_posix()
    except ValueError as error:
        raise ValueError('Uganda labor source must be in the declared countries tree') from error
    if not declared.startswith(f'Uganda/{wave}/Data/'):
        raise ValueError('Uganda labor source path does not match the wave')
    sidecar = path.with_name(path.name + '.dvc')
    try:
        content = sidecar.read_bytes()
        metadata = yaml.safe_load(content)
        outs = metadata['outs']
        if (len(outs) != 1 or outs[0]['path'] != path.name
                or not re.fullmatch(r'[0-9a-f]{32}', outs[0]['md5'])):
            raise ValueError('ambiguous or invalid DVC output')
    except (OSError, KeyError, TypeError, ValueError, yaml.YAMLError) as error:
        raise ValueError('Uganda missing-plot labor requires one matching DVC sidecar') from error
    return f'{declared}@dvc:{path.name}:{hashlib.sha256(content).hexdigest()}'


def _family_roster_days(t, season, roster, rc):
    """Family person-days per plot from a per-member roster (GH #2142).

    2019-20 moved the family-labor question out of AGSEC3A / 3B into a roster
    with one row per (plot, household member): gate ``rc['flag']`` ("did this
    member work on the plot?", 1 Yes / 2 No) and days ``rc['days']``.  Each
    member's value follows rule (c) (``labor_days.gate_days``, rulings A1 and
    Q1, GH #2115): a "No" over a blank day cell is a gate-implied 0, a "No"
    beside a positive day count is served at that count (none in the held
    release), and a member with neither a gate answer nor days is missing
    (GH #1250).  The plot's value is the SUM over its members with
    ``min_count=1``: the members' cells are the disaggregated cells of ONE
    family-labor question, exactly as the five ``q33a_1 .. q33e_1`` cells of
    2013-14 / 2015-16 are summed.  A plot whose members are all missing is
    not served; a plot mixing answered and missing members serves the
    answered members' total.

    ``Derivation`` (GH #2142 ruling U3; GH #2115 rulings Q2 (b) and Q6,
    2026-12-20): every served sum is ``::plot_labor::member-day-sum``.  A
    served plot whose 0 is made of gate-implied zeros alone -- at least one
    member said "No" over a blank day cell, and no member has a recorded day
    count -- also carries ``::plot_labor::gate-zero``: the plots whose every
    member said "No" (158 in visit A, 201 in B; ruling Q2) and those whose
    "No" members sit beside members with neither a gate answer nor days (2
    in A, 3 in B; ruling Q6).  A plot with a member's "No" beside positive
    days carries ``::plot_labor::gate-overruled`` with the sum.

    A member who answers "Yes, worked" with no day count is not a zero.  Where
    such a member's plot has no member reporting a day count, this function
    returns the plot with ``PersonDays`` NA, never with the 0 its "No" members
    would sum to (PR #2170 review).  The API does not serve that row: a
    family row has no ``Wage``, so ``Country._finalize_result``'s
    ``dropna(how='all')`` removes it, and the plot is absent, as an all-blank
    plot is.  Where another member does report days, the plot serves that
    total, which is then a lower bound.

    Every roster plot is served on its own key, including plots with no row in
    that visit's AGSEC3A / 3B.  Refuses (``ValueError``) a roster row with a
    missing plot or member key, or two rows for one (plot, member): either
    would make the sum ambiguous.
    """
    keys = [rc['hhid'], rc['parcel'], rc['plot'], rc['worker']]
    absent = [c for c in keys + [rc['flag'], rc['days']] if c not in roster.columns]
    if absent:
        raise CropColmapError(
            f"LABOR_COLMAPS[{t!r}][{season!r}]['family_roster'] names {absent}, "
            f"which the family roster does not carry.")
    if roster[keys].isna().any().any():
        raise ValueError(f'Uganda {t} family roster {season}: a row has no plot '
                         f'or member key (GH #2142)')
    if roster.duplicated(keys).any():
        raise ValueError(f'Uganda {t} family roster {season}: '
                         f'{int(roster.duplicated(keys).sum())} duplicate '
                         f'(plot, member) rows (GH #2142)')
    hh = _format_agsec_hhid(roster[rc['hhid']], t)
    plot_id = _plot_key(hh, roster[rc['parcel']].apply(format_id),
                        roster[rc['plot']].apply(format_id))
    if plot_id.eq('unknown_plot').any():
        raise ValueError(f'Uganda {t} family roster {season}: a row has no '
                         f'plot key (GH #2142)')
    from lsms_library.derivations import union_keys
    from lsms_library.labor_days import (GATE_OVERRULED, GATE_ZERO,
                                         MEMBER_DAY_SUM, gate_days)
    flag = _to_int_code(roster[rc['flag']])
    raw_days = pd.to_numeric(roster[rc['days']], errors='coerce')
    member, gate_zero, overruled = gate_days(
        raw_days.to_frame(), (flag == 2).fillna(False).astype(bool))
    # A recorded day count, whatever the gate says (reported days win).
    has_days = raw_days.notna().to_numpy()
    # 1 = "Yes, worked": a worker whose days were not recorded.
    yes_no_days = (flag == 1).fillna(False).to_numpy(dtype=bool) & ~has_days
    grouped = pd.DataFrame({'i': hh.to_numpy(), 'plot_id': plot_id.to_numpy(),
                            'PersonDays': member.to_numpy(dtype=float),
                            'has_days': has_days, 'yes_no_days': yes_no_days,
                            'gate_zero': gate_zero.to_numpy(dtype=bool),
                            'overruled': overruled.to_numpy(dtype=bool)}
                           ).groupby(['i', 'plot_id'], sort=True)
    total = grouped['PersonDays'].sum(min_count=1)
    unknown = grouped['yes_no_days'].any() & ~grouped['has_days'].any()
    keep = total.notna() | unknown
    # Rulings Q2 / Q6: a 0 summed from gate zeros alone (no recorded day).
    plots = pd.DataFrame({'PersonDays': total.mask(unknown),
                          'gate_only': (grouped['gate_zero'].any()
                                        & ~grouped['has_days'].any()),
                          'overruled': grouped['overruled'].any()})[keep]
    served = plots['PersonDays'].notna()
    key = pd.Series(pd.NA, index=plots.index, dtype='string')
    key[served] = MEMBER_DAY_SUM
    key[served & plots['gate_only']] = union_keys([GATE_ZERO, MEMBER_DAY_SUM])
    key[served & plots['overruled']] = union_keys([GATE_OVERRULED, MEMBER_DAY_SUM])
    days = plots.assign(Derivation=key).reset_index()
    return pd.DataFrame({
        't': t,
        'i': days['i'].to_numpy(),
        'plot_id': days['plot_id'].to_numpy(),
        'source': 'family',
        'season': season,
        'labor_obs': 'unresolved_observation',
        'PersonDays': days['PersonDays'].to_numpy(),
        'Wage': np.full(len(days), np.nan),
        'Derivation': pd.array(days['Derivation'].to_numpy(), dtype='string'),
    })


def plot_labor_for_wave(t, df3a, df3b, colmap, *, source_refs=None,
                        family_rosters=None):
    """Build canonical ``plot_labor`` for one Uganda UNPS wave.

    Parameters
    ----------
    t : str
        Wave id (e.g. ``"2011-12"``).
    df3a, df3b : pd.DataFrame | None
        Raw AGSEC3A (visit A) / AGSEC3B (visit B) plot-input modules,
        loaded with ``convert_categoricals=False`` so code columns carry
        integer codes.  ``None`` permitted (season absent).
    colmap : dict
        Per-wave column map; see ``LABOR_COLMAPS``.

    source_refs : dict, optional
        Literal source paths keyed by season, exactly as passed to the loader.
        Only eligible source-missing-plot records require a unique DVC sidecar.
        Their labor_obs is a release-qualified original zero-based row position;
        known plots keep unresolved_observation and the legacy max reducer.
    family_rosters : dict, optional
        Per-member family-labor rosters keyed by season (``'A'`` / ``'B'``),
        read through ``colmap[season]['family_roster']`` by
        ``_family_roster_days`` (2019-20's AGSEC3A_1 / AGSEC3B_1, GH #2142).
        A season whose map declares no ``family_roster`` must not be passed
        one, and a map may not declare both ``family`` and ``family_roster``.

    Returns
    -------
    pd.DataFrame indexed by ``(t, i, plot_id, source, season, labor_obs)`` with REPORTED
    columns ``PersonDays`` (Float64) and ``Wage`` (Float64, hired rows only;
    NaN for family/other), and ``Derivation`` (string: the registry key of a
    constructed ``PersonDays``, NA on a reported one; GH #2115, #2142). Known plots retain one max-reduced row per
    (plot, source, season), with ``labor_obs=unresolved_observation``. Eligible
    source-missing plots retain each original source observation in ``labor_obs``.
    Eligibility requires reported PersonDays or, for HIRED rows, a reported
    ``Wage`` (zero included) even when PersonDays is NaN. Such a
    wage-only row is served with ``PersonDays`` NaN, not 0 (@ligon, 2026-10-23,
    GH #1250 follow-up), following Malawi's ``_plot_labor_block``
    (``Malawi/_/malawi.py:3766-3767``), which keeps a hired row on its wage
    alone.  Malawi's rule also drops ``PersonDays == 0`` rows; that half is
    NOT adopted here: a "No" flag's zero is served (keyed
    ``::plot_labor::gate-zero`` where every day cell is blank, GH #2115).
    """
    pieces = []
    for season, df3 in (('A', df3a), ('B', df3b)):
        if df3 is None or len(df3) == 0:
            continue
        cm = (colmap or {}).get(season)
        if not cm:
            continue
        hh = _format_agsec_hhid(df3[cm['hhid']], t)
        parcel = df3[cm['parcel']].apply(format_id)
        plot = (df3[cm['plot']].apply(format_id)
                if cm.get('plot') and cm['plot'] in df3.columns
                else pd.Series([''] * len(df3), index=df3.index))
        plot_id = _plot_key(hh, parcel, plot)

        # Reported person-days per source (one Series each, aligned to df3),
        # and each row's Derivation key (GH #2115, #2142).
        source_days, source_keys = {}, {}
        if cm.get('family'):
            # 2009-10 / 2010-11 gate the single family cell q39 on the worker
            # count q38 (0 = nobody); later waves have no family gate.
            source_days['family'], source_keys['family'] = _gated_persondays(
                df3, cm['family'], cm.get('family_flag'), no_code=0)
        if cm.get('hired'):
            source_days['hired'], source_keys['hired'] = _gated_persondays(
                df3, cm['hired'], cm.get('hired_flag'), no_code=2)
        if cm.get('other'):
            # 2011-12 exchange labour: three cells, no gate.
            source_days['other'], source_keys['other'] = _gated_persondays(
                df3, cm['other'], None, no_code=None)

        # Reported hired wage (cash paid to hired labor).
        wage = (pd.to_numeric(df3[cm['wage']], errors='coerce')
                if cm.get('wage') and cm['wage'] in df3.columns
                else pd.Series([np.nan] * len(df3), index=df3.index))

        for source, days in source_days.items():
            # Ledger GH1120 §§2–4: the gate stays GH1250's. Capture the row
            # coordinate on the full raw frame, before selecting eligible rows.
            eligible = days.notna()
            if source == 'hired':
                eligible = eligible | wage.notna()
            missing = plot_id.eq('unknown_plot') & eligible
            ref = (_labor_source_reference((source_refs or {}).get(season), t)
                   if missing.any() else None)
            observation = _missing_plot_observations(
                df3, plot_id.where(eligible, 'unresolved_plot'), ref)
            piece = pd.DataFrame({
                't': t,
                'i': hh.values,
                'plot_id': plot_id.values,
                'source': source,
                'season': season,
                'labor_obs': observation.values,
                'PersonDays': days.values,
                'Wage': (wage.values if source == 'hired'
                         else np.full(len(df3), np.nan)),
                'Derivation': (source_keys[source].values if source in source_keys
                               else pd.array([pd.NA] * len(df3), dtype='string')),
            })
            # Keep rows with a reported person-day value (drop the
            # question-not-asked NaNs); a plot with 0 reported days for a
            # source that WAS asked is a genuine reported zero and stays.
            # A HIRED row is also kept on a reported Wage alone, with
            # PersonDays left NaN (@ligon 2026-10-23; Malawi's rule,
            # malawi.py:3766-3767).  A "No" flag's row already carries
            # PersonDays 0, so it is served with its wage either way.
            keep = piece['PersonDays'].notna()
            if source == 'hired':
                keep = keep | piece['Wage'].notna()
            piece = piece[keep]
            if len(piece):
                pieces.append(piece)

    # Family labor from separate per-member rosters (2019-20, GH #2142).
    for season, roster in (family_rosters or {}).items():
        cm = (colmap or {}).get(season) or {}
        rc = cm.get('family_roster')
        if not rc:
            raise ValueError(f'Uganda {t}: a {season!r} family roster was passed '
                             f'but LABOR_COLMAPS declares no family_roster for it')
        if cm.get('family'):
            raise ValueError(f'Uganda {t} {season!r}: family and family_roster '
                             f'are both declared; family labor would be read twice')
        if roster is None or len(roster) == 0:
            continue
        piece = _family_roster_days(t, season, roster, rc)
        if len(piece):
            pieces.append(piece)

    if not pieces:
        return pd.DataFrame(
            columns=['PersonDays', 'Wage', 'Derivation'],
            index=pd.MultiIndex.from_arrays(
                [[]] * 6, names=['t', 'i', 'plot_id', 'source', 'season', 'labor_obs']))

    out = pd.concat(pieces, ignore_index=True)
    out['PersonDays'] = out['PersonDays'].astype('Float64')
    out['Wage'] = out['Wage'].astype('Float64')
    out['Derivation'] = out['Derivation'].astype('string')
    # Known plots retain EXACTLY the legacy max policy and sorted key order.
    # Missing plots are source observations, not one shared plot: labor_obs
    # keeps them distinct without asserting a worker or additive plot identity.
    grouped = out.groupby(['t', 'i', 'plot_id', 'source', 'season', 'labor_obs'],
                          dropna=False, sort=True)
    reduced = grouped.agg({'PersonDays': 'max', 'Wage': 'max'})
    # Derivation follows the served PersonDays: the key(s) of the row(s)
    # attaining the group's max, their union on a tie, NA where the max is NA.
    # Stamped after the collapse, as the served value is chosen there.
    from lsms_library.derivations import union_keys
    gid = grouped.ngroup()
    attains = (out['PersonDays'].eq(grouped['PersonDays'].transform('max'))
               .fillna(False).astype(bool) & out['Derivation'].notna())
    keys = out.loc[attains, 'Derivation'].groupby(gid[attains]).agg(union_keys)
    reduced['Derivation'] = pd.array(
        keys.reindex(range(len(reduced))).to_numpy(), dtype='string')
    return reduced


# The files each wave's plot_labor reads, by visit, relative to the wave dir
# (the wave scripts' literal paths), and the 2019-20 family rosters.
_PLOT_LABOR_SOURCES = {
    '2009-10': {'A': 'Data/AGSEC3A.dta', 'B': 'Data/AGSEC3B.dta'},
    '2010-11': {'A': 'Data/AGSEC3A.dta', 'B': 'Data/AGSEC3B.dta'},
    '2011-12': {'A': 'Data/AGSEC3A.dta', 'B': 'Data/AGSEC3B.dta'},
    '2013-14': {'A': 'Data/AGSEC3A.dta', 'B': 'Data/AGSEC3B.dta'},
    '2015-16': {'A': 'Data/AGSEC3A.dta', 'B': 'Data/AGSEC3B.dta'},
    '2018-19': {'A': 'Data/AGSEC3A.dta', 'B': 'Data/AGSEC3B.dta'},
    '2019-20': {'A': 'Data/Agric/agsec3a.dta', 'B': 'Data/Agric/agsec3b.dta'},
}
_PLOT_LABOR_ROSTERS = {'2019-20': {'A': 'Data1/Agric/AGSEC3A_1.dta',
                                   'B': 'Data1/Agric/AGSEC3B_1.dta'}}


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Uganda (GH #2115, #2142).

    One row per AGSEC3A / AGSEC3B plot row of each wave and visit (or of
    *wave*), plus, for 2019-20, one row per (plot, member) of the family
    rosters, indexed ``(t, i, plot_id, season)`` as the served rows are (raw
    household id; ``derivation_inputs`` walks it).  Columns, by their original
    names: the ``LABOR_COLMAPS`` cells -- hire and family gates, hired, family
    and exchange day cells, the hired wage, and the roster's member id, gate
    and days -- plus ``member`` (the roster member, NA on a plot row).
    """
    from lsms_library.paths import countries_root
    frames = []
    for t, visits in _PLOT_LABOR_SOURCES.items():
        if wave is not None and str(wave) != t:
            continue
        for season, rel in visits.items():
            cm = LABOR_COLMAPS.get(t, {}).get(season)
            if not cm:
                continue
            df = get_dataframe(str(countries_root() / 'Uganda' / t / rel),
                               convert_categoricals=False)
            cols = [c for c in ([cm.get('family_flag'), cm.get('hired_flag'), cm.get('wage')]
                                + list(cm.get('family') or []) + list(cm.get('hired') or [])
                                + list(cm.get('other') or []))
                    if c and c in df.columns]
            hh = _format_agsec_hhid(df[cm['hhid']], t)
            plot = (df[cm['plot']].apply(format_id) if cm.get('plot') and cm['plot'] in df.columns
                    else pd.Series([''] * len(df), index=df.index))
            out = df[cols].copy()
            out.insert(0, 'member', pd.array([pd.NA] * len(df), dtype='string'))
            out.index = pd.MultiIndex.from_arrays(
                [[t] * len(df), hh.to_numpy(),
                 _plot_key(hh, df[cm['parcel']].apply(format_id), plot).to_numpy(),
                 [season] * len(df)], names=['t', 'i', 'plot_id', 'season'])
            frames.append(out)
            rc = cm.get('family_roster')
            if rc:
                ro = get_dataframe(str(countries_root() / 'Uganda' / t / _PLOT_LABOR_ROSTERS[t][season]),
                                   convert_categoricals=False)
                rh = _format_agsec_hhid(ro[rc['hhid']], t)
                rout = ro[[rc['flag'], rc['days']]].copy()
                rout.insert(0, 'member', ro[rc['worker']].apply(format_id).astype('string').to_numpy())
                rout.index = pd.MultiIndex.from_arrays(
                    [[t] * len(ro), rh.to_numpy(),
                     _plot_key(rh, ro[rc['parcel']].apply(format_id),
                               ro[rc['plot']].apply(format_id)).to_numpy(),
                     [season] * len(ro)], names=['t', 'i', 'plot_id', 'season'])
                frames.append(rout)
    if not frames:
        raise KeyError(f'Uganda plot_labor has no wave {wave!r}; waves: {sorted(_PLOT_LABOR_SOURCES)}')
    return pd.concat(frames)


# ---------------------------------------------------------------------------
# earnings: a blank is not a zero (GH #2182, ruling 2026-12-21)
# ---------------------------------------------------------------------------
#
# The wave scripts summed GSEC8's payment amounts with a plain groupby-sum,
# which reads a blank as 0, so a household whose members left every amount
# blank was served Earnings = 0 whether or not anyone was asked.  The ruling:
# a reported amount wins; an all-blank household is served 0 under the
# registered key EARNINGS_GATE_ZERO only where its members answer an explicit
# No to the paid-employment screen; every other all-blank household is NA, and
# its row is dropped (registered as a deletion).
#
# The screen is GSEC8 Q4, "In the last week, did [NAME] work for a wage,
# salary, commission or any payment in kind ..." (1 Yes, 2 No): h8q04 in
# 2009-10, h8q4 to 2015-16, s8q04 in 2018-19 and 2019-20.  A No alone does not
# keep a member out of the earnings questions, so the gate also requires that
# no member was ROUTED to one.  Main-job earnings (Q31 / Q78) follow status
# Q22 == 1 "Working for someone else for pay" in every wave.  Second-job
# earnings (Q45 / Q80) follow Q41 == 1 from 2011-12 ("(IF 41=1)" on the
# 2018-19 and 2019-20 forms), but in 2009-10 and 2010-11 they are asked of
# every second job ("IF NO CASH OR IN-KIND PAYMENT WAS RECEIVED, RECORD '0' IN
# COL 45A & 45B", 2010-11 form p. 15): there, any recorded Q41 routes.
# 2005-06 has no screen in GSEC8: its GSEC8 is a roster of wage JOBS, reached
# from Section 7B col 12 (h7bq12, a 12-month screen in GSEC7B), so every
# member it holds was routed and an all-blank household there is NA.
# Only members at or above Section 8's age floor are judged (ruling Q1,
# 2026-12-21): 2013-14's GSEC8_1 also holds children aged 5-9, below that
# wave's floor of 10, each with a blank screen.  They were never asked, so
# their blank is not a non-answer.  A member is skipped when the screen is
# blank AND the GSEC2 stated age (``_stated_ages``) is below the floor; a
# member who answered, or whose age is unknown, is judged.  The household
# still needs at least one explicit No.
EARNINGS_SOURCES = {
    '2005-06': {'hhid': 'HHID', 'amounts': ['h8q8a', 'h8q8b'], 'screen': None},
    '2009-10': {'hhid': 'HHID', 'pid': 'PID', 'amounts': ['h8q31a', 'h8q31b', 'h8q45a', 'h8q45b'],
                'screen': 'h8q04', 'main_status': 'h8q22', 'second_status': 'h8q41',
                'second_any': True},
    '2010-11': {'hhid': 'HHID', 'pid': 'PID', 'amounts': ['h8q31a', 'h8q31b', 'h8q45a', 'h8q45b'],
                'screen': 'h8q4', 'main_status': 'h8q22', 'second_status': 'h8q41',
                'second_any': True},
    '2011-12': {'hhid': 'HHID', 'pid': 'PID', 'amounts': ['h8q31a', 'h8q31b', 'h8q45a', 'h8q45b'],
                'screen': 'h8q4', 'main_status': 'h8q22', 'second_status': 'h8q41',
                'second_any': False},
    '2013-14': {'hhid': 'HHID', 'pid': 'PID', 'amounts': ['h8q31a', 'h8q31b', 'h8q45a', 'h8q45b'],
                'screen': 'h8q4', 'main_status': 'h8q22', 'second_status': 'h8q41',
                'second_any': False},
    '2015-16': {'hhid': 'hhid', 'pid': 'pid', 'amounts': ['h8q31a', 'h8q31b', 'h8q45a', 'h8q45b'],
                'screen': 'h8q4', 'main_status': 'h8q22', 'second_status': 'h8q41',
                'second_any': False},
    '2018-19': {'hhid': 'hhid', 'pid': 'PID', 'amounts': ['s8q78', 's8q80'],
                'screen': 's8q04', 'main_status': 's8q22', 'second_status': 's8q41',
                'second_any': False},
    '2019-20': {'hhid': 'hhid', 'pid': 'pid', 'amounts': ['s8q78', 's8q80'],
                'screen': 's8q04', 'main_status': 's8q22', 'second_status': 's8q41',
                'second_any': False},
}

#: The GSEC8 file each wave's earnings read (relative to the wave's Data/).
EARNINGS_FILES = {'2005-06': 'GSEC8.dta', '2009-10': 'GSEC8.dta', '2010-11': 'GSEC8.dta',
                  '2011-12': 'GSEC8.dta', '2013-14': 'GSEC8_1.dta', '2015-16': 'gsec8.dta',
                  '2018-19': 'GSEC8.dta', '2019-20': 'HH/gsec8.dta'}

#: Each wave's GSEC2 (relative to the wave's Data/): the stated ages that
#: decide who is below Section 8's floor.
GSEC2_FILES = {'2005-06': 'GSEC2.dta', '2009-10': 'GSEC2.dta', '2010-11': 'GSEC2.dta',
               '2011-12': 'GSEC2.dta', '2013-14': 'GSEC2.dta', '2015-16': 'gsec2.dta',
               '2018-19': 'GSEC2.dta', '2019-20': 'HH/gsec2.dta'}

#: The registry key on a household served 0 by the screen (``derivations.yml``).
EARNINGS_GATE_ZERO = 'Uganda::earnings::gate-zero'

# ---------------------------------------------------------------------------
# earnings stage 2: the 2019-20 set-rate employees (GH #2182, ruled 2026-12-22)
# ---------------------------------------------------------------------------
#
# The 2019-20 release follows its interviewer manual: Q78 "In the last month,
# how much did you earn?" is asked only of employees paid other than at a set
# rate (Q77 = 3, 4, 96).  An employee paid a set rate (Q77 = 1, or 2 a set
# rate plus commission) gives the rate (Q31A) and its period (Q31C) instead,
# and the second job is routed the same way (Q79, Q45B, Q45C, Q80).  2018-19,
# on the same form, asked Q78 / Q80 of everyone, so it needs nothing here and
# is the validation sample.  Ruled (B1-B7): estimate the main job's last-month
# pay from the rate (EARNINGS_SET_RATE); use Q30B weeks per month as recorded;
# value Month, Week and Day rates only, a rate above 0, a Day rate only where
# some day last week had hours; large and tiny rates as recorded; second jobs
# not estimated; a served sum that still omits a set-rate job's pay carries
# EARNINGS_PARTIAL.  The recorded terms are served as `labor`.

#: The registry key on a household whose Earnings includes a set-rate estimate.
EARNINGS_SET_RATE = 'Uganda::earnings::set-rate-estimate'

#: The registry key on a served sum that still omits a set-rate job's pay.
EARNINGS_PARTIAL = 'Uganda::earnings::partial-sum'

#: Two keys on one row are joined in sorted order with this separator: the
#: registry's ``derivations.MULTI_SEP``, spelled out so this module imports no
#: framework module (tests/test_gh2182_uganda_earnings_set_rate.py pins it).
_MULTI_SEP = '+'

#: Q77 / Q79 codes of an employee paid a set rate: 1 a set rate, 2 both a set
#: rate and commission on sales.
SET_RATE_CODES = (1, 2)

#: Pay-period codes, by variable, from the release's value labels.  Q31C's
#: Other is 96, as on the form; Q45C's is 5 in the file (the form prints 96).
PAY_PERIODS = {
    's8q31c': {1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Month', 96: 'Other'},
    's8q45c': {1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Month', 5: 'Other'},
}

#: The waves that route set-rate employees past last month's earnings, and the
#: variables of the estimate.  2019-20 only.
SET_RATE_SOURCES = {
    '2019-20': {'pay_type': 's8q77', 'rate': 's8q31a', 'period': 's8q31c',
                'weeks': 's8q30b', 'hours': [f's8q36{d}' for d in 'abcdefg'],
                'main_amount': 's8q78', 'second_pay_type': 's8q79',
                'second_amount': 's8q80'},
}


def pay_period(codes, var):
    """Q31C / Q45C codes as ``Hour`` / ``Day`` / ``Week`` / ``Month`` /
    ``Other`` (NA where blank); a code outside the release's labels is refused."""
    s = pd.to_numeric(pd.Series(codes), errors='raise')
    table = PAY_PERIODS[var]
    bad = s.notna() & ~s.isin(list(table))
    if bad.any():
        raise ValueError(f'Uganda {var}: pay-period codes outside {sorted(table)}: '
                         f'{sorted(s[bad].unique().tolist())}')
    return pd.Series(pd.array(s.map(table), dtype='string'), index=s.index)


def derive_last_week_hours(df, columns):
    """Hours worked in the last 7 days, and the days with hours, from the seven
    daily cells (Q36A-G for the main job).

    A recorded 0 counts; a row whose cells are all blank is NA in both.
    Returns ``HoursLastWeek`` (float, the sum of the recorded cells) and
    ``DaysLastWeek`` (Int64, the cells above 0).
    """
    h = df[list(columns)].apply(pd.to_numeric, errors='raise')
    recorded = h.notna().any(axis=1)
    days = h.gt(0).sum(axis=1).astype('Int64')
    days[~recorded.to_numpy()] = pd.NA
    return pd.DataFrame({'HoursLastWeek': h.sum(axis=1, min_count=1).astype('float64'),
                         'DaysLastWeek': days}, index=df.index)


def derive_set_rate_earnings(rate, period, weeks, days):
    """One member's last-month pay, estimated from the set rate (GH #2182).

    ``rate`` is Q31A (UGX before deductions), ``period`` its Q31C label
    (``pay_period``), ``weeks`` Q30B (weeks worked per month over the last 12
    months, as recorded), ``days`` the days with hours in the last 7 days
    (``derive_last_week_hours``).  A Month rate is the estimate; a Week rate
    times ``weeks``; a Day rate times ``days`` times ``weeks``.  Large and tiny
    rates are valued as recorded.  Unvalued (NaN), with the reason in
    ``basis``: a blank rate or one not above 0, a blank period, Hour, Other, a
    Week or Day rate whose ``weeks`` is blank or not above 0, and a Day rate
    with no hours last week.  An estimate is never 0.

    Returns a frame with ``estimate`` (float) and ``basis`` (``month``,
    ``week``, ``day`` where valued, else the reason).
    """
    rate = pd.to_numeric(pd.Series(rate), errors='raise').astype('float64')
    idx = rate.index
    period = pd.Series(period, index=idx).astype('string')
    weeks = pd.to_numeric(pd.Series(weeks, index=idx), errors='raise').astype('float64')
    days = pd.Series(days, index=idx).astype('Float64').astype('float64')
    known = period.isna() | period.isin(['Hour', 'Day', 'Week', 'Month', 'Other'])
    if not known.all():
        raise ValueError(f'Uganda set-rate estimate: unknown periods '
                         f'{sorted(period[~known].unique().tolist())}')
    p = period.fillna('')
    conds = [rate.isna(), ~(rate > 0), period.isna(), p.eq('Hour'), p.eq('Other'),
             p.eq('Month'), ~(weeks > 0), p.eq('Week'), ~(days > 0)]
    reasons = ['rate-missing', 'rate-not-positive', 'period-missing', 'hour', 'other',
               'month', 'weeks-missing', 'week', 'day-no-hours']
    values = [np.nan, np.nan, np.nan, np.nan, np.nan,
              rate, np.nan, rate * weeks, np.nan]
    conds = [np.asarray(c, dtype=bool) for c in conds]
    basis = np.select(conds, reasons, default='day')
    est = np.select(conds,
                    [np.broadcast_to(np.asarray(v, dtype='float64'), len(idx)) for v in values],
                    default=(rate * days * weeks).to_numpy())
    return pd.DataFrame({'estimate': est, 'basis': pd.array(basis, dtype='string')}, index=idx)


def set_rate_members(df8, wave, native=None):
    """Per GSEC8 row of a wave in ``SET_RATE_SOURCES``: who is a set-rate
    employee, the estimate, and which set-rate job stays unvalued.

    ``set_rate``: main-job status Q22 = 1 and Q77 a set rate.  ``estimate``:
    ``derive_set_rate_earnings`` where the main job's Q78 is blank as stored (a
    recorded amount wins), else NaN.  ``basis``: its reason, ``recorded``
    where Q78 is recorded, NA off the set-rate group.  ``main_unvalued``: a
    set-rate main job with neither a Q78 nor an estimate.  ``second_unvalued``:
    a set-rate second job (Q41 = 1, Q79 a set rate) with no Q80; second jobs
    are not estimated (ruling B7).
    """
    sr, src = SET_RATE_SOURCES[wave], EARNINGS_SOURCES[wave]
    native = df8 if native is None else native

    def num(frame, c):
        return pd.to_numeric(frame[c], errors='raise')

    main = num(df8, src['main_status']).eq(1)
    set_rate = main & num(df8, sr['pay_type']).isin(SET_RATE_CODES)
    asked = num(native, sr['main_amount']).notna()
    days = derive_last_week_hours(df8, sr['hours'])['DaysLastWeek']
    est = derive_set_rate_earnings(num(df8, sr['rate']),
                                   pay_period(df8[sr['period']], sr['period']),
                                   num(df8, sr['weeks']), days)
    take = set_rate & ~asked
    estimate = est['estimate'].where(take.to_numpy())
    basis = est['basis'].where(take.to_numpy())
    basis[(set_rate & asked).to_numpy()] = 'recorded'
    second = (num(df8, src['second_status']).eq(1)
              & num(df8, sr['second_pay_type']).isin(SET_RATE_CODES))
    return pd.DataFrame({
        'set_rate': set_rate.to_numpy(), 'estimate': estimate.to_numpy(),
        'basis': basis.array,
        'main_unvalued': (set_rate & num(df8, sr['main_amount']).isna()
                          & estimate.isna()).to_numpy(),
        'second_unvalued': (second & num(df8, sr['second_amount']).isna()).to_numpy(),
    }, index=df8.index)


def _screen_codes(series, where):
    """GSEC8 Q4 as numeric 1 (Yes) / 2 (No) / NA; any other code is refused."""
    s = pd.to_numeric(series, errors='raise')
    bad = s.notna() & ~s.isin([1, 2])
    if bad.any():
        raise ValueError(f'Uganda earnings {where}: screen codes outside 1 Yes / 2 No: '
                         f'{sorted(s[bad].unique().tolist())}')
    return s


def earnings_household_rule(df8, wave, native=None, roster=None):
    """Classify one wave's GSEC8 households under the GH #2182 rule.

    ``df8`` is the wave's GSEC8 as read (``convert_categoricals=False``);
    ``native`` the same file read with ``missing_codes=False`` (defaults to
    ``df8``); ``roster`` the wave's GSEC2, read like ``df8``, required where
    the wave has a screen (it gives the ages that skip a member below the
    floor).  Whether an amount was RECORDED is judged on ``native``, so a
    code the missing-code layer decodes to NA still counts as an answer and can
    never land a household in the gate.

    Returns a frame indexed by the household id as the file holds it (named
    ``i``) with ``Earnings`` (float: the sum of the reported amounts plus any
    set-rate estimate; 0 for gate-zero; NaN where unrecorded), ``Reported``
    (the sum of the reported amounts alone), ``Estimate`` (the household's
    set-rate estimate, waves in ``SET_RATE_SOURCES`` only), ``rule`` and
    ``partial``.  ``rule`` is ``reported`` (some amount is reported and nothing
    is estimated; served), ``estimated`` (the sum includes a set-rate estimate,
    with or without reported amounts; served), ``gate-zero`` (every amount
    blank, every member at or above the floor answered the screen No, at least
    one did, and no member was routed to an earnings question; served 0) or
    ``unrecorded`` (every other household; dropped).  ``partial`` marks a
    served household whose sum still omits a set-rate job's pay
    (``set_rate_members``).
    """
    src = EARNINGS_SOURCES[wave]
    native = df8 if native is None else native
    if len(native) != len(df8) or not native[src['hhid']].equals(df8[src['hhid']]):
        raise ValueError(f'Uganda earnings {wave}: the native read is not the same rows')
    hh = df8[src['hhid']]
    amounts = df8[src['amounts']].apply(pd.to_numeric, errors='raise')
    # Column sums then a row sum: the order the wave scripts always used, so a
    # reported household's float is the same bits as before.
    earnings = amounts.groupby(hh).sum(min_count=1).sum(axis=1, min_count=1)
    recorded = (native[src['amounts']].apply(pd.to_numeric, errors='raise')
                .notna().any(axis=1).groupby(hh).any())
    estimate = pd.Series(np.nan, index=earnings.index)
    unvalued = pd.Series(False, index=earnings.index)
    if wave in SET_RATE_SOURCES:
        members = set_rate_members(df8, wave, native)
        estimate = members['estimate'].groupby(hh).sum(min_count=1).reindex(earnings.index)
        unvalued = ((members['main_unvalued'] | members['second_unvalued'])
                    .groupby(hh).any().reindex(earnings.index, fill_value=False))
    # The reported sum and the estimate: a household with no estimate keeps the
    # reported float bit for bit (x + nothing, min_count=1, is x).
    total = pd.concat([earnings, estimate], axis=1).sum(axis=1, min_count=1)
    rule = pd.Series('unrecorded', index=earnings.index, dtype='object')
    rule[earnings.notna()] = 'reported'
    rule[estimate.notna()] = 'estimated'
    if src['screen'] is not None:
        if roster is None:
            raise ValueError(f'Uganda earnings {wave}: the screen is judged with the GSEC2 '
                             f'ages (who is below the floor); pass roster=')
        screen = _screen_codes(df8[src['screen']], wave)
        main = pd.to_numeric(df8[src['main_status']], errors='raise')
        second = pd.to_numeric(df8[src['second_status']], errors='raise')
        routed = main.eq(1) | (second.notna() if src['second_any'] else second.eq(1))
        age = _stated_ages(wave, roster).reindex(pd.MultiIndex.from_arrays(
            [df8[src['hhid']].map(format_id).to_numpy(), df8[src['pid']].map(format_id).to_numpy()]))
        floor = PEOPLE_LAST7DAYS_SOURCES[wave]['floor']      # Section 8's floor
        unasked = screen.isna().to_numpy() & (age < floor).fillna(False).to_numpy(dtype=bool)
        no = screen.eq(2)
        member = pd.DataFrame({'ok': no | unasked, 'no': no, 'routed': routed})
        hhs = member.groupby(hh).agg(all_no=('ok', 'all'), any_no=('no', 'any'),
                                     routed=('routed', 'any'))
        gate = (hhs['all_no'] & hhs['any_no'] & ~hhs['routed']
                & ~recorded.reindex(hhs.index, fill_value=False))
        rule[gate.reindex(rule.index, fill_value=False) & total.isna()] = 'gate-zero'
    partial = unvalued & rule.isin(['reported', 'estimated'])
    out = pd.DataFrame({'Earnings': total.where(rule != 'gate-zero', 0.0), 'Reported': earnings,
                        'Estimate': estimate, 'rule': rule, 'partial': partial.astype(bool)})
    out.index.name = 'i'
    return out


def _earnings_keys(rule, partial):
    """The Derivation value of one served household: its keys, sorted and
    joined with ``_MULTI_SEP``, or NA."""
    keys = []
    if rule == 'gate-zero':
        keys.append(EARNINGS_GATE_ZERO)
    if rule == 'estimated':
        keys.append(EARNINGS_SET_RATE)
    if partial:
        keys.append(EARNINGS_PARTIAL)
    return _MULTI_SEP.join(sorted(keys)) if keys else pd.NA


def earnings_for_wave(df8, wave, native=None, roster=None):
    """The served wave frame: ``Earnings`` and ``Derivation`` (the gate-zero,
    set-rate-estimate and partial-sum keys, or NA), with the ``unrecorded``
    households dropped and counted on stderr."""
    import sys
    rule = earnings_household_rule(df8, wave, native, roster)
    counts = rule['rule'].value_counts().to_dict()
    print(f'Uganda earnings {wave}: {counts}, partial {int(rule["partial"].sum())}',
          file=sys.stderr)
    kept = rule[rule['rule'] != 'unrecorded']
    deriv = pd.array([_earnings_keys(r, p) for r, p in zip(kept['rule'], kept['partial'])],
                     dtype='string')
    out = pd.DataFrame({'Earnings': kept['Earnings'].astype('float64'), 'Derivation': deriv},
                       index=kept.index)
    out.index.name = 'i'
    return out


def _earnings_inputs(wave, which, scope=None):
    """GSEC8 rows, as stored, of the households a key selects: ``which`` is a
    ``rule`` class, or ``'partial'``; ``scope`` the waves the key can reach."""
    from lsms_library.paths import countries_root
    scope = list(EARNINGS_SOURCES) if scope is None else list(scope)
    waves = scope if wave is None else [w for w in [wave] if w in scope]
    frames = []
    for w in waves:
        path = str(countries_root() / 'Uganda' / w / 'Data' / EARNINGS_FILES[w])
        # The registry calls inputs under missing_codes.native(); the build
        # classified on the DECODED read, so select households the same way
        # and return the rows as stored.
        from lsms_library import missing_codes as _mc
        token = _mc._NATIVE.set(False)
        try:
            df8 = get_dataframe(path, convert_categoricals=False)
            roster = (get_dataframe(str(countries_root() / 'Uganda' / w / 'Data' / GSEC2_FILES[w]),
                                    convert_categoricals=False)
                      if EARNINGS_SOURCES[w]['screen'] is not None else None)
        finally:
            _mc._NATIVE.reset(token)
        native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
        rule = earnings_household_rule(df8, w, native, roster)
        sel = rule['partial'] if which == 'partial' else rule['rule'] == which
        keep = set(rule.index[sel.to_numpy()])
        rows = native[native[EARNINGS_SOURCES[w]['hhid']].isin(keep)].copy()
        rows.index = pd.MultiIndex.from_arrays(
            [[w] * len(rows), rows[EARNINGS_SOURCES[w]['hhid']].to_numpy()], names=['t', 'i'])
        frames.append(rows)
    return pd.concat(frames) if frames else pd.DataFrame()


def inputs_earnings_gate_zero(wave=None):
    """GSEC8 rows, as the file holds them, of the households served 0 by the screen."""
    return _earnings_inputs(wave, 'gate-zero')


def inputs_earnings_unrecorded(wave=None):
    """GSEC8 rows, as the file holds them, of the all-blank households dropped as NA."""
    return _earnings_inputs(wave, 'unrecorded')


def inputs_earnings_set_rate(wave=None):
    """GSEC8 rows, as the file holds them, of the households whose Earnings
    includes a set-rate estimate (rate, period, Q30B and Q36A-G among them)."""
    return _earnings_inputs(wave, 'estimated', SET_RATE_SOURCES)


def inputs_earnings_partial(wave=None):
    """GSEC8 rows, as the file holds them, of the served households whose sum
    still omits a set-rate job's pay."""
    return _earnings_inputs(wave, 'partial', SET_RATE_SOURCES)


# ---------------------------------------------------------------------------
# labor: the recorded pay terms and last-week hours, per job (GH #2182, B1)
# ---------------------------------------------------------------------------
#
# Ruled 2026-12-22 (B1, "both"): beside the estimate, serve the terms it is
# built from, as recorded, in a person-level table.  Its name and grain are
# GhanaLSS's `labor`, (t, i, pid, job), the corpus's one person-by-job table
# that carries a pay amount with its time unit (`Earnings`, `EarningsUnit`:
# GLSS Section 5, "How much money?  How often?").  Divergence, stated: that
# table is the 12-month labour measure and deliberately carries no 7-day
# quantity (GhanaLSS CONTENTS.org, 2026-09-16); this one carries last-week
# hours because the ruling lists them as a pay term, under names that say so
# (`HoursLastWeek`, `DaysLastWeek`, never `HoursPerWeek`).
#
# Rows: every main job with a recorded term (a rate, a period, Q30B or an hour
# cell), and in 2019-20 every second job with a recorded rate or period.  The
# 2018-19 second-job Q45B / Q45C are NOT served: the 2018-19 form prints the
# 2019-20 set-rate question, but the release's labels read "estimated value of
# payment received in kind" and "What period of time did the last cash payment
# ... cover", and Q45B is recorded for every Q79 code (commission, in kind
# only and other included), so the variable is not the set rate.  The second
# job's hours are not served either: Q43A-G pools every job but the main one.
PAY_TERMS_SOURCES = {
    '2018-19': {'hhid': 'hhid', 'pid': 'PID',
                'main': {'rate': 's8q31a', 'period': 's8q31c', 'weeks': 's8q30b',
                         'hours': [f's8q36{d}' for d in 'abcdefg']},
                'secondary': None},
    '2019-20': {'hhid': 'hhid', 'pid': 'pid',
                'main': {'rate': 's8q31a', 'period': 's8q31c', 'weeks': 's8q30b',
                         'hours': [f's8q36{d}' for d in 'abcdefg']},
                'secondary': {'rate': 's8q45b', 'period': 's8q45c'}},
}

#: The registry key on a row whose HoursLastWeek / DaysLastWeek are summed
#: and counted from the daily cells.
LABOR_HOURS = 'Uganda::labor::last-week-hours'


def labor_for_wave(df8, wave):
    """One wave of ``labor`` from its GSEC8 (read with
    ``convert_categoricals=False``): indexed ``(t, i, pid, job)``, ``job`` in
    ``main`` / ``secondary``, the ids formatted as ``people_last7days``'s, with
    ``Earnings`` (the set rate, Q31A / Q45B, UGX), ``EarningsUnit`` (its period,
    Q31C / Q45C), ``WeeksPerMonth`` (Q30B, main job), ``HoursLastWeek`` and
    ``DaysLastWeek`` (main job, ``derive_last_week_hours``) and
    ``Derivation`` (``LABOR_HOURS`` where the hours are served)."""
    src = PAY_TERMS_SOURCES[wave]
    i = df8[src['hhid']].map(format_id)
    pid = df8[src['pid']].map(format_id)
    if i.isna().any() or pid.isna().any():
        raise ValueError(f'Uganda labor {wave}: a blank household or person id')

    def num(c):
        return pd.to_numeric(df8[c], errors='raise').astype('float64')

    def index(job):
        return pd.MultiIndex.from_arrays([[wave] * len(df8), i.to_numpy(), pid.to_numpy(),
                                          [job] * len(df8)], names=['t', 'i', 'pid', 'job'])

    m = src['main']
    hours = derive_last_week_hours(df8, m['hours'])
    main = pd.DataFrame({
        'Earnings': num(m['rate']).to_numpy(),
        'EarningsUnit': pay_period(df8[m['period']], m['period']).array,
        'WeeksPerMonth': num(m['weeks']).to_numpy(),
        'HoursLastWeek': hours['HoursLastWeek'].to_numpy(),
        'DaysLastWeek': hours['DaysLastWeek'].array,
    }, index=index('main'))
    main['Derivation'] = pd.array(np.where(main['HoursLastWeek'].notna(), LABOR_HOURS, None),
                                  dtype='string')
    frames = [main[main[['Earnings', 'EarningsUnit', 'WeeksPerMonth', 'HoursLastWeek']]
                   .notna().any(axis=1).to_numpy()]]
    s = src['secondary']
    if s is not None:
        second = pd.DataFrame({
            'Earnings': num(s['rate']).to_numpy(),
            'EarningsUnit': pay_period(df8[s['period']], s['period']).array,
            'WeeksPerMonth': np.nan, 'HoursLastWeek': np.nan,
            'DaysLastWeek': pd.array([pd.NA] * len(df8), dtype='Int64'),
            'Derivation': pd.array([pd.NA] * len(df8), dtype='string'),
        }, index=index('secondary'))
        frames.append(second[second[['Earnings', 'EarningsUnit']].notna().any(axis=1).to_numpy()])
    out = pd.concat(frames)
    if not out.index.is_unique:
        raise ValueError(f'Uganda labor {wave}: repeated (i, pid, job)')
    return out


def inputs_labor_hours(wave=None):
    """GSEC8 rows, as the file holds them, of the members whose main-job hours
    are summed (any of Q36A-G recorded), indexed ``(t, i, pid)``."""
    from lsms_library.paths import countries_root
    frames = []
    for w in ([wave] if wave is not None else list(PAY_TERMS_SOURCES)):
        if w not in PAY_TERMS_SOURCES:
            continue
        src = PAY_TERMS_SOURCES[w]
        rows = get_dataframe(str(countries_root() / 'Uganda' / w / 'Data' / EARNINGS_FILES[w]),
                             convert_categoricals=False, missing_codes=False)
        rows = rows[rows[src['main']['hours']].notna().any(axis=1)].copy()
        rows.index = pd.MultiIndex.from_arrays(
            [[w] * len(rows), rows[src['hhid']].map(format_id).to_numpy(),
             rows[src['pid']].map(format_id).to_numpy()], names=['t', 'i', 'pid'])
        frames.append(rows)
    return pd.concat(frames) if frames else pd.DataFrame()
