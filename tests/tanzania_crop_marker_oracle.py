"""Frozen production source and strict comparisons for Tanzania #1119.

The fixture is the verbatim function at d66da398, not a mirror implementation.
Only expected crop labels are replaced; every other axis/domain is retained.
"""
import ast
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd


FIXTURE = Path(__file__).with_name('fixtures') / 'tanzania_plot_inputs_pre_1119.txt'
FUNCTION_SHA256 = 'e4bbe7a94cec936a973e77d483f5c43515d9cff2ff3de22103f386c0796a79ce'


def original_function():
    source = FIXTURE.read_text(encoding='utf-8')
    assert hashlib.sha256(source.encode()).hexdigest() == FUNCTION_SHA256
    return source



# Exact source-context inverse only: all numerical oracles and hashes stay frozen.
LABOR_SINGLETON_REDUCER = """    if not df.index.is_unique:
        def _sum1(s):
            return s.sum(min_count=1)
        # Ledger 905-tanzania-labor-singletons-20261109 §5: only singleton
        # keys may use grouped numeric sums. Restore EVERY multirow group's
        # original scalar sequence, including all-NA and signed wage groups.
        # A full substitution can exceed #905's unchanged four-ULP bound.
        grouped = df.groupby(level=['t', 'i', 'plot_id', 'source'])
        numeric = grouped[PLOT_LABOR_COLUMNS].sum(min_count=1)
        duplicate_rows = df.index.duplicated(keep=False)
        duplicate_sums = df.loc[duplicate_rows].groupby(
            level=['t', 'i', 'plot_id', 'source']).agg({
            'PersonDays': _sum1, 'Wage': _sum1,
        })
        numeric.loc[duplicate_sums.index, PLOT_LABOR_COLUMNS] = duplicate_sums
        df = numeric
"""
LEGACY_LABOR_REDUCER = """    if not df.index.is_unique:
        def _sum1(s):
            return s.sum(min_count=1)
        df = df.groupby(level=['t', 'i', 'plot_id', 'source']).agg({
            'PersonDays': _sum1, 'Wage': _sum1,
        })
"""

def restore_labor_reduction(source):
    """Remove only the reviewed labor block before full-source hash checks."""
    if LABOR_SINGLETON_REDUCER not in source:
        return source
    assert source.count(LABOR_SINGLETON_REDUCER) == 1
    return source.replace(LABOR_SINGLETON_REDUCER, LEGACY_LABOR_REDUCER, 1)

# The independent #1045 crop-month audit lands after the #905 whole-module
# source oracles. Reverse its exact text only in the historical comparator.
_MONTH_AUDIT_IMPORT = (
    'from lsms_library.datetime_parse import _record_empty_tanzania_crop_month, parse_datetime\n'
)
_MONTH_AUDIT_EDITS = (
    (
        '''def _months_to_int(series, *, wave, module, column):
    """Audit the numeric end month without adding a calendar date."""
    # Retain the builder's numeric operand contract: names are not answers
    # and a fractional code still fails the lossless Int64 cast.
    m = pd.to_numeric(series, errors='coerce').astype('Int64')
    if module == '4A' and column == 'ag4a_24_2':
        # 4A alone records an unfinished harvest as 0, not a malformed month.
        m = m.mask(m.eq(0))
    return parse_datetime(
        m, calendar='gregorian', kind='month', country='Tanzania',
        table='crop_production', wave=wave, column=column,
    ).values
''',
        '''def _months_to_int(series):
    """Coerce a survey month column to nullable Int64 in 1..12; 0/blank -> NaN."""
    m = pd.to_numeric(series, errors='coerce').astype('Int64')
    return m.where((m >= 1) & (m <= 12), pd.NA)
''',
    ),
    (
        '''        if df is None:
            return None
        month_column = cm['harvest_month']
        if len(df) == 0:
            if month_column in df:
                _record_empty_tanzania_crop_month(df[month_column], t, month_column)
            return None
''',
        '''        if df is None or len(df) == 0:
            return None
''',
    ),
    (
        '''        out['harvest_month'] = _months_to_int(
            df[month_column], wave=t, module=module, column=month_column,
        ).values
''',
        '''        out['harvest_month'] = _months_to_int(df[cm['harvest_month']]).values
''',
    ),
)


def _restore_pre_2603_docs(source):
    """Recover the community comments and docstring for the frozen #905 module."""
    # Only these exact fragments changed. Keep the historical module digests
    # in all three callers so that any other source change still fails.
    if "# Keep the community interview__key as v." not in source:
        return source
    for current, previous in (
        (
            '''# Keep the community interview__key as v. It has no overlap with sample().v.
# Join prices to community_cluster_xwalk on (t, v) to find a survey cluster.
# The wave-specific geography and date rules there resolve 51 of 99 forms
# in 2019-20 and 458 of 488 in 2020-21. Two unresolved forms also lack a
# region code. See CONTENTS.org (#113, #2603) for the fallback selection.
# The price table has no household i, so _join_v_from_sample leaves v alone.
''',
            '''# v == the community questionnaire's own cluster id (interview__key).  IMPORTANT
# DATA LIMITATION (issue #113; full diagnosis + match rates in CONTENTS.org,
# "Why the community-price <-> household link cannot be made cleanly"): the NPS
# community instrument and the household instrument use INCOMPATIBLE cluster
# coding -- v == interview__key is a per-INTERVIEW token (NOT a cluster id) with
# ZERO overlap with sample().v (clusterid / y5_cluster).  The only shared
# geography is the national admin tuple (community id_01..id_05 vs household
# t0_region/district/ward); but it is many-to-many with the survey cluster even
# within the household file (tracking design), so the best-case match is 38/99
# communities -> a unique cluster in 2019-20, and for 2020-21 the district
# numbering is irreconcilable (region+district+ward match == 0/488).  So
# community_prices.v is the community cluster's NATIVE id and does NOT intersect
# sample().v; a community->household price join is at best a REGION-level
# fallback TRANSFORMATION (the documented #113 use), deliberately NOT baked into
# this item-level feature.  Because the grain carries no
# household i, the framework's _join_v_from_sample never fires (it requires an
# i level), so v is left exactly as emitted -- no _no_v_join entry is needed.
''',
        ),
        (
            '''        Wave id, ``'2019-20'`` or ``'2020-21'``. Only these public waves
        supply community prices here (see #2175 for the 2014-15 Extended
        Panel). The wave determines the household cluster encoding.
''',
            '''        Wave id, ``'2019-20'`` or ``'2020-21'`` (the only waves with a
        community questionnaire).  Selects the household cluster encoding:
''',
        ),
        (
            '''      ``region``       -- reported region code, missing on two 2019-20 forms.
      ``match``        -- ``'cluster'`` (unique) or ``'region'`` (unresolved).
                          For a regional fallback require both
                          ``match == 'region'`` and a nonmissing region (#2603).
''',
            '''      ``region``       -- region code (always present; the region-level
                          fallback key for the #113 quantity/price fallback);
      ``match``        -- ``'cluster'`` (unique) or ``'region'`` (ambiguous or
                          no surviving household in the ward -> region fallback);
''',
        ),
        (
            '''                          0 = incomplete key or no household at that key,
                          1 = uniquely resolved, >1 = date used if available.
''',
            '''                          0 = no household at that key, 1 = uniquely resolved,
                          >1 = date-disambiguated or fell back to region.
''',
        ),
        (
            '''    ``community_prices.v`` stays the native ``interview__key``. Neither prices
    nor missing region codes are imputed here.
''',
            '''    ``community_prices.v`` stays the native ``interview__key`` and the residual
    falls back to region.
''',
        ),
    ):
        assert source.count(current) == 1
        source = source.replace(current, previous, 1)
    return source


def _restore_pre_xwalk_clock(source):
    """Undo only the later Tanzania community/household clock change."""
    if '_XWALK_START_FORMAT = ' not in source:
        return source
    # #1045's clock helpers affect a different table from the #905 reducers.
    # Identify the two exact added text spans. The historical whole-module
    # digests in the callers still prove that nothing else was projected out.
    for start, end, digest, spacer in (
        ('_XWALK_START_FORMAT = ', 'def _int_code(',
         '5493bb5b5c541ebaa3420e496f60086297ddf867f9862915b9a0c26f6397ba8d', '\n'),
        ('def _parse_xwalk_start(', 'def link_community_to_cluster(',
         '757a39764e96a92257af3538c6a65f1d63b435b0850845dfeeff66567511a692', ''),
    ):
        assert source.count(start) == source.count(end) == 1
        left, right = source.index(start), source.index(end)
        assert hashlib.sha256(source[left:right].encode('utf-8')).hexdigest() == digest
        source = source[:left] + spacer + source[right:]
    for current, previous in (
        ('from datetime import date\n', ''),
        ("    h['date'] = _xwalk_household_dates(h['hh_a18'])\n",
         "    h['date'] = pd.to_datetime(h['hh_a18'], errors='coerce')\n"),
        ("    cm['date'] = _xwalk_community_dates(cm['cm_start'])\n",
         "    cm['date'] = pd.to_datetime(cm['cm_start'], errors='coerce')\n"),
    ):
        assert source.count(current) == 1
        source = source.replace(current, previous, 1)
    return source


# GH #2115 / #2142 (2026-12-20): plot_labor's hire gate (ruling A1 (c)), its
# Derivation keys and the plot_labor_inputs reader.  Reviewed inverse: the
# reviewed current function and added block are pinned by digest and replaced
# with the frozen pre-change function, so every historical whole-module digest
# below stays unchanged and an unreviewed edit to either fails here.
LABOR_GATE_FIXTURE = FIXTURE.with_name('tanzania_plot_labor_pre_2115.txt')
LABOR_GATE_PRE_SHA256 = '1a29864ffad49ece51568ed3d86c32a7db3916f4f53ceef5ed4aba1f4528427e'
# Moved in the U3 commit (member-day-sum stamped on hired and family rows),
# again on 2026-12-20 when the gate keys and gate_days were renamed, and again
# for ruling Q5 (2026-12-20): plot_labor_for_wave reads the three family task
# gates and serves an all-No plot with blank slots as a family 0 keyed
# gate-zero (reviewed: the family block now goes through gate_days, and the
# docstring says so).  Again for the review of PR 2200, F1 (2026-12-20): a
# frame with family day slots and any of the three gates missing is refused,
# and a gate answer that is not a code is refused (a nested _gate_codes reads
# the hire gate and the three family gates; reviewed, docstring extended).
LABOR_GATE_SHA256 = '23d2dd305aac5db1026f59c0029c38492284e3e63c65ca7b58209a5ab366d4cf'
# Moved once, for ruling Q5 (2026-12-20): plot_labor_inputs also returns the
# family task gates ag3a_72a / ag3a_72e / ag3a_72i, the raw variables of the
# new family gate zeros (reviewed: one list extended, a local renamed, the
# docstring extended).  Again for the review of PR 2200, F2 (2026-12-20): it
# also returns each day cell as summed, <name>_clamped (_clamp_days), beside
# the as-read cell (reviewed: one list and one concat, docstring extended).
LABOR_INPUTS_SHA256 = '46a11213be594cbeb4b56cf1c12992fffbcdfccbcbb07a87608cadfea47053d7'
LABOR_GATE_IMPORTS = ('from lsms_library.labor_days import derivation_keys, gate_days\n'
                      'from lsms_library.derivations import union_keys\n')


def restore_pre_labor_gate(source):
    """Undo the reviewed #2115 / #2142 plot_labor edits, exact text only."""
    if LABOR_GATE_IMPORTS not in source:
        return source
    assert source.count(LABOR_GATE_IMPORTS) == 1
    source = source.replace(LABOR_GATE_IMPORTS, '', 1)
    start, end = "# The files each built wave", '# people_last7days at the natural grain'
    assert source.count(start) == source.count(end) == 1
    left, right = source.index(start), source.index(end)
    assert hashlib.sha256(source[left:right].encode('utf-8')).hexdigest() == LABOR_INPUTS_SHA256
    source = source[:left] + source[right:]
    node = next(n for n in ast.parse(source).body
                if isinstance(n, ast.FunctionDef) and n.name == 'plot_labor_for_wave')
    lines = source.splitlines(keepends=True)
    current = ''.join(lines[node.lineno - 1:node.end_lineno])
    assert hashlib.sha256(current.encode('utf-8')).hexdigest() == LABOR_GATE_SHA256
    previous = LABOR_GATE_FIXTURE.read_text(encoding='utf-8')
    assert hashlib.sha256(previous.encode('utf-8')).hexdigest() == LABOR_GATE_PRE_SHA256
    return ''.join(lines[:node.lineno - 1]) + previous + ''.join(lines[node.end_lineno:])


# GH #2097 (2026-12-21, ruling 3; PR #2245): plot_features_for_wave serves
# acquisition code 11 ("other") as NA, as the WB TZA_NPS*.do code does, and
# keeps that plot's title answers for Certificate.  A different table from the
# #905 / #1119 helpers these oracles freeze.  Reviewed inverse, exact text
# only: the current function is pinned by digest, the three hunks are reversed,
# and the result is pinned to the pre-#2097 function, so every historical
# whole-module digest below stays unchanged and an unreviewed edit fails here.
PLOT_FEATURES_2097_SHA256 = '4f5a5719fc0c2f9c391996bdce16fff776c5d699f83f0949ba9671fc3177c860'
PLOT_FEATURES_PRE_2097_SHA256 = '753dd3c5d1d64f5d800c1e6d03e2a27798b4912a823f64060055db9c8915a4e1'
_PLOT_FEATURES_2097_EDITS = (
    ('''    # owner) -> True, 11 (other) -> NaN, any other acquisition mode ->
    # False.  NaN where acquisition is unrecorded.  (TZA_NPS*.do plot
    # block; code 11 is NaN in every round, GH #2097 ruling 2026-12-21.)
    owned = acq.map(lambda v: pd.NA if pd.isna(v) or v == 11
''',
     '''    # owner) -> True, any other acquisition mode -> False.  NaN where
    # acquisition is unrecorded.  (TZA_NPS*.do plot block.)
    owned = acq.map(lambda v: pd.NA if pd.isna(v)
'''),
    ('''    # ag3a_28d is in 1..5, and forced False when the plot is not Owned.
    # A plot acquired under code 11 keeps its answers, as in the WB code.
    # A plot with no acquisition answer is still forced False (behaviour
    # kept from before GH #2097; the WB code leaves it missing).
''',
     '''    # ag3a_28d is in 1..5, and forced False when the plot is not Owned.
'''),
    ("    cert = cert.mask((owned == False).fillna(False) | acq.isna(), False)\n",
     "    cert = cert.where(~(owned == False), False)\n"),
)


def _plot_features_function(source):
    node = next(n for n in ast.parse(source).body
                if isinstance(n, ast.FunctionDef) and n.name == 'plot_features_for_wave')
    lines = source.splitlines(keepends=True)
    return lines, node, ''.join(lines[node.lineno - 1:node.end_lineno])


def restore_pre_plot_features_2097(source):
    """Undo the reviewed #2097 plot_features_for_wave edit, exact text only."""
    lines, node, current = _plot_features_function(source)
    digest = hashlib.sha256(current.encode('utf-8')).hexdigest()
    if digest == PLOT_FEATURES_PRE_2097_SHA256:
        return source
    assert digest == PLOT_FEATURES_2097_SHA256, digest
    previous = current
    for now, before in _PLOT_FEATURES_2097_EDITS:
        assert previous.count(now) == 1
        previous = previous.replace(now, before, 1)
    assert hashlib.sha256(previous.encode('utf-8')).hexdigest() == PLOT_FEATURES_PRE_2097_SHA256
    return ''.join(lines[:node.lineno - 1]) + previous + ''.join(lines[node.end_lineno:])


def _restore_pre_2654_labels(source):
    """Undo only the food decoder edit in the historical #905 comparator."""
    current = """    # Aggregate buckets can intentionally repeat across distinct survey items.
    # They are outputs, so never use one as a survey spelling (#2654).
    wave_cols = [c for c in hf.columns
                 if c not in ('Code', 'Preferred Label', 'FTC Label', 'Aggregate Label')]
"""
    previous = "    wave_cols = [c for c in hf.columns if c not in ('Code', 'Preferred Label', 'FTC Label')]\n"
    if current not in source:
        assert source.count(previous) == 1
        return source
    assert source.count(current) == 1 and previous not in source
    return source.replace(current, previous, 1)


def restore_pre_month_audit(source):
    """Restore pre-#1045 historical date context without repinning digests."""
    source = _restore_pre_2603_docs(source)
    source = restore_pre_plot_features_2097(source)
    source = restore_pre_labor_gate(source)
    source = _restore_pre_xwalk_clock(source)
    source = _restore_pre_2654_labels(source)
    if _MONTH_AUDIT_IMPORT not in source:
        return source
    assert source.count(_MONTH_AUDIT_IMPORT) == 1
    source = source.replace(_MONTH_AUDIT_IMPORT, '', 1)
    for current, previous in _MONTH_AUDIT_EDITS:
        assert source.count(current) == 1
        source = source.replace(current, previous, 1)
    return source


def restore_original_function(source):
    """Restore exact old production text; #905 still checks its whole digest."""
    source = restore_labor_reduction(source)
    function = next(n for n in ast.parse(source).body
                    if isinstance(n, ast.FunctionDef) and n.name == 'plot_inputs_for_wave')
    lines = source.splitlines(keepends=True)
    return (''.join(lines[:function.lineno - 1]) + original_function()
            + ''.join(lines[function.end_lineno:]))


def relabel_expected(frame, crop_labels):
    """Explicit ruled labels at the frozen production output's ordered rows."""
    assert len(frame) == len(crop_labels)
    result = frame.copy(deep=True)
    # Keep all non-crop levels/codes, including unused domain members.
    arrays = pd.Series(crop_labels, dtype='string')
    replacement_codes, replacement_level = pd.factorize(arrays, sort=True)
    pos = frame.index.names.index('crop')
    result.index = pd.MultiIndex(
        levels=[replacement_level if j == pos else level
                for j, level in enumerate(frame.index.levels)],
        codes=[replacement_codes if j == pos else code
               for j, code in enumerate(frame.index.codes)], names=frame.index.names)
    return result


def assert_typed(actual, expected):
    assert type(actual) is type(expected)
    if isinstance(actual, dict):
        assert len(actual) == len(expected)
        for (ak, av), (ek, ev) in zip(actual.items(), expected.items()):
            assert_typed(ak, ek)
            assert_typed(av, ev)
    elif isinstance(actual, (list, tuple)):
        assert len(actual) == len(expected)
        for av, ev in zip(actual, expected):
            assert_typed(av, ev)
    elif isinstance(actual, np.ndarray):
        assert actual.dtype == expected.dtype
        np.testing.assert_array_equal(actual, expected)
    elif actual is pd.NA:
        assert expected is pd.NA
    elif isinstance(actual, float) and np.isnan(actual):
        assert np.isnan(expected)
    else:
        assert actual == expected


def assert_strict(actual, expected):
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    pd.testing.assert_index_equal(actual.index, expected.index, exact=True)
    pd.testing.assert_index_equal(actual.columns, expected.columns, exact=True)
    assert actual.dtypes.equals(expected.dtypes)
    if isinstance(actual.index, pd.MultiIndex):
        for al, el, ac, ec in zip(actual.index.levels, expected.index.levels,
                                  actual.index.codes, expected.index.codes):
            pd.testing.assert_index_equal(al, el, exact=True)
            np.testing.assert_array_equal(ac, ec)
    assert_typed(actual.attrs, expected.attrs)
    for col in actual:
        a, b = actual[col], expected[col]
        np.testing.assert_array_equal(a.isna().to_numpy(), b.isna().to_numpy())
        assert a.array.equals(b.array)
        # GH #1206: nullable Float64 equality alone can accept neighboring
        # doubles. Check nonmissing NumPy values in their own numeric dtype.
        if pd.api.types.is_numeric_dtype(a.dtype):
            dtype = getattr(a.dtype, 'numpy_dtype', a.dtype)
            np.testing.assert_array_equal(a.dropna().to_numpy(dtype=dtype),
                                          b.dropna().to_numpy(dtype=dtype))
