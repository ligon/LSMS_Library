"""Formatting functions for Burkina Faso 2014 (EMC).

food_acquired canonical reshape (GH #169 / #107, #864): the wave's
``data_info.yml`` extracts one wide row per (household, item, passage) carrying
the questionnaire's three DISJOINT section-C blocks -- C04 purchases consumed,
C05 own production, C06 gifts / in-kind / barter -- each with its own quantity
and unit.  The ``food_acquired`` post-processor below serves each block on its
own ``s`` row (``purchased`` / ``produced`` / ``inkind``) in its own unit, the
canonical long form of the 2018-19 / 2021-22 waves.  It deliberately does NOT
use ``food_acquired_to_canonical``: that helper reads ``Quantity`` as a TOTAL
and subtracts ``Produced`` from it, which is wrong for this instrument (see
:func:`_section_c_to_canonical`).
"""

from pathlib import Path as _Path

import pandas as pd

from lsms_library.build_transforms import add_visit_level
from lsms_library.local_tools import format_id, get_formatting_functions as _get_formatting_functions

# Bind the helper to this config tree, including when another checkout's bare
# burkina_faso module is already cached. Reuse the framework's exact-path loader.
_emc_i = _get_formatting_functions(
    _Path(__file__).resolve().parents[2] / '_' / 'burkina_faso.py',
    '_burkina_emc_namespace')['emc_i']


def strata(x):
    return format_id(x)


def i(value):
    """2014 household id, NAMESPACED: ``'EMC_' + zd + menage.zfill(3)``.

    GH #1244 (@ligon's ruling): the EMC 2014 sample is independent of the
    EHCVM waves, yet its ids used to collide with 2018-19's -- ``zd +
    menage.zfill(3)`` here and ``grappe + '0' + menage.zfill(2)`` there spell
    the same string for a two-digit menage whenever the cluster serials agree:
    583 shared ids, whose clusters' Region agreed for 80.  See
    ``burkina_faso.EMC_PREFIX`` for the prefix and why.  Overrides the country
    ``i`` for every 2014 table; ``value`` is the row of ``[zd, menage]`` (or
    ``[grappe, menage]`` in emc2014_welfare.dta, which spells the ZD
    ``grappe``).
    """
    return _emc_i(value.iloc[0], value.iloc[1])


# ---------------------------------------------------------------------------
# sample: the households the welfare file leaves out (GH #1464)
# ---------------------------------------------------------------------------
class EmcSampleError(Exception):
    """The two files behind the 2014 ``sample`` disagree in a way nothing here can settle.

    Subclasses ``Exception``, as ``IdWalkError`` and Tanzania's ``SplitOffClusterError`` do.
    ``_join_v_from_sample`` catches ``ValueError``, ``KeyError``, ``FileNotFoundError`` and
    ``AttributeError``, and the derived-table paths catch ``RuntimeError`` too, so any of those
    would serve every 2014 household table with no ``v`` and only a warning.

    With one build worker it reaches the caller as itself.  With parallel workers a class in a
    by-path ``mapping.py`` does not pickle (Tanzania/_/CONTENTS.org, GH #1441), so ``sample``
    and ``household_roster`` raise a ``RuntimeError`` naming it, and the derived tables catch
    that: see ``_/CONTENTS.org``, "2014 =sample= holds the 389", for what they then return.
    The held files give it nothing to refuse.
    """


# GH #1573, user-approved 2026-11-10: decode the released EMC 2014 strata.
# Exact own welfare (strate, region, milieu) triples were sealed in
# R1573-burkina-welfare-crosswalk-20261110. Preferred Region spellings reuse
# categorical_mapping.org. Native keys remain explicit and invertible;
# matching labels do not imply equal PSUs or cross-wave sampling designs.
_EMC_2014_STRATA_LABELS = {
    '1': 'Hauts-Bassins Urbain',
    '2': 'Hauts-Bassins Rural',
    '3': 'Boucle du Mouhoun Urbain',
    '4': 'Boucle du Mouhoun Rural',
    '5': 'Sahel Urbain',
    '6': 'Sahel Rural',
    '7': 'Est Urbain',
    '8': 'Est Rural',
    '9': 'Sud-Ouest Urbain',
    '10': 'Sud-Ouest Rural',
    '11': 'Centre-Nord Urbain',
    '12': 'Centre-Nord Rural',
    '13': 'Centre-Ouest Urbain',
    '14': 'Centre-Ouest Rural',
    '15': 'Plateau-Central Urbain',
    '16': 'Plateau-Central Rural',
    '17': 'Nord Urbain',
    '18': 'Nord Rural',
    '19': 'Centre-Est Urbain',
    '20': 'Centre-Est Rural',
    '21': 'Centre Urbain',
    '22': 'Centre Rural',
    '23': 'Cascades Urbain',
    '24': 'Cascades Rural',
    '25': 'Centre-Sud Urbain',
    '26': 'Centre-Sud Rural',
}


def sample(df):
    """``sample`` post-processor: extend the welfare file with the p1 households.

    ``df`` is the concatenation ``data_info.yml`` asks for, at ``(t, i)``: one row
    per welfare household (which carries ``hhweight``), then one row per food item of
    every household of ``emc2014_p1_conso7jours`` (which has no such column, so its
    ``weight`` and ``panel_weight`` are NaN).  Returned: the welfare rows first,
    then one row for each household the welfare file does not hold, in
    first-seen order, with ``v`` = ``zd``, ``Rural`` from ``milieu``, ``weight`` and
    ``panel_weight`` NA.  Ethiopia's agriculture-cover households follow the same
    rules (GH #1120, ``ethiopia.with_agriculture_cover_households``), each enforced:

    * the added file is item grain, so a household's rows must agree on ``v``,
      ``Rural`` and ``strata`` before they are reduced to one;
    * ``strata`` is spelled as the welfare file spells it.  The food file records the
      same stratum as a code (``BM_R``) where the welfare file has a number, so the
      code is translated through the households both files hold, and a translation
      that is not one-to-one, or a code it does not reach, RAISES.

    Nothing is guessed, and no value here is a construction: each is the survey's own
    answer for that household. After the proof and extension, only ``strata`` is
    decoded from the welfare spelling through its own reversible #1573 lookup;
    all other fields, NA weights, row order and attrs remain unchanged.
    """
    names = list(df.index.names)
    flat = df.reset_index()
    has_weight = flat['weight'].notna()
    welfare = flat[has_weight]
    if welfare['i'].duplicated().any():
        raise EmcSampleError(
            'Burkina_Faso/2014 sample: emc2014_welfare.dta repeats a household.')
    added = flat[~has_weight]
    vary = added.groupby('i')[['v', 'Rural', 'strata']].nunique(dropna=False)
    n_vary = int((vary > 1).any(axis=1).sum())
    if n_vary:
        raise EmcSampleError(
            f'Burkina_Faso/2014 sample: {n_vary} household(s) carry more than one '
            'zd / milieu / strate across their rows of the p1 food file; which is '
            "the household's is not something the survey says.")
    pairs = (welfare[['i', 'strata']]
             .merge(added[['i', 'strata']].drop_duplicates(), on='i',
                    suffixes=('_welfare', '_food'))
             .dropna()[['strata_food', 'strata_welfare']].drop_duplicates())
    if pairs['strata_food'].duplicated().any() or pairs['strata_welfare'].duplicated().any():
        raise EmcSampleError(
            'Burkina_Faso/2014 sample: strate is not one-to-one between '
            'emc2014_welfare.dta and the p1 food file.')
    new = added[~added['i'].isin(welfare['i'])].drop_duplicates('i').copy()
    strata = new['strata'].map(pairs.set_index('strata_food')['strata_welfare'])
    if strata.isna().any():
        raise EmcSampleError(
            f"Burkina_Faso/2014 sample: {int(strata.isna().sum())} added household(s) "
            'carry a strate the households of both files never use.')
    new['strata'] = strata
    out = pd.concat([welfare, new], ignore_index=True).set_index(names)
    out.attrs = dict(df.attrs)
    # Do not alter either operand of the food-to-welfare correspondence above.
    # Unknown nonmissing codes and true NA pass through without a guessed label.
    out['strata'] = out['strata'].replace(_EMC_2014_STRATA_LABELS)
    return out


# ---------------------------------------------------------------------------
# The four quarterly passages (GH #851 / charter §2.7)
# ---------------------------------------------------------------------------
#
# The EMC 2014 is a CONTINUOUS survey.  ``Report.pdf`` p. 20, quoted verbatim
# in ``Burkina_Faso/_/CONTENTS.org``: « Le dispositif de l'EMC a prévu la
# reconduite de l'ensemble des ménages enquêtés au premier passage aux trois
# passages suivants ».  Each passage re-asks the 7-day food module, so the
# wave delivers 4 x 7 = 28 days of exposure in four INDEPENDENT recalls.
#
# None of the four ``emc2014_p{1..4}_conso7jours_16032015.dta`` files carries a
# passage column — the passage lives in the FILENAME.  ``data_info.yml`` maps
# ``visit`` onto one of these constants per file (see the comment there for why
# the constant has to ride on a column reference).  They take the row that
# df_data_grabber hands them and ignore it.
def visit_p1(_row):
    """Passage 1 of the EMC 2014 continuous survey.  Constant."""
    return 1


def visit_p2(_row):
    """Passage 2 of the EMC 2014 continuous survey.  Constant."""
    return 2


def visit_p3(_row):
    """Passage 3 of the EMC 2014 continuous survey.  Constant."""
    return 3


def visit_p4(_row):
    """Passage 4 of the EMC 2014 continuous survey.  Constant."""
    return 4


# The `u` (unit) sentinel — GH #842 / #847, and here it is load-bearing.
#
# Only passage 1 fields the quantity grid (`qachat` / `uachat` / `qautocons`);
# passages 2-4 record MONEY ONLY (`achat`, `autocons`, `cadeau`).  So `uachat`
# does not exist in three of the four files and `u` arrives NaN for every one
# of their rows (and for the 55,205 passage-1 rows whose `uachat` is blank).
#
# `u` is a DECLARED index level, and pandas `groupby(dropna=True)` DELETES a
# row with a NaN key.  Measured on the pre-fix build: 460,438 of 557,822 rows
# (82.5%) were deleted by `_normalize_dataframe_index`, taking 76.5% of the
# wave's reported food expenditure with them — CFA 342,110,515 extracted,
# CFA 80,286,096 served.  That is the worst instance in the corpus of the
# NaN-index-key class (CLAUDE.md "Grain Collapse" §3b; `.coder/ledger/
# 323-framework.md` §6 names this exact cell).  Without the sentinel the
# `visit` level below would be cosmetic: passages 2-4 never reach the index.
#
# `Unknown` is the corpus-canonical spelling (lsms_library/data_info.yml `u`;
# Niger `niger.py::U_NA`, Uganda `crop_production`).
#
# CONSUMER RULE: `u == 'Unknown'` is NOT a unit.  Almost all of these rows
# carry an Expenditure and no physical quantity (the money-only passages and
# items, on all three `s` since GH #1442).  The exceptions are 56 passage-1
# produced / inkind rows (41 + 15) whose quantity was recorded without its unit
# (GH #864); several of those
# quantities look like CFA amounts keyed into the quantity box.  Exclude
# `Unknown` rows before any per-unit price or kg conversion, and report how
# many you excluded.
U_NA = 'Unknown'


def _fill_missing_u(df):
    """Replace a missing ``u`` index level with :data:`U_NA`.

    Rows are never added or removed — only the value of an already-present
    ``u`` changes.  Mirrors ``Niger/_/niger.py::fill_missing_u``.
    """
    names = list(df.index.names or [])
    if 'u' not in names:
        return df
    flat = df.reset_index()
    flat['u'] = flat['u'].astype('string').fillna(U_NA)
    out = flat.set_index(names)
    out.attrs = dict(df.attrs)
    return out


# ---------------------------------------------------------------------------
# Section C: three disjoint blocks, each in its own unit (GH #864)
# ---------------------------------------------------------------------------
#
# Questionnaire_EMC_2014_Passage_1.pdf, section C (PDF pp. 15-18), asks for each
# item C04 « la quantite totale et la valeur des achats consommes [...] », C05
# the same for own production and C06 for gifts / in-kind / barter -- each block
# with its OWN quantity, unit and value boxes.  The file's labels bind them:
# qachat/uachat/achat = C04, qautocons/uautocons/autocons = C05,
# qcadeau/ucadeau/cadeau = C06.  So:
#
# * ``qachat`` is the PURCHASED quantity.  The shared
#   ``food_acquired_to_canonical`` read it as a total and served
#   ``(qachat - qautocons).clip(0)``: 283 passage-1 rows carry both, 238 of
#   them clipped to 0 (the 219 served zeros) and 45 subtracted across units.
# * own production is served in ``uautocons``, not in the purchase unit
#   ``uachat``: on the old shape 11,123 of 11,418 produced rows carried
#   ``u = 'Unknown'`` although their own unit was recorded.
# * the C06 gift quantity ``qcadeau`` (1,468 rows > 0) is served as
#   ``s = 'inkind'`` in ``ucadeau``.
#
# @ligon's rulings, 2026-11-03 and (GH #1442) 2026-11-04.  Every served number is a
# direct survey answer (each block's quantity and value), so nothing here is a
# registered derivation.  ``Expenditure`` is the block's own "Montant en fcfa":
# ``achat`` on purchased rows, ``autocons`` on produced rows, ``cadeau`` on inkind
# rows, as Uganda serves ``value_own`` and ``value_inkind``.  The EHCVM waves leave it
# NA on those rows only because EHCVM asks no value.  C02 ``mtt_dep`` stays unread:
# it is outlay, a different question.
#
# A quantity the survey did not ask for stays NaN: passages 2-4 have no
# quantity grid, and the printed passage-1 grid has no quantity boxes for nine
# items (Sel, Oignons, Soumbala, Feuilles, Gombo, Pate d'arachide, Haricot,
# Beurre de Karite, Fruits).  Nothing is filled with 0, so no NaN has to be
# restored afterwards.  So a block with money and no quantity is served as a
# money-only row, ``Quantity`` NaN and, with no unit recorded, ``u = 'Unknown'``.
_BLOCKS = (
    # s,           quantity column, unit column (None = the index's `u`), value
    ('purchased', 'Quantity',      None,           'Expenditure'),
    ('produced',  'Produced',      'ProducedUnit', 'ProducedValue'),
    ('inkind',    'GiftQuantity',  'GiftUnit',     'GiftValue'),
)


def _unit_label(value):
    """The block's unit label, formatted as the ``u`` idxvar is (``format_id``
    strips surrounding whitespace); missing stays missing."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    return format_id(value)


def _section_c_to_canonical(part):
    """One passage's wide frame -> canonical long form on ``s``.

    ``part`` is indexed ``(t, v, i, j, u[, visit])`` with ``u`` = ``uachat``
    and columns ``Quantity`` / ``Expenditure`` (C04), ``Produced`` /
    ``ProducedUnit`` / ``ProducedValue`` (C05), ``GiftQuantity`` / ``GiftUnit`` /
    ``GiftValue`` (C06).  A block's columns may be absent (a test frame, or a
    passage file that lacks them); they are then treated as all-NaN.  Returns a
    frame indexed ``(t, v, i, j, u, s)`` with ``Quantity`` / ``Expenditure``, each
    block kept where its quantity or its value is ``> 0``, in its own unit, with
    both exactly as reported (NaN where not asked).

    A missing unit is left NaN here; the caller's :func:`_fill_missing_u`
    turns it into the ``Unknown`` sentinel.
    """
    work = part.reset_index()
    if 'visit' in work.columns:
        work = work.drop(columns=['visit'])
    keys = ['t', 'v', 'i', 'j']
    pieces = []
    for source, qcol, ucol, xcol in _BLOCKS:
        qty = pd.to_numeric(work[qcol], errors='coerce') if qcol in work \
            else pd.Series(float('nan'), index=work.index)
        value = pd.to_numeric(work[xcol], errors='coerce') if xcol and xcol in work \
            else pd.Series(float('nan'), index=work.index)
        if ucol is None:
            unit = work['u']
        elif ucol in work:
            unit = work[ucol].astype(object).map(_unit_label)
        else:
            unit = pd.Series(None, index=work.index, dtype=object)
        keep = (qty > 0) | (value > 0)
        block = work.loc[keep, keys].copy()
        block['u'] = unit[keep].values
        block['s'] = source
        block['Quantity'] = qty[keep].values
        block['Expenditure'] = value[keep].values
        pieces.append(block)
    out = pd.concat(pieces, ignore_index=True)
    return out.set_index(keys + ['u', 's'])


# ---------------------------------------------------------------------------
# Encoding safety net for the `food_acquired` labels (GH #794 / #805)
# ---------------------------------------------------------------------------
#
# `emc2014_p{1..4}_conso7jours_16032015.dta` write their value labels in
# cp1252.  Since GH #805 the reader re-decodes them (``get_dataframe`` ->
# ``local_tools._redecode_cp1252``), so the `product` labels arrive clean --
# ``\u0152ufs``, ``Cube (Maggi, Jumbo,\u2026)``, ``Feuilles (oseilles,
# baobab, boulvaka\u2026`` -- and the parent `_/categorical_mapping.org`
# keys them clean.  This hook used to carry a wave-level ``_decode_cp1252``
# and a whole-value ``_J_FIX`` for the Feuilles label (whose U+0085 the org
# reader stripped from any key); both are retired with #805.
#
# THE CROSSWALK RUNS FIRST: `data_info.yml` maps `j` through `harmonize_food`
# on the raw label inside df_data_grabber, before this hook sees the frame.
# What remains below is a SAFETY NET for a label the crosswalk did not
# absorb: a UTF-8-as-latin-1 double encoding (`_decode_mojibake`, the 2018-19
# class -- a clean label round-trips unchanged; #805 deliberately leaves
# that class alone).  It exists so that a future uncovered label is served
# legible rather than as mojibake.


def _decode_mojibake(value):
    """Reverse a UTF-8-read-as-latin-1 double encoding (``bÃ©`` -> ``bé``;
    mirrors ``Niger/2018-19/_/mapping.py``).  A string that does not
    round-trip is returned unchanged, so clean French survives."""
    if not isinstance(value, str):
        return value
    try:
        return value.encode('latin-1').decode('utf-8')
    except (UnicodeEncodeError, UnicodeDecodeError):
        return value


def _repair_label(value):
    if not isinstance(value, str):
        return value
    return _decode_mojibake(value)


def _repair_index_labels(df, levels=('j', 'u')):
    """Apply :func:`_repair_label` to the named string index levels.  Rows
    are never added or removed; only label values change."""
    names = list(df.index.names or [])
    todo = [n for n in levels if n in names]
    if not todo:
        return df
    arrays = []
    changed = False
    for name in names:
        level = df.index.get_level_values(name)
        if name in todo:
            repaired = level.map(_repair_label)
            changed = changed or not repaired.equals(level)
            arrays.append(repaired)
        else:
            arrays.append(level)
    if not changed:
        return df
    out = df.copy()
    out.index = pd.MultiIndex.from_arrays(arrays, names=names)
    return out


def food_acquired(df):
    """``food_acquired`` post-processor: per-passage canonical reshape.

    ``grab_data`` concatenates the four passage files before calling this hook,
    so by the time we see the frame the only thing distinguishing a passage-3
    row from a passage-1 row is the ``visit`` column stamped per file in
    ``data_info.yml``.  Reshape each passage SEPARATELY and re-stamp ``visit``
    onto the index with :func:`build_transforms.add_visit_level`, which is the
    library's declared spelling for a recall-occasion level (its docstring
    names this very wave).

    Why the level has to exist: ``food_acquired`` is in
    ``feature._ADDITIVE_MEASURE_COLUMNS``, so without ``visit`` the four
    passages land on ONE ``(t, v, i, j, u, s)`` tuple and are SUMMED into a
    single figure presented as a 7-day number.  Adding a level never reduces
    grain — the analyst who wants the 28-day total sums ``visit`` themselves,
    and ``Feature('food_acquired')`` still does exactly that (it drops the
    non-canonical level and sums the additive columns, as it does for
    GhanaLSS's ~12 visits, GH #501).

    ``visit`` is an int 1-4 matching the passage number in the source
    filename.

    Each passage is reshaped by :func:`_section_c_to_canonical` (GH #864):
    C04 / C05 / C06 become ``purchased`` / ``produced`` / ``inkind`` rows, each
    in its own unit, with a quantity that was not asked left NaN.  Then two
    value-only steps (no row is added or removed): a missing ``u`` becomes the
    ``Unknown`` sentinel (:func:`_fill_missing_u`), and
    :func:`_repair_index_labels` applies the GH #794 safety net on ``j`` /
    ``u`` (a UTF-8 double encoding; the cp1252 class is repaired by the reader
    since GH #805), after the build-time crosswalk.
    """
    if 'visit' not in df.columns:
        # Defensive: a caller (or a future config edit) that does not stamp the
        # passage still gets the canonical shape, but must not silently serve a
        # 4x-summed figure as if it were one recall.
        raise KeyError(
            "Burkina_Faso/2014 food_acquired: no `visit` column.  The four EMC "
            "passages are independent 7-day recalls and MUST carry a visit "
            "level; see the food_acquired block of 2014/_/data_info.yml.")

    # `groupby` drops NaN keys, so an unstamped row would VANISH here -- the
    # very failure mode this whole change exists to close (a NaN on `u` was
    # deleting 82.5% of the wave).  A NaN `visit` can only mean the per-file
    # override lost its column, which is a config bug: say so, do not eat rows.
    n_missing = int(df['visit'].isna().sum())
    if n_missing:
        raise ValueError(
            f"Burkina_Faso/2014 food_acquired: {n_missing} of {len(df)} rows "
            "carry no `visit`.  The per-file `visit_p{n}` stamp in "
            "2014/_/data_info.yml did not fire for some file (a missing source "
            "column degrades to NaN under `missing_ok`); groupby would delete "
            "those rows silently.")

    out = []
    for passage, part in df.groupby('visit', sort=True):
        canonical = _section_c_to_canonical(part)    # drops the visit column
        out.append(add_visit_level(canonical, visit=int(passage)))
    result = _fill_missing_u(pd.concat(out))
    return _repair_index_labels(result)


# Relationship (B5) code 6 is stored in emc2014_p1_individu_27022015.dta
# as ``Fr\xe8re/s?ur`` -- a literal 0x3F where the oe ligature belongs
# (the rest of the label set is clean Latin-1: ``P\xe8re / m\xe8re``,
# ``Sans lien de parent\xe9``).  The ``?`` is in the file, so no
# ``encoding=`` choice recovers it (utf-8 fails, latin-1 and cp1252 both
# return the ``?``; measured 2026-09-07): a lossy conversion upstream of
# the published file.  The clean label keeps the EMC 2014 vocabulary's
# ``/`` (``Petit fils/fille``, ``P\xe8re / m\xe8re``) rather than the
# EHCVM comma form the 2018-19 / 2021-22 waves serve, and resolves in
# kinship.yml through the existing ``Fr\xe8re/S\u0153ur`` key.  Before this
# hook ``Fr\xe8re/s?ur`` was itself a kinship.yml key (2,599 rows); it is
# not any more (GH #801).  Whole-value replacement, never a substring.
_RELATIONSHIP_FIX = {'Fr\u00e8re/s?ur': 'Fr\u00e8re/s\u0153ur'}


def household_roster(df):
    """``household_roster`` post-processor: restore the one Relationship
    label the source file ships with a literal ``?`` (see
    ``_RELATIONSHIP_FIX``; GH #801).  No other transformation."""
    if 'Relationship' in df.columns:
        df['Relationship'] = df['Relationship'].replace(_RELATIONSHIP_FIX)
    return df


# ---------------------------------------------------------------------------
# cluster_features: a zd's most common province (GH #1060)
# ---------------------------------------------------------------------------
#
# EMC 2014 records `province` per household, and it varies within 94 of the 900
# zd (`region` and `milieu` never do).  It is a source property, not a config
# error: emc2014_welfare.dta agrees with the logement file household for
# household.  90 households in 67 of those zd name a province outside their zd's
# region, which reads as miscoding rather than an EA straddling a boundary.
#
# The hook makes the rows of a zd AGREE, and it stamps every one of them, so the
# (t, v) collapse downstream is lossless and carries the key on the row it
# selects.  Core does not aggregate; this is the wave doing it, by name.  Keep the
# row order: a tied zd is resolved by the collapse, which takes its first row.
ZD_MODAL_PROVINCE_DERIVATION = 'Burkina_Faso::cluster_features::zd-modal-province'

_LOGEMENT_FILE = 'emc2014_p1_logement_27022015.dta'


def _modal_province_by_zd(zd, province):
    """``{zd: province}`` for each zd naming more than one province, where one
    of them is strictly the most common.  A tied zd is absent: nothing here
    breaks a tie (the ruling on GH #1060)."""
    counts = (pd.DataFrame({'zd': zd, 'province': province})
              .dropna()
              .value_counts()
              .rename('n')
              .reset_index())
    by_zd = counts.groupby('zd')
    leaders = counts[(by_zd['province'].transform('size') > 1)
                     & (counts['n'] == by_zd['n'].transform('max'))]
    sole = leaders[~leaders['zd'].duplicated(keep=False)]
    return dict(zip(sole['zd'], sole['province']))


def derive_zd_modal_province(df):
    """Serve the most common province of a zd whose households disagree.

    Takes a household-grain frame with a ``v`` index level and a ``District``
    column.  Every row of a zd with a strict mode gets that mode in ``District``
    and the registry key in ``Derivation``, including a zd whose served value
    would have been the mode anyway: the key describes the construction, not
    whether it moved the value.  The other 806 zd and the 2 tied zd are returned
    untouched and carry no key.  Row order is preserved.
    """
    out = df.copy()
    zd = out.index.get_level_values('v').to_numpy(dtype=object)
    target = pd.Series(zd, dtype=object).map(
        _modal_province_by_zd(zd, out['District'].to_numpy(dtype=object))
    ).to_numpy(dtype=object)
    constructed = pd.notna(target)
    district = out['District'].to_numpy(dtype=object, copy=True)
    district[constructed] = target[constructed]
    out['District'] = pd.Series(district, index=out.index, dtype=out['District'].dtype)
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[constructed, 'Derivation'] = ZD_MODAL_PROVINCE_DERIVATION
    return out


def cluster_features(df):
    """``cluster_features`` post-processor: see :func:`derive_zd_modal_province`."""
    return derive_zd_modal_province(df)


def inputs_cluster_features(wave='2014'):
    """The registry `inputs` callable: the raw logement answers of every zd whose
    served ``District`` is constructed, one row per household, at ``(t, v, menage)``.

    ``province`` is what the survey recorded; a user who wants another reading of
    a zd re-derives it from here.  A tied zd is not returned, because its served
    value is not constructed: it is the row the collapse selects.
    """
    if wave != '2014':
        raise ValueError(f'{ZD_MODAL_PROVINCE_DERIVATION} covers 2014 only, not {wave!r}')
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    raw = get_dataframe(countries_root() / 'Burkina_Faso' / wave / 'Data' / _LOGEMENT_FILE)
    v = raw['zd'].map(format_id)
    keep = v.isin(list(_modal_province_by_zd(v.to_numpy(dtype=object),
                                             raw['province'].to_numpy(dtype=object))))
    out = raw.loc[keep, ['zd', 'menage', 'region', 'province', 'milieu']].assign(
        t=wave, v=v[keep])
    return out.set_index(['t', 'v', 'menage'])


# ---------------------------------------------------------------------------
# crop_production: the EMC crop lines, source only (GH #824, ruling 2026-12-01)
# ---------------------------------------------------------------------------
#
# @ligon on GH #824 (a), 2026-12-01: "Approve the proposed source-only crop table for
# Burkina Faso 2014 (EMC), as measured on 2026-11-26."  The proposal (the issue body's
# "Burkina Faso 2014 EMC source-backed preview") reads the one held crop file,
# emc2014_agri_caracteristiques_cultures.dta, and serves every recorded crop line as
# recorded.  ``adapt_emc_crops`` below is that adapter: a pure frame function, as
# ``_/s16b_2021.py`` is, so it is tested without the survey; ``crop_production.py`` in
# this directory is its thin driver.  Everything here is the file's own answer:
#
# * THE LINE.  A row with a crop-line ordinal Y01 is a crop line (31,875 of 35,264 in
#   the held file).  Every other row is the cover of a household with no crop line,
#   one each (3,389), carrying no parcel, crop, harvest or sale: not served, and not
#   a zero producer.  ``production_obs`` is the CONSTRUCTED ``row:<source fingerprint>:
#   <n>``, n the zero-based row of the held file before that filter (the 2021-22 rule,
#   GH #1360): Y01/Y02 repeat within one household on six lines, and (household, Y02,
#   crop) on 366, mostly one crop reported in two units, and every line is kept.
# * THE PARCEL.  Y02 is the crop file's own parcel ordinal ("Numero d'ordre des
#   parcelles").  It is NOT the parcel file's field number V00 (Y00 is a crop COUNT),
#   and nothing here joins the parcel file: ``plot_id`` is ``Y02=<n>``, qualified by its
#   source so it cannot be read as an EHCVM ``{field}_{parcel}`` id, and no parcel area
#   or plot_features row is bridged to it (held by the ruling).  Y02 = 99 (48 lines in
#   13 households) is served as ``Y02=99`` like any ordinal, though it reads as a code:
#   a count of parcels counts it as one parcel per household.
# * THE CROP.  Y04B by code, the file's own label through ``harmonize_food`` (the
#   2018-19 rule).  A code the file leaves bare (50, four lines) keeps its source-
#   qualified identity ``Unknown [Burkina_Faso 2014 Y04B=50]``; a blank code (26 lines)
#   is the canonical ``unknown_crop``.
# * THE AMOUNTS.  Y09A/Y09B/Y09C are the quantity already harvested for the 2014/15
#   campaign, its unit and the kilograms per ONE such unit: ``Quantity``, ``u`` and
#   ``KgFactor``.  Y22A/Y22B/Y22C/Y23 are the quantity already sold, ITS OWN unit, the
#   kilograms per ONE sold unit and the proceeds: ``Quantity_sold``, ``Unit_sold``,
#   ``KgFactor_sold`` and ``Value_sold``.  The two factors are never borrowed across.
#   Y09C and Y22C are mostly kg per ONE unit but sometimes the line's TOTAL (399 harvest
#   and 38 sale answers equal the quantity times the unit's stated mass); nothing in a
#   line says which, so both are served as recorded and the counts are disclosed in
#   _/CONTENTS.org (ruling @ligon 2026-12-02, "Serve, disclose the counts").
#   The sale is to date, not an annual total; nothing is filled (Y21 'Non' leaves the
#   sale NA, as recorded), masked or summed.  Neither block asks the crop's state, so
#   ``condition`` is ``unknown_condition`` on every row.
# * UNITS.  Decoded by code against the file's own label set (Y09B and Y22B carry the
#   same seven), a bare code keeps ``Unknown [Burkina_Faso 2014 Y09B=<code>]``, and the
#   label is served as the API serves it (``served_units``: ``Kilogramme`` -> ``Kg``,
#   ``Plat Yoruba`` -> ``Plat yorouba``), so ``u`` and ``Unit_sold`` share one spelling.
#   A blank harvest unit is ``Unknown``; a blank sold unit stays NA (the 2018-19 contract).
# * COMPLETION.  Y07 'Non' ("Avez-vous fini la recolte de cette culture?") with a
#   recorded Y09A is keyed ``Burkina_Faso::crop_production::harvest-to-date``, the key
#   2021-22 carries: the quantity is the part harvested so far, not the season.
# * ``intercropped`` is Y03 (1 'Pure' False, 2 'Association de cultures' True; a code
#   the file leaves bare is NA).  ``harvest_month`` has no source and is NA.
# * NATIVE CODES, as ``_/s16b_2021.py`` retains its own: ``Y01``, the crop-line ordinal
#   (present on every line, by definition of a line), and ``Y07``, the completion code
#   as recorded (1 Oui, 2 Non, NA unanswered), both Int64.  ``Y01`` is also what keeps a
#   line whose every other answer is blank (three lines with no crop, harvest or sale)
#   from the finaliser's all-null drop (``country._finalize_result``,
#   ``dropna(how='all')``): the ruling approves 31,875 lines, and a blank line is a line
#   (EMC_235005, EMC_365003, EMC_454001).  2018-19 has no such column and still loses
#   its six blank lines there.
EMC_CROP_SOURCE = 'emc2014_agri_caracteristiques_cultures.dta'
EMC_CROP_WAVE = '2014'
KEY_HARVEST_TO_DATE = 'Burkina_Faso::crop_production::harvest-to-date'
EMC_CROP_NA = 'unknown_crop'
EMC_PLOT_NA = 'unknown_plot'
EMC_CONDITION_NA = 'unknown_condition'
EMC_UNIT_NA = 'Unknown'
EMC_CROP_INDEX = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']
# The order of the EHCVM waves' columns as the country table already serves them, then
# the columns 2014 adds.  The waves are concatenated 2014 first, and pandas orders the
# union by the first frame, so a 2014 frame in any other order would reorder every
# served row's columns.  The columns 2014 does not ask (no state is asked, no kg TOTAL)
# are written NA, in the dtype the EHCVM builders write.
EMC_CROP_COLUMNS = ['Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold', 'harvest_month',
                    'intercropped', 'condition_native', 'Condition_sold',
                    'condition_sold_native', 'Quantity_kg', 'Quantity_sold_kg', 'Derivation',
                    'KgFactor', 'KgFactor_sold', 'Y01', 'Y07']
_EMC_NOT_ASKED = {'condition_native': 'string', 'Condition_sold': 'string',
                  'condition_sold_native': 'string', 'Quantity_kg': 'Float64',
                  'Quantity_sold_kg': 'Float64'}
# The crop line's own answers, as the file names them.  The cover-only rows carry none.
EMC_LINE_FIELDS = ('Y02', 'Y03', 'Y04B', 'Y07', 'Y09A', 'Y09B', 'Y09C',
                   'Y22A', 'Y22B', 'Y22C', 'Y23')
_EMC_FLAGS = {'Y03': {1: 'Pure', 2: 'Association de cultures'}, 'Y07': {1: 'Oui', 2: 'Non'}}


def _emc_qualified(field, code):
    return f'Unknown [Burkina_Faso {EMC_CROP_WAVE} {field}={int(code)}]'


def _emc_code_labels(labelled, codes, field):
    """``{code: label or None}`` of one variable from its labelled and numeric reads.
    A code the file leaves bare (the labelled read returns the number) maps to None.
    A code read with two different labels is refused."""
    num = pd.to_numeric(codes, errors='coerce')
    out = {}
    for code, label in zip(num, labelled):
        if pd.isna(code):
            continue
        bare = not isinstance(label, str)
        out.setdefault(int(code), set()).add(None if bare else label.strip())
    bad = sorted(c for c, labels in out.items() if len(labels) > 1)
    if bad:
        raise ValueError(f'{EMC_CROP_SOURCE} {field}: codes read with two labels: {bad}')
    return {c: next(iter(labels)) for c, labels in sorted(out.items())}


def _emc_decode(labelled, codes, field):
    """Each row's label by code: the file's own label, the source-qualified identity of a
    bare code, NA for a blank."""
    table = _emc_code_labels(labelled, codes, field)
    num = pd.to_numeric(codes, errors='coerce')
    return pd.Series([pd.NA if pd.isna(c) else (table[int(c)] or _emc_qualified(field, c))
                      for c in num], index=codes.index, dtype='string')


def _emc_served(labels, served_units):
    """``labels`` (NA-bearing) as the API serves them, through ``served_units``."""
    known = pd.unique(labels.dropna().to_numpy(dtype=object))
    table = dict(zip(known, served_units(known)))
    return labels.map(lambda x: table[x] if pd.notna(x) else pd.NA).astype('string')


def _emc_flag(labelled, codes, field):
    """Codes 1/2 of an Oui/Non-style flag, checked against the file's own labels."""
    expected = _EMC_FLAGS[field]
    table = _emc_code_labels(labelled, codes, field)
    wrong = {c: table[c] for c in expected if table.get(c) not in (None, expected[c])}
    if wrong:
        raise ValueError(f'{EMC_CROP_SOURCE} {field}: unexpected labels {wrong}')
    return pd.to_numeric(codes, errors='coerce').astype('Int64')


def emc_crop_observations(n_rows, source_path, *, script_path):
    """Constructed ``row:<fingerprint>:<n>`` tokens for the crop file (the Burkina
    2021-22 and Niger 2021-22 rule, GH #1360).  ``n`` is the zero-based row of the file
    as read, BEFORE any filter, so a token names one physical line of one held release;
    the fingerprint is ``source_fingerprint`` of the literal path the script reads, and a
    source without a DVC sidecar is refused."""
    import numpy as np

    from lsms_library.local_tools import source_fingerprint
    path = _Path(source_path)
    if not path.is_absolute():
        path = _Path(script_path).resolve().parent / path
    reference = source_fingerprint(path.resolve())
    if not reference.startswith('dvc:'):
        raise ValueError('Burkina_Faso 2014 constructed crop observations require a declared sidecar')
    return 'row:' + reference + ':' + pd.Series(np.arange(n_rows)).astype('string')


def emc_crop_lines(codes):
    """Boolean mask of the crop lines (Y01 present).  Refuses a cover-only row that
    carries any line answer: such a row would be a line the filter silently drops."""
    line = pd.to_numeric(codes['Y01'], errors='coerce').notna().to_numpy()
    stray = codes.loc[~line, list(EMC_LINE_FIELDS)].notna().any(axis=1)
    if stray.any():
        raise ValueError(f'{EMC_CROP_SOURCE}: {int(stray.sum())} row(s) without Y01 carry '
                         'a crop-line answer')
    return line


def emc_crop_labels(labelled, codes, crop_map):
    """The served crop of each line from Y04B (labelled and numeric reads): the file's
    label through ``harmonize_food`` (``crop_map``), the source-qualified identity of a
    bare code, ``unknown_crop`` for a blank.  One rule for the adapter and the registry
    ``inputs``."""
    crop = _emc_decode(labelled, codes, 'Y04B')
    named = crop.notna() & ~crop.str.startswith('Unknown [').fillna(False)
    crop = crop.where(~named, crop.map(lambda x: crop_map.get(x, x) if pd.notna(x) else x))
    return crop.fillna(EMC_CROP_NA)


def emc_plot_ids(y02):
    """``Y02=<n>``: the crop file's own parcel ordinal, qualified by its source.  A blank
    ordinal is the canonical ``unknown_plot``."""
    num = pd.to_numeric(y02, errors='coerce')
    return pd.Series([EMC_PLOT_NA if pd.isna(n) else f'Y02={format_id(n)}' for n in num],
                     index=y02.index, dtype=object)


def adapt_emc_crops(labelled, codes, observations, *, crop_map, served_units):
    """The served 2014 ``crop_production`` frame (see the block comment above).

    ``labelled`` and ``codes`` are the crop file read with and without value labels, row
    for row; ``observations`` its ``production_obs`` tokens, one per row of the file.
    ``crop_map`` is ``harmonize_food`` (Original -> Preferred Label); ``served_units``
    maps an array of unit labels to the labels the API serves.  Pure: no IO.
    """
    from lsms_library.ehcvm import stamp_harvest_to_date

    if not (len(labelled) == len(codes) == len(observations)):
        raise ValueError('adapt_emc_crops: the two reads and the tokens differ in length')
    if not (labelled.index.equals(codes.index)):
        raise ValueError('adapt_emc_crops: the two reads are not row for row')
    line = emc_crop_lines(codes)
    lab = labelled.loc[line]
    num = codes.loc[line]
    obs = pd.Series(pd.array(observations, dtype='string'), index=codes.index).loc[line]

    hh = pd.Series([_emc_i(z, m) for z, m in zip(num['zd'], num['menage'])],
                   index=num.index, dtype=object)
    if hh.isna().any():
        raise ValueError(f'{EMC_CROP_SOURCE}: a crop line with no zd or menage')

    crop = emc_crop_labels(lab['Y04B'], num['Y04B'], crop_map)

    unit = _emc_served(_emc_decode(lab['Y09B'], num['Y09B'], 'Y09B'), served_units)
    sold_unit = _emc_served(_emc_decode(lab['Y22B'], num['Y22B'], 'Y22B'), served_units)
    intercrop = _emc_flag(lab['Y03'], num['Y03'], 'Y03').map({1: False, 2: True})
    status = _emc_flag(lab['Y07'], num['Y07'], 'Y07')
    finished = status.map({1: 'Oui', 2: 'Non'})

    def amount(field):
        return pd.to_numeric(num[field], errors='coerce').astype('Float64').array

    df = pd.DataFrame({
        't': EMC_CROP_WAVE,
        'i': hh.to_numpy(dtype=object),
        'plot_id': emc_plot_ids(num['Y02']).to_numpy(dtype=object),
        'crop': crop.to_numpy(),
        'u': unit.fillna(EMC_UNIT_NA).to_numpy(),
        'condition': EMC_CONDITION_NA,
        'production_obs': obs.to_numpy(),
        'Quantity': amount('Y09A'),
        'KgFactor': amount('Y09C'),
        'Quantity_sold': amount('Y22A'),
        'KgFactor_sold': amount('Y22C'),
        'Value_sold': amount('Y23'),
        'Unit_sold': sold_unit.to_numpy(),
        'harvest_month': pd.array([pd.NA] * int(line.sum()), dtype='Float64'),
        'intercropped': pd.array(intercrop.to_numpy(), dtype='boolean'),
        'finished': finished.astype('string').to_numpy(),
        'Derivation': pd.array([pd.NA] * int(line.sum()), dtype='string'),
        'Y01': pd.to_numeric(num['Y01'], errors='coerce').astype('Int64').array,
        'Y07': status.array,
    })
    recorded = df['Quantity'].astype('float64').sum()
    df = stamp_harvest_to_date(df, KEY_HARVEST_TO_DATE).drop(columns='finished')
    if df['Quantity'].astype('float64').sum() != recorded:
        raise ValueError('adapt_emc_crops: the harvest-to-date key moved a quantity')
    df['Quantity'] = df['Quantity'].astype('Float64')
    for col in ('crop', 'u', 'condition', 'production_obs', 'Unit_sold', 'Derivation'):
        df[col] = df[col].astype('string')
    # `str`, as the 2018-19 and 2021-22 builders write it: another dtype here would
    # retype their rows in the concatenated country table.
    df['plot_id'] = df['plot_id'].astype(str)
    for col, dtype in _EMC_NOT_ASKED.items():
        df[col] = pd.array([pd.NA] * len(df), dtype=dtype)
    df = df.set_index(EMC_CROP_INDEX)[EMC_CROP_COLUMNS]
    if not df.index.is_unique:
        raise ValueError('adapt_emc_crops: two lines share a served key')
    if len(df) != int(line.sum()):
        raise ValueError('adapt_emc_crops: a crop line was lost or doubled')
    return df


def _emc_crop_reads():
    """The held crop file, labelled and numeric, from this config tree."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    path = countries_root() / 'Burkina_Faso' / EMC_CROP_WAVE / 'Data' / EMC_CROP_SOURCE
    return (get_dataframe(path, convert_categoricals=True),
            get_dataframe(path, convert_categoricals=False))


def inputs_harvest_to_date(wave):
    """Registry `inputs` of ``Burkina_Faso::crop_production::harvest-to-date``.

    2014: the crop lines answering Y07 'Non' with a recorded Y09A, as recorded, at
    (t, i, plot_id, crop), the served line's grain as in 2021-22, with Y01 and the crop
    code beside them (unique on the 661 keyed lines; (t, i, plot_id) alone repeats on 52).
    2021-22: that wave's own callable, unchanged (the key spans both waves, as Mali's
    spans three)."""
    if wave == '2021-22':
        from lsms_library.derivations import resolve_callable
        return resolve_callable(
            'lsms_library.countries.Burkina_Faso.2021-22._.mapping:inputs_harvest_to_date')(wave)
    if wave != EMC_CROP_WAVE:
        raise ValueError(f'{KEY_HARVEST_TO_DATE} covers 2014 and 2021-22, not {wave!r}')
    from lsms_library.local_tools import get_categorical_mapping
    from lsms_library.paths import countries_root
    labelled, codes = _emc_crop_reads()
    crop_map = get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        dirs=[str(countries_root() / 'Burkina_Faso' / '_') + '/'],
        **{'Preferred Label': 'Preferred Label'})
    line = emc_crop_lines(codes)
    raw, lab = codes.loc[line], labelled.loc[line]
    keep = (pd.to_numeric(raw['Y07'], errors='coerce').eq(2)
            & pd.to_numeric(raw['Y09A'], errors='coerce').notna()).to_numpy()
    crop = emc_crop_labels(lab['Y04B'], raw['Y04B'], crop_map).loc[keep]
    raw = raw.loc[keep]
    out = raw[['zd', 'menage', 'A6', 'Y01', 'Y02', 'Y04B', 'Y07', 'Y08',
               'Y09A', 'Y09B', 'Y09C']].copy()
    out['t'] = wave
    out['i'] = [_emc_i(z, m) for z, m in zip(raw['zd'], raw['menage'])]
    out['plot_id'] = emc_plot_ids(raw['Y02']).to_numpy(dtype=object)
    out['crop'] = crop.to_numpy()
    return out.set_index(['t', 'i', 'plot_id', 'crop'])
