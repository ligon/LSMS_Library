# Formatting functions for EthiopiaRHS (ERHS).
#
# ERHS `hhid` (HH no. for this survey) is unique only WITHIN a peasant
# association, so household identity is the composite (village, hhid)
# -- the EHCVM (grappe, menage) pattern. Pure YAML cannot express a
# composite key; the framework needs a named `i` formatter for the
# list-valued idxvar (see Mali/_/mali.py for the analogous helper).

import warnings

import numpy as np
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.transformations import S_VALUES, U_UNKNOWN
from lsms_library.consumption import melt_aggregates


# Explicit `waves` list (consumed by Country.waves, country.py:1054-1073).
# All 8 ERHS rounds are wired:
#  - 1989/1994a/1994b/1995/1997 (R1-R4): person roster + item-level food.
#  - 1999 (R5): person roster ("11 3.3.99 roster.tab" -> 1999/Data/roster.tab,
#    10,788 person-rows) wired for household_roster + sample/cluster_features;
#    bespoke (t,i) livestock + income from the R5 lvs5/inc5 modules.
#  - 2004 (R6) / 2009 (R7): the IFPRI archive has NO person roster and NO
#    item-level food for R6/R7 -- only pre-aggregated HH-level scalars -- so
#    they are wired as bespoke HH-level (t,i) aggregate waves (consumption,
#    livestock, area_output, and 2009-only hhsize), with sample +
#    cluster_features derived from the consumption-aggregate file's
#    paid/pa (= peasant-association code 1..20) + the erhs_village_* Code
#    tables.  They do NOT fake a roster/food_acquired the data can't support.
# Item-level food_acquired stays 1994-1997 only (R1-R4).
# See _/CONTENTS.org and GH #271 / #277.
waves = ['1989', '1994a', '1994b', '1995', '1997', '1999', '2004', '2009']


# Unit handling (GH #347).  ``u`` carries the harmonized unit label
# ALONE -- the ``harmonize_unit`` Preferred Label for the 1994+ waves
# (1->kg, 2->"100 kg", 3->Chinet, 19->litre, 30->Value -- the
# currency code, canonicalised onto the framework sentinel rather
# than spelled 'Birr', GH #770 -- ...) and the
# raw in-data unit *code* for 1989 (still a unit token, not a food
# label).  A 1994+ code the table does not list is served as its
# integer code ('31', not '31.0'); a missing unit (1989's code 0, or
# a NaN unit on a measured 1994+ row) is U_UNKNOWN.  1989's codes are
# NOT the 1994+ scheme -- its own instrument prints several unit lists,
# and its code 1 is a quintal, not a kilogram (GH #1044; see
# `food_acquired` and _/CONTENTS.org).  An EARLIER design appended the food label
# to non-metric units ("Chinet [Butter]") to coax the framework's
# price-ratio kg inference into a per-good factor; that polluted the
# unit axis with ITEM NAMES (e.g. '0 [Butter]', '5 [Teff]') and is the
# bug reported in #347.  Removed: ``u`` is now a clean unit token, as
# in every other country (Uganda/Malawi/EHCVM).
#
# THE JUSTIFICATION GIVEN HERE WAS FALSE UNTIL 2026-09-09, and is
# recorded rather than quietly rewritten.  It read: "the framework's
# price-ratio inference (transformations.conversion_to_kgs) already
# groups by item ``i`` within each unit".  It does not, and ``i`` is
# the HOUSEHOLD id, not the item.  Before GH #850 that function
# returned ONE factor per unit label for a whole country, with no item
# axis at any step -- so stripping the food label off the unit token
# was right for the reason given in the paragraph above (a unit axis
# must carry units), and wrong for the reason given here.
#
# GH #850 made the claim true: the inference now estimates a factor
# per ``(j, u)`` cell and falls back to the u-pooled factor only where
# that cell is too thin, with the rung reported per row in
# ``food_kg_factors``'s ``KgFactorSource``.  So a single clean unit
# label per good does now recover a per-good factor.


def _norm_village(v):
    """Canonicalize a peasant-association name across source files.

    Village appears as 'Haresaw' in the demographics file (demo123)
    but 'HARESAW' in the food file (food1).  Title-case both so the
    composite household id joins across modules.  '.title()' leaves
    the already-title 'Haresaw' unchanged.
    """
    return str(v).strip().title()


def i(value):
    """Household id formatter, dual-path.

    Composite path (1994+ waves): ``value`` is a row Series
    ``[village, hh_no]`` -- ERHS ``hhid``/``q5``/``q2`` is unique only
    within a village, so identity is the pair, joined as
    ``<village>_<hh_no>``.

    Scalar path (1989): ``value`` is a single already-unique household
    key (the packed 5-digit ``hhid`` = region+PA+HH; one column, fed
    per-cell by ``df[col].apply``).  Just format it.

    A row missing a required component cannot be assigned to a
    household (observed: a food3.dta row with NaN HH number that still
    carries food data).  Return ``pd.NA`` rather than crashing; such
    rows are dropped downstream (the food melt filters them; roster
    NA-index rows fail the sanity no-null-index check, surfacing
    genuinely bad data).
    """
    # Composite: a 2+-element row Series from df[[village, hh]].apply.
    if hasattr(value, 'iloc') and getattr(value, 'size', 1) >= 2:
        v0, v1 = value.iloc[0], value.iloc[1]
        if pd.isna(v0) or pd.isna(v1):
            return pd.NA
        return tools.format_id(_norm_village(v0)) + '_' + tools.format_id(v1)
    # Scalar: single packed household key (1989 hhid).
    if pd.isna(value):
        return pd.NA
    return tools.format_id(value)


#: Canonical grain of `food_acquired` (less `t`, which the framework prepends).
_FOOD_GRAIN = ['i', 'j', 'u', 's']
#: The measures that ride on that grain.
_FOOD_MEASURES = ['Quantity', 'Expenditure']


def _drop_double_punched(flat):
    """Drop food rows that are INDISTINGUISHABLE in the canonical grain.

    GH #323.  The ERHS q36 food module is a one-row-per-food-item roster with
    NO line / transaction / occasion identifier -- all 27 source columns were
    enumerated; q36_1a is a section flag, not a line number.  So two rows equal
    on (i, j, u, s) AND on Quantity AND on Expenditure are not a second,
    distinguishable acquisition: they are the SAME measurement recorded twice
    (a data-entry double-punch -- e.g. food89.dta rows 865/866 are identical in
    EVERY source column, incl. unrelated household-level fields).

    This must happen BEFORE the framework collapses the canonical index, because
    that collapse SUMS the additive measures: `food_acquired` is in feature.py's
    `_ADDITIVE_MEASURE_COLUMNS`, so the sum is unconditional core behaviour (GH
    #501/#514) -- not something this country opts into.  Left in, these rows are
    silently DOUBLE-COUNTED: 1989 hh 20120 Fenugreek reports Quantity 4.0 / 1.0
    Birr where the source recorded 2.0 / 0.5.  Across the five roster waves that
    is 90 rows, 514.9 Quantity and 343.1 Birr of pure overstatement.

    Rows that DIFFER in Quantity or Expenditure are NOT touched -- those are
    real repeat measurements (a household that produced Berbere 1.0 kg and
    30.0 kg) and core's `sum` correctly folds them together.

    JUDGMENT CALL, stated plainly: a household *could* genuinely acquire the
    same item, same unit, same source, same amount, at the same price, twice in
    one recall week; the instrument cannot rule it out, because it records no
    axis on which the two rows differ.  We take the conservative reading and
    drop.  If that call is wrong we UNDERSTATE by these rows (class-2, silently
    missing); summing them OVERSTATES (class-1, silently wrong) -- and for rows
    that are identical on every recorded axis, asserting "two distinct events"
    is the stronger, less defensible claim.
    """
    subset = [c for c in _FOOD_GRAIN + _FOOD_MEASURES if c in flat.columns]
    return flat.drop_duplicates(subset=subset)


def household_roster(df):
    """Make the org table's DELIBERATELY-EMPTY Preferred Labels actually NA.

    GH #813.  `_/categorical_mapping.org` maps three non-relationship codes
    to a blank `Preferred Label`, and says why in as many words:

        "Code -9 ("Head Died and Replaced", round-4 reltn4 interview-status
        sentinel) and any other non-1..16 value are not real relationships;
        they map to an empty Preferred Label so `_expand_kinship` treats
        them as genuine-missing (no spurious kinship warning), same as NaN."

    and, for `erhs_relation_1989`, that codes 11 and 36 are "two single-row
    data-entry errors in demog89_1.relnhhed -- the labelled scheme is 1..9
    only.  Mapped to empty -> NA Relationship".

    The intent is right; the mechanism stops one step short.  A blank org
    cell parses as the empty STRING, and `df_data_grabber` applies the
    `Code -> Preferred Label` dict with `f.get(x, x)`, so the rows arrive
    carrying `''` -- a value, not a missing value.  Measured on the warm
    corpus, exactly the rows the two paragraphs above describe: 76 in 1997
    (reltn4 == -9, the count `1997/_/data_info.yml` itself records) and 2 in
    1989 (relnhhed 11 and 36).  Nothing else in ERHS emits an empty label.

    Served output does not move: `_expand_kinship`'s `_NA_SENTINELS`
    (commit 0d35af6ed) already absorbs `''`, which is why
    `_/CONTENTS.org`'s "zero kinship warnings" is true.  What changes is
    that the CACHED table stops storing a survey-shaped empty string for a
    code the survey never gave a relationship to, and the country stops
    depending on a framework sentinel list to undo its own decode gap.

    The composing myvar path cannot do this: `map_formatting_function`
    returns `(formatting_functions[var_name], mapping_dic)` and
    `df_data_grabber`'s tuple branch (`for i in f: return grabber(df,(s,i))`)
    applies only the FIRST element -- a `Relationship` formatter here would
    REPLACE the org mapping, not run after it.  The table's `df_edit` hook
    is the only country-level lever that sees the decoded label.
    """
    if 'Relationship' not in df.columns:
        return df
    rel = df['Relationship']
    blank = rel.map(lambda x: isinstance(x, str) and not x.strip())
    if blank.any():
        df = df.copy()
        df.loc[blank, 'Relationship'] = pd.NA
    return df


def food_acquired(df):
    """Melt ERHS wide per-source food columns into canonical long form.

    ERHS records, per (household, item), separate quantities + units
    for three acquisition sources.  This is a new pattern: the
    framework helper (transformations.food_acquired_to_canonical)
    assumes a single unit with purchased = Total - Produced and no
    in-kind source, which ERHS does not satisfy.

    Input (df_edit hook, pre-`t`): index (i, j); columns the source
    triplets named q_/u_/e_ for purchased, produced, inkind.

    Output: index (i, j, u, s), columns [Quantity, Expenditure];
    s in {purchased, produced, inkind}.  The framework prepends `t`
    (check_adding_t) and joins `v` from sample() at API time.  A
    measured row whose unit is missing is served ``u = U_UNKNOWN``
    (#1041; GH #1044), not dropped.

    Pass-through path (1989): food89.dta is already long -- one row
    per (hh, item) with a single `source` code, mapped to `s` in the
    wave's data_info.yml, so the frame arrives canonical (no q_/u_/e_
    triplet columns).  Detect that (no 'q_purch'), keep only canonical
    s values (drops the NaN/5/6/7 source rows that have no clean
    purchased/produced/inkind meaning), drop unidentifiable rows, serve
    the missing-unit code 0 as ``U_UNKNOWN`` (GH #1044), and return
    as-is.  Every other 1989 unit code stays raw: it is not the 1994+
    ``harmonize_unit`` scheme (1989's code 1 is a quintal).

    The canonical set is :data:`lsms_library.transformations.S_VALUES` --
    imported, never re-spelled.  This filter used to carry its own narrower
    ``CANON_S = ('purchased','produced','inkind')`` which silently omitted
    ``'other'``, so an ERHS wave that ever emitted ``s='other'`` would have had
    those rows deleted rather than kept (GH #537).  Behaviour-neutral today (no
    ERHS wave emits 'other'), but it removes the second competing definition.

    The drop is deliberate but was previously invisible at runtime; it now
    warns with a count, because for 1989 it discards ~25% of the raw rows.
    Whether the NaN-source rows *should* map to 'other' rather than be deleted
    needs the ERHS 1989 codebook and is tracked separately -- do not guess it.
    """
    flat = df.reset_index()
    if 'q_purch' not in flat.columns:
        idx = [c for c in ('i', 'j', 'u', 's') if c in flat.columns]
        keep = flat['s'].isin(S_VALUES)
        n_drop = int((~keep).sum())
        if n_drop:
            n_nan = int(flat['s'].isna().sum())
            bad = sorted(set(flat.loc[~keep & flat['s'].notna(), 's'].astype(str)))
            warnings.warn(
                f"EthiopiaRHS food_acquired: dropping {n_drop} of {len(flat)} rows "
                f"({n_drop / len(flat):.1%}) whose acquisition source is not one of "
                f"{S_VALUES}: {n_nan} with a missing source code"
                + (f", {n_drop - n_nan} with unmapped code(s) {bad}" if bad else "")
                + ".  These have no clean purchased/produced/inkind meaning; see "
                  "the food_acquired docstring in ethiopiarhs.py.",
                stacklevel=2,
            )
        flat = flat[keep]
        for k in ('i', 'j', 'u'):
            if k in flat.columns:
                flat = flat[flat[k].notna() & (flat[k].astype('string')
                                               .str.strip() != '')]
        # 1989 unitcode carries no value labels in food89.dta, and
        # harmonize_unit is deliberately NOT applied: it is the 1994+
        # scheme, and 1989's is a different one.  The one 1989 instrument
        # held (ERHS_hhquestionnaire_1989.pdf) prints several unit lists.
        # The weekly-food page for cereals/pulses, E3.1, reads 1=Quintal,
        # 2=Dawla, 3=Kunna, 4=Akmada, 5=Ensira, 6=Gurzigne, 7=Silicha,
        # 8=Tassa, 9=Other; E3.2/E3.3 (other foods) are a different list,
        # 1=Packets, ..., 6=Litres, 7=Kilogrammes, ..., 13=Ensira; and D8
        # (bulk food purchases), D9 and D10 run to 18-19 codes -- 1-5, 7, 8
        # as E3.1, 6=Chinet, 9=Sini, ..., 14=Litres, 15=Kilogrammes.  WHICH
        # list the data were entered on is not known.  Cooking oil, an E3.2
        # item, is coded 14 in 49 of its 59 unit-coded rows: on the D-section
        # lists that is Litres, and it is on no E3 list.  That favours one
        # unified data-entry scheme over per-page coding without proving it,
        # and code 21 is on no consumption list held (its only printed 21 is
        # the I-Questionnaire grain-unit list's 'Other').  So ``u`` carries the raw unit
        # *code* here -- a unit token on the unit axis, NOT a food label
        # (#347), and NOT a 1994+ label.
        #
        # In particular code 1 is NOT kilograms (GH #1044).  All 32 of its
        # rows are site-1 cereals (barley/wheat/sorghum), and every list
        # that can apply to a cereal reads 1=Quintal.  Quantity runs
        # 0.125-0.5.  The 9 purchases (7 barley, 1 wheat, 1 sorghum) price
        # at a median 52 Birr/unit; 1994a barley is 1.10 Birr/kg, and
        # 100-130 Birr per quintal in 1994b/1997.  Decoding code 1 alone
        # would give 1989 a kg baseline, and the price-ratio inference would
        # then hand factors to the other raw codes, whose meaning is not
        # settled.
        #
        # Code 0 is on no list: it is the missing-unit sentinel (14 rows,
        # 13 purchased + 1 produced; 8 are value-only purchases with
        # Quantity 0).  #1041: a missing unit is U_UNKNOWN, never a
        # minted spelling -- so the kg ladder serves it ``none`` by rule,
        # not because 1989 happens to have no baseline.  (format_id, auto-
        # applied to this idxvar, also truncates the one 0.5 entry to
        # '0'; that row has no acquisition source and is dropped above.)
        if 'u' in flat.columns:
            flat['u'] = flat['u'].astype('string').str.strip()
            flat.loc[flat['u'] == '0', 'u'] = U_UNKNOWN
        flat = _drop_double_punched(flat)
        return flat.set_index(idx)

    w = df.reset_index()
    specs = [('purchased', 'q_purch', 'u_purch', 'e_purch'),
             ('produced',  'q_prod',  'u_prod',  None),
             ('inkind',    'q_inkind', 'u_inkind', None)]
    frames = []
    for s, q, u, e in specs:
        sub = pd.DataFrame({
            'i': w['i'].values,
            'j': w['j'].values,
            # The unit columns are MYVARS, so format_id is not auto-applied
            # (CLAUDE.md, "format_id ... NOT to myvars").  harmonize_unit
            # decodes a listed code to its label and passes an unlisted one
            # through as the raw float -- 31.0, 37.0, 83.0, 95.0 -- which
            # used to be stringified '31.0' (GH #1044).  format_id here,
            # immediately after the read, serves an unlisted code as its
            # integer code '31' and leaves every label untouched.
            'u': w[u].map(tools.format_id),
            's': s,
            'Quantity': pd.to_numeric(w[q], errors='coerce'),
            'Expenditure': (pd.to_numeric(w[e], errors='coerce')
                            if e else np.nan),
        })
        if 'Derivation' in w.columns:   # 1995 only (GH #1883)
            sub['Derivation'] = w['Derivation'].values
        # Keep a row only if it carries a measurement.
        sub = sub[(sub['Quantity'].fillna(0) > 0)
                  | (sub['Expenditure'].fillna(0) > 0)]
        frames.append(sub)
    out = pd.concat(frames, ignore_index=True)
    # Drop rows with no household id (i is pd.NA when the HH-number
    # key was missing in the source -- see `i` above).
    # ``u`` is the harmonize_unit Preferred Label (e.g. 'kg', 'Chinet',
    # and 'Value' for the currency code 30 -- the canonical
    # currency-denominated sentinel, NOT the currency's name 'Birr',
    # GH #770).  Each row's ``u`` is a clean unit token -- no food label
    # appended (the framework's price-ratio inference recovers per-good
    # factors on its own).
    #
    # A measured row with NO unit is served ``u = U_UNKNOWN``, not
    # dropped (#1041: a missing/blank unit is 'Unknown', never a minted
    # spelling and never a silent drop; the kg ladder serves it ``none``).
    # No 1994+ file uses the missing-unit code 0 (harmonize_unit maps it
    # to a blank, #347); what arrives is a NaN unit on a row that carries
    # an item and a quantity or value -- 214 rows, 494.4 Birr across
    # 1994a-1997 before the double-punch drop below (GH #1044, residual c).
    # These rows used to be deleted here.
    out['u'] = out['u'].astype('string').str.strip()
    out = out[out['i'].notna()]
    out.loc[out['u'].isna() | (out['u'] == ''), 'u'] = U_UNKNOWN
    # Drop rows with no FOOD id.  `j` is an index level, so a NaN here cannot be
    # placed on the item axis at all.  The 1989 path above already filters j;
    # this path did not, leaking 11 NaN-j rows (1995) that pandas then deleted
    # by accident -- groupby(level=...) defaults to dropna=True, so any row with
    # a NaN index key silently VANISHES during the canonical-index collapse
    # (GH #323, and it only bites when the index happens to be non-unique).
    # Dropping them here makes an accident an intentional, symmetric decision:
    # the item is unidentifiable, so the row is dropped LOUDLY rather than
    # guessed at.  Output is unchanged; the honesty is the point.
    out = out[out['j'].notna()]
    out = _drop_double_punched(out)
    out = out.set_index(['i', 'j', 'u', 's'])
    return out


class FoodVillageError(Exception):
    """A food household's recorded village cannot be read (GH #1883).

    Not a ``ValueError`` / ``RuntimeError``: no reader may take it for a
    failed build and serve the wave without its villages.
    """


def food_row(_value):
    """Mark a row that ``sample`` reads from a food file (GH #1883)."""
    return True


def _food_only_households(food, held):
    """One ``(i, v)`` row per food household that ``held`` lacks (GH #1883).

    ``food`` is the food file at item grain: ``i`` = (q1c, household number)
    and ``v`` = the recorded ``q1c``.  Raises :class:`FoodVillageError` when
    the file gave no rows or a row has no ``q1c``.  A row with a village and
    no household number has no household (one row of food3.dta): it adds
    nothing, and a warning counts it.

    The other two refusals, a household with two villages and a ``v`` that
    disagrees with the key, cannot come from the files: the key is made from
    the same ``q1c``.  They guard the YAML and the ``i`` formatter, so that a
    key built from another column cannot serve a wrong village.  A wrong
    ``q1c`` in the file makes a different household and is not detected.
    """
    if food.empty:
        raise FoodVillageError('EthiopiaRHS sample: the food file gave no rows.')
    n_blank = int(food['v'].isna().sum())
    if n_blank:
        raise FoodVillageError(
            f'EthiopiaRHS sample: {n_blank} food row(s) have no q1c, so the '
            "household's village is not recorded.")
    n_unnumbered = int(food['i'].isna().sum())
    if n_unnumbered:
        warnings.warn(
            f'EthiopiaRHS sample: {n_unnumbered} of {len(food)} food row(s) have a '
            'village and no household number, so they add no household.',
            stacklevel=2)
    food = food[food['i'].notna()].assign(v=lambda x: x['v'].map(tools.format_id))
    n_values = food.groupby('i')['v'].nunique()
    if (n_values > 1).any():
        raise FoodVillageError(
            'EthiopiaRHS sample: more than one q1c in the food file for '
            f'{sorted(n_values.index[n_values > 1])[:10]}.')
    key = food['i'].astype(str).str.rpartition('_')[0]
    wrong = key != food['v']
    if wrong.any():
        raise FoodVillageError(
            'EthiopiaRHS sample: q1c disagrees with the household key for '
            f"{sorted(food.loc[wrong, 'i'].unique())[:10]}.")
    return food.loc[~food['i'].isin(held), ['i', 'v']].drop_duplicates('i')


_UNIFORM_WEIGHTS = 'EthiopiaRHS::sample::uniform-weights'


def _sample_households(flat):
    """One row per household in the main source, before food-only additions."""
    if '_present' in flat.columns:
        flat = flat[flat['_present'].notna()]
    return flat[flat['i'].notna()].drop_duplicates(subset='i', keep='first')


def derive_uniform_weights(households):
    """Count each retained household once. Neither weight expands to a population."""
    return pd.DataFrame(1.0, index=households.index, columns=['weight', 'panel_weight'])


def inputs_uniform_weights(wave):
    """Raw keys and any presence field for the households assigned unit weights."""
    from lsms_library import Country
    from lsms_library.paths import countries_root

    spec = Country('EthiopiaRHS', preload_panel_ids=False)[wave].resources['sample']
    files = spec['file']
    # Only the main source receives weights. The second file in 1994b and
    # 1995 supplies geography for households absent from that source.
    filename = files[0] if isinstance(files, list) else files
    key = spec['idxvars']['i']
    fields = [key] if isinstance(key, str) else key
    columns = list(dict.fromkeys([spec['myvars']['v'], *fields]))
    present = spec['myvars'].get('_present')
    if present:
        columns.append(present)
    raw = tools.get_dataframe(countries_root() / 'EthiopiaRHS' / wave / 'Data' / filename,
                              columns=columns, convert_categoricals=False, missing_codes=False)
    raw['i'] = raw[key].map(i) if isinstance(key, str) else raw[key].apply(i, axis=1)
    if present:
        raw['_present'] = raw[present]
    rows = _sample_households(raw)
    return rows.assign(t=wave).set_index(['i', 't'])[columns]


def sample(df):
    """Dedup the per-person / per-HH extract to one row per household.

    ERHS has no household-level cover file, so `sample` is extracted from
    the per-person roster (1989-1999) or the HH-level consumption
    aggregate file (2004/2009): i + v=village.  Collapse to HH grain
    (first row per i). The library gives each retained household a
    weight of 1.0 in both columns. These are equal weights for computing
    unweighted means in this purposive survey. They do not measure
    selection probabilities or expand to a population. Strata repeats
    the geographic code and Rural is always 'Rural'.

    R6-POPULATION FILTER (2004).  consumptionaggregates_123456.tab is a
    pooled R1-R6 file (1598 rows); only the rows with non-NaN cons6 are
    the R6 population (1368 HH).  A wave may pass an optional `_present`
    helper myvar (e.g. _present: cons6) -- rows where it is NaN are
    dropped so the 230 out-of-round HH are not carried into the 2004
    sample (matches the consumption block's R6 filter).  Waves that do
    not provide `_present` (1989-1999, 2009) are unaffected.

    FOOD-ONLY HOUSEHOLDS (1994b, 1995; GH #1883).  Those waves also list
    their food file, whose rows carry `food_row`.  A food household that
    demo123.dta lacks gets a row after the others: the village recorded in
    its own q1c, and `weight` / `panel_weight` NA, because the 1.0 above is
    ours and not the survey's.  No roster row is made.
    """
    flat = df.reset_index()
    food = None
    if 'food_row' in flat.columns:
        is_food = flat['food_row'].notna()
        food, flat = flat[is_food], flat[~is_food]
    flat = _sample_households(flat)
    # v is a myvar here (no auto format_id) but is an idxvar in
    # cluster_features (auto format_id'd) -- format it the same way so
    # the market join (_add_market_index) matches ('1' == '1', not
    # '1.0' != '1').
    flat['v'] = flat['v'].map(tools.format_id)
    flat[['weight', 'panel_weight']] = derive_uniform_weights(flat)
    flat['Derivation'] = pd.Series(_UNIFORM_WEIGHTS, index=flat.index, dtype='string')
    if food is not None:
        flat = pd.concat([flat, _food_only_households(food, flat['i'])],
                         ignore_index=True)
    flat['strata'] = flat['v'].astype('string')
    flat['Rural'] = 'Rural'
    return flat.set_index(['i'])[['v', 'weight', 'panel_weight',
                                  'strata', 'Rural', 'Derivation']]


def cluster_features(df):
    """Dedup the per-person/per-HH extract to one row per village (v).

    Region (named, via erhs_village_region) and District (the woreda's
    in-data name, via erhs_village_woreda) are applied in the wave
    data_info.  1989 supplies neither (demog89_1 has no q1b/q1a) -- keep
    whichever of the two the wave provided so the country-level concat
    fills the rest with NaN.  Collapse to one row per v; Rural='Rural'.

    For 2004/2009 the source is the HH-level aggregate file (one row per
    HH); v = paid/pa (the same numeric peasant-association code 1..20 as
    q1c), so the dedup-to-village + erhs_village_* Code-table mapping
    yields the SAME canonical Region/District spellings as every other wave
    (geography is consistent across all 8 waves; 2009's slightly-variant
    in-data woreda spellings -- 'Tsibi Wonberat' vs 'Atsbi' -- are NOT
    used, to avoid splitting a village's woreda label across waves).
    """
    flat = df.reset_index()
    flat = flat[flat['v'].notna() & (flat['v'].astype('string').str.strip()
                                     != '')]
    flat = flat.drop_duplicates(subset='v', keep='first')
    flat['Rural'] = 'Rural'
    keep = [c for c in ('Region', 'District') if c in flat.columns] + ['Rural']
    return flat.set_index(['v'])[keep]


def _drop_all_nan_value_rows(df):
    """Drop rows whose every value column (non-index) is NaN.

    Shared helper for the 2004/2009 HH-level aggregate tables.  The
    pooled R1-R6 aggregate files (e.g. consumptionaggregates_123456.tab,
    1598 rows) carry HH not present in the round being sliced: only the
    rows with a non-NaN value in the round-suffixed column (cons6, 1368
    rows for R6) are the round's population.  After myvar extraction the
    out-of-round rows are all-NaN, so dropping rows that are all-NaN
    across the value columns recovers exactly the round population (the
    documented R6-population filter).  For single-round files (the 2009
    *_r7 files) this drops nothing.
    """
    flat = df.reset_index()
    idx = list(df.index.names)
    valcols = [c for c in flat.columns if c not in idx]
    flat = flat.dropna(subset=valcols, how='all')
    return flat.set_index(idx)


# GH #2212 (maintainer rulings S1-S6, 2026-12-21): the producer's own
# consumption aggregates, served long.  Per wave, each served variable's
# (Component, Basis, Period, Prices, PriceBase); None is a convention the
# producer does not state.  The .tab files carry no labels, so every
# convention rests on the data description or on an exact identity in the
# producer's own file (ruling S5, basis derived-from-data), recorded in
# _CONSUMPTION_EVIDENCE.  tests/test_consumption_data.py checks each identity
# on the files; tests/test_consumption.py requires an entry for every stated
# convention (lsms_library.consumption.EVIDENCE_KINDS).
_CONSUMPTION = {
    '2004': {
        'series': {
            'cons6': ('total', 'household', 'month', 'nominal', None),
            'food6': ('food', 'household', 'month', None, None),
            'rconspc6': ('total', 'per capita', 'month',
                         'spatially and temporally adjusted', None),
        },
        'household_size': 'hhsize6',
        'carry': {'FoodPriceIndex': 'fpi6', 'Poor': 'poor6'},
    },
    '2009': {
        'series': {
            'cons7': ('total', 'household', None, 'nominal', None),
            'food7': ('food', 'household', None, None, None),
            'rconspc7': ('total', 'per capita', None,
                         'spatially and temporally adjusted', None),
        },
        'household_size': 'hhsize',
        'carry': {'FoodPriceIndex': 'fpi7', 'Poor': 'poorpc7'},
    },
}

#: Where each convention above comes from (documentation; nothing reads it at
#: build time).  "Overview" is "Overview and Acknowledgements and Data
#: Description.pdf" (identical in 2004/ and 2009/Documentation), footnote 17.
_CONSUMPTION_EVIDENCE = {
    'cons6': {'Basis': ('derived-from-data', 'rconspc6 = cons6 / hhsize6 / (fpi6/100) exactly: '
                        'cons6 over the household size is the per-capita amount'),
              'Period': ('documentation', 'Overview fn 17: last week scaled to a month (by 4.28)'),
              'Prices': ('derived-from-data', 'rconspc6 = cons6 / hhsize6 / (fpi6/100) exactly, '
                         'so cons6 is the undeflated amount the producer deflates')},
    # food6 and food7: no exact identity exists in either file (R6 ships no
    # non-food series; in R7 food7_all = food7 + purmeal fails by up to 77%),
    # so their Basis rests on a bound.  Basis takes a value; it is served as
    # 'household' (PR #2262 review, finding 5).
    'food6': {'Basis': ('inequality', 'food6 <= cons6 on every household: a bound, not an '
                        'identity'),
              'Period': ('documentation', 'Overview fn 17: food in the last week scaled to a month')},
    'rconspc6': {'Basis': ('derived-from-data', 'rconspc6 = cons6 / hhsize6 / (fpi6/100) exactly'),
                 'Period': ('derived-from-data', 'rconspc6 = cons6 / hhsize6 / (fpi6/100) exactly, '
                            'and cons6 is monthly'),
                 'Prices': ('derived-from-data', 'rconspc6 = cons6 / hhsize6 / (fpi6/100) exactly, '
                            'and fpi1..fpi6 are constant within a village and differ across the '
                            '18 villages and across rounds')},
    'cons7': {'Basis': ('derived-from-data', 'conspc7 = cons7 / hhsize exactly: cons7 over the '
                        'household size is the per-capita amount'),
              'Prices': ('derived-from-data', 'rconspc7 = cons7 / hhsize / fpi7 exactly'),
              'Period': ('not-stated', 'the R7 file is not described in any held document')},
    'food7': {'Basis': ('inequality', 'food7 <= cons7 and food7 <= food7_all on every '
                        'household: a bound, not an identity')},
    'rconspc7': {'Basis': ('derived-from-data', 'rconspc7 = conspc7 / fpi7 and conspc7 = cons7 / hhsize exactly'),
                 'Prices': ('derived-from-data', 'rconspc7 = cons7 / hhsize / fpi7 exactly, and '
                            'fpi7 is constant within a village, differs across villages, and lies '
                            'in 3.22-3.81 in every village, so it states prices relative to a '
                            'base outside the round')},
}


def consumption(df):
    """R6/R7 consumption aggregates, long by Component x Basis x Variable.

    The out-of-round rows of the pooled R1-R6 file are dropped first
    (_drop_all_nan_value_rows: 1598 -> the 1368 R6 households; a no-op for
    2009), then lsms_library.consumption.melt_aggregates applies the
    wave's spec and GH #2166's reader rules.
    """
    waves = df.index.get_level_values('t').unique()
    if len(waves) != 1 or str(waves[0]) not in _CONSUMPTION:
        raise ValueError(f'EthiopiaRHS consumption: no spec for wave(s) {list(waves)}')
    spec = _CONSUMPTION[str(waves[0])]
    return melt_aggregates(_drop_all_nan_value_rows(df), spec['series'],
                           household_size=spec['household_size'], carry=spec['carry'])


def hhsize(df):
    """2009 HH-size summary: drop any all-NaN value rows (no-op in practice)."""
    return _drop_all_nan_value_rows(df)


def anthropometry(df):
    """Individual (t, i, pid) body measures, one round-slice per wave (#438).

    Source Anthropometry_R1-R4.tab is a POOLED wide file carrying every
    measured person across rounds 1-4 in round-suffixed columns; each wave's
    data_info extracts THAT round's height/weight/age (+ roster sex), so the
    framework hands this hook a frame indexed (i, pid) with columns
    [Height, Weight, Age_months, Sex] in which the out-of-round persons (not
    measured in this round) are all-NaN on the measures.  Two fixes:

    1. Drop the out-of-round rows -- those with NO height/weight/age at all
       (Sex is roster-sourced and present for everyone, so an all-value-cols
       drop would keep them; restrict the all-NaN test to the MEASURES).
    2. ``Age_months`` arrives as raw AGE IN YEARS (the source ``age{r}``
       column); multiply by 12 to match the cross-country anthropometry
       convention (Ethiopia ESS / Malawi / Uganda).  ERHS-shipped WHO
       z-scores (haz/waz/whz) are query-time transforms and are NOT carried.

    NA-index rows (a person with no q1c/q1d/pid) cannot be placed in a
    household -> dropped (they would fail the sanity no-null-index check).
    """
    idx = list(df.index.names)
    flat = df.reset_index()

    measures = [c for c in ('Height', 'Weight', 'Age_months') if c in flat.columns]
    flat = flat.dropna(subset=measures, how='all')

    # Age years -> months (cross-country convention).
    if 'Age_months' in flat.columns:
        flat['Age_months'] = pd.to_numeric(flat['Age_months'], errors='coerce') * 12

    # Drop rows that cannot be assigned to a (i, pid) cell.
    for k in idx:
        flat = flat[flat[k].notna()
                    & (flat[k].astype('string').str.strip() != '')]

    return flat.set_index(idx)


def plot_features(df):
    """Resolve (i, plot_id) collisions in ERHS land1all.tab (GH #513).

    land1all.tab is non-unique on (q1c, q5, q21_1).  Of the 15 collision
    groups carrying a non-null plot_id, 12 pair a placeholder "land TOTAL"
    row (zero/NaN Area, all plot attributes NaN) with a real plot that
    reuses its q21_1; under the downstream ``groupby().first()`` the
    placeholder can sort first and SHADOW the genuine plot, leaking Area=0
    into the API.  The remaining ~2 groups are genuinely-distinct plots
    that happen to reuse a plot_id (e.g. HH Shumsha_301 plots 1 & 2, areas
    1.00 vs 0.25 ha).

    Fix: drop the zero-area attribute-less placeholders (the documented
    "land TOTAL" residual), then cumcount-suffix any residual
    genuinely-distinct collisions -- Albania precedent (albania.py:287-295)
    -- so each physical plot keeps its own row instead of being dropped.
    Single-country, single-wave; no canonical-index change (suffixes are
    just ``_2`` on the few real collisions).
    """
    flat = df.reset_index()
    area = pd.to_numeric(flat['Area'], errors='coerce')
    # GH #2316: q21_7 is the intercrop question, not irrigation, so it is no
    # longer served; 1994a still reads it as ``_intercrop_q21_7`` so that a
    # row answering it is not taken for a placeholder, as when it was
    # served as Irrigated.  Dropped below, before the frame is returned.
    attr_cols = [c for c in ('Tenure', 'SoilType', 'Irrigated',
                             '_intercrop_q21_7')
                 if c in flat.columns]
    attrs_all_nan = (flat[attr_cols].isna().all(axis=1)
                     if attr_cols else pd.Series(True, index=flat.index))
    placeholder = (area.isna() | (area == 0)) & attrs_all_nan
    flat = flat[~placeholder].drop(columns=['_intercrop_q21_7'], errors='ignore')

    key = [c for c in ('i', 'plot_id') if c in flat.columns]
    if key and flat.duplicated(key, keep=False).any():
        # Larger plot keeps the bare plot_id; smaller distinct plot -> _2.
        flat = flat.sort_values('Area', ascending=False, na_position='last')
        n = flat.groupby(key, dropna=False).cumcount()
        extra = n > 0
        flat.loc[extra, 'plot_id'] = (
            flat.loc[extra, 'plot_id'].astype('string')
            + '_' + (n[extra] + 1).astype('string'))

    idx = [c for c in ('t', 'i', 'plot_id') if c in flat.columns]
    return flat.set_index(idx)


_CROP_LABELS = {
    'wtef': 'White Teff', 'btef': 'Black Teff', 'barl': 'Barley',
    'wht': 'Wheat', 'maiz': 'Maize', 'sorg': 'Sorghum',
    'coff': 'Coffee', 'chat': 'Chat', 'enset': 'Enset',
}


def crop_production(df):
    """Melt the wide ERHS HH x crop area_output_* slice to long (t,i,j) (#438).

    Each wave's data_info extracts that round's per-crop production (kg) and
    area (ha) as {stub}_kg / {stub}_ha myvars over an (i,) index.  Reshape to
    one row per (i, j) crop: Quantity (kg), Area_ha, u='Kg'.  ERHS aggregates
    are HH x crop (already summed over plots) -> reduced (t,i,j) grain, no
    plot dimension.  Framework prepends t and joins v from sample().
    """
    idx = list(df.index.names)            # ('i',)
    flat = df.reset_index()
    parts = []
    for stub, label in _CROP_LABELS.items():
        kg, ha = f'{stub}_kg', f'{stub}_ha'
        if kg not in flat.columns and ha not in flat.columns:
            continue
        part = flat[idx].copy()
        part['j'] = label
        part['Quantity'] = (pd.to_numeric(flat[kg], errors='coerce')
                            if kg in flat.columns
                            else pd.Series(np.nan, index=flat.index))
        part['Area_ha'] = (pd.to_numeric(flat[ha], errors='coerce')
                           if ha in flat.columns
                           else pd.Series(np.nan, index=flat.index))
        parts.append(part)
    out = pd.concat(parts, ignore_index=True)
    out = out[out['Quantity'].notna() | out['Area_ha'].notna()]
    out['u'] = 'Kg'
    out = out[out['j'].notna()]
    for k in idx:
        out = out[out[k].notna() & (out[k].astype('string').str.strip() != '')]
    out = out.set_index(idx + ['j', 'u'])   # u is a grouping key, not a column
    # GH #637 key-soundness review (2026-07-21).  KEY SOUND -- genuinely
    # defensive; it has nothing to collapse.  The grain is unique BY
    # CONSTRUCTION: the ERHS area_output_* files are WIDE one-row-per-household
    # frames, and the melt above emits at most one row per (i, crop stub), with
    # a constant u='Kg'.  So (t, i, j, u) can only collide if the wave's own
    # (i,) index is non-unique.  Measured cold across all 6 waves that declare
    # the table (1994a/1994b/1995/1997/2004/2009): 17,523 rows total --
    # 3,404 / 1,967 / 3,350 / 3,021 / 2,998 / 2,783 -- with ZERO duplicate
    # index tuples in every wave.  0 exact / 0 complementary / 0 conflicting.
    out = out.groupby(level=out.index.names).first()   # defensive de-dupe
    return out
