import os
from pathlib import Path as _Path

import numpy as np
import pandas as pd
from lsms_library.local_tools import all_dfs_from_orgfile, get_formatting_functions as _get_formatting_functions
from lsms_library.missing_codes import separate_amount

# Bind the helper to this config tree by its exact path, as Burkina Faso 2014 does.
_eaci14_i = _get_formatting_functions(
    _Path(__file__).resolve().parents[2] / '_' / 'mali.py',
    '_mali_eaci_namespace')['eaci14_i']


def i(value):
    '''2014-15 household id, NAMESPACED: ``'EACI14_' + grappe + '0' + menage``.

    GH #1494.  Overrides the country ``i`` for every YAML table of this wave.
    See ``mali.EACI14_PREFIX``.
    '''
    return _eaci14_i(value)


def housing(df):
    """Mark explicit missing material codes before clearing their labels."""
    out = df.copy()
    for name in ('Roof', 'Floor'):
        # Tier A keeps these categorical labels. A blank question has no
        # observed answer or code, so its indicator also stays missing.
        answer = df[name].astype('string').str.strip().replace('', pd.NA)
        coded = answer.eq('Manquant').astype('boolean')
        out[name + 'MissingCode'] = coded
        out[name] = df[name].where(coded.eq(False))
    return out


# GH #380 (Phase 3 audit, 2026-06-07): the EACI 2014-15 Section 13
# consumption module records quantity PER ACQUISITION SOURCE, not as a
# single total.  Confirmed from the .dta variable labels:
#   s13q02   "A consommé le produit au cours des 7 derniers jours"   -> Oui/Non gate (value labels {1:Oui,2:Non}); NOT a quantity
#   s13q03a  "Quantité totale ... consommé ... acheté"               -> purchased quantity  (unit s13q03b)
#   s13q03c  "Valeur de cette quantité ... acheté"                   -> purchased value     (Expenditure)
#   s13q04a  "Quantité totale ... consommé ... propre production"    -> produced quantity   (unit s13q04b)
#   s13q05a  "Quantité totale ... consommé ... reçu en cadeau,... troc" -> in-kind quantity (unit s13q05b)
# Empirically s13q03a is purchased-only (in 307/2664 co-occurring rows
# purchased < produced, impossible for a total), so the EHCVM
# food_acquired_to_canonical (purchased = total - produced) does NOT
# apply.  Instead, food_acquired(df) below melts the three streams
# directly onto the canonical s axis {purchased, produced, inkind}.


def _unit_canonicalizer():
    '''Build a Code -> Preferred Label dict from the Mali country-level
    `u` table (categorical_mapping.org, the canonical
    Code|Preferred Label|<per-wave> unit table), mirroring the by-name
    auto-application of that table the EHCVM waves get on their `u`
    index level.  The key column comes from the library's one resolver
    (`country._categorical_key_column`, GH #928): the table's `#+key:`
    if it declares one, else the first column that is neither
    `Preferred Label` nor another reserved curation column -- today
    `Code` (the raw source label).  Best-effort: returns an identity
    (empty) map if the org file or table is unavailable, so the melt
    never crashes on it -- but a malformed `#+key:` declaration is NOT
    unavailability and raises.  Unmatched unit labels pass through
    unchanged, exactly as `.replace()` does.
    '''
    from pathlib import Path

    from lsms_library.country import _categorical_key_column
    from lsms_library.local_tools import _matches_packaged_categorical_file

    org = Path(os.path.join(os.path.dirname(__file__), '..', '..', '_',
                            'categorical_mapping.org'))
    packaged_level = Path('countries') / 'Mali' / '_'
    encoding = ('utf-8' if _matches_packaged_categorical_file(
        org, org.parent, packaged_level) else None)
    try:
        tables = all_dfs_from_orgfile(org, to_numeric=False, encoding=encoding)
    except (OSError, ValueError):
        return {}
    tbl = tables.get('u')
    if tbl is None:
        tbl = tables.get('unit')
    if tbl is None or 'Preferred Label' not in tbl.columns:
        return {}
    key = _categorical_key_column(tbl)
    if key is None:
        return {}
    return (tbl.set_index(key)['Preferred Label']
            .astype(str).str.strip().to_dict())


_FOOD_CODE_KEY = 'Mali::food_acquired::coded-acquisition'
_FOOD_FIELDS = ['grappe', 'menage', 'passage', 's13q01', 's13q02',
                's13q03a', 's13q03b', 's13q03c', 's13q04a', 's13q04b',
                's13q05a', 's13q05b']
_SOURCES = {'purchased': 's13q03a', 'produced': 's13q04a', 'inkind': 's13q05a'}


def _measured(quantity, amount=None, unit=None):
    """Count positive answers and zero bills on a stated unit (GH #2020)."""
    keep = quantity.gt(0).fillna(False)
    if amount is not None:
        keep |= (amount.gt(0) | (quantity.isna() & amount.eq(0) & unit.notna())).fillna(False)
    return keep


def derive_coded_acquisitions(raw, passage):
    """Mark only the stream lines that the positive-answer rule would lose.

    Use the same tier B decisions as the ordinary read. A genuine blank
    and a code look identical after decoding. A unit alone proves neither.
    """
    from lsms_library.missing_codes import decode

    clean, mask, _ = decode(raw, 'Mali', f'2014-15/Data/EACIALI_p{passage}.dta')
    marked = pd.DataFrame(False, index=raw.index, columns=list(_SOURCES))
    if mask is None:
        return marked
    for source, quantity in _SOURCES.items():
        hit = mask.get(quantity, marked[source])
        if source == 'purchased':
            hit = hit | mask.get('s13q03c', False)
            measured = _measured(clean[quantity], clean['s13q03c'], clean['s13q03b'])
        else:
            measured = _measured(clean[quantity])
        marked[source] = hit & ~measured
    return marked


def _coded_rows(*, labels):
    """One row per coded source stream, before pooling the two passages."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    frames = []
    for passage in (1, 2):
        path = countries_root() / 'Mali' / '2014-15' / 'Data' / f'EACIALI_p{passage}.dta'
        raw = get_dataframe(path, columns=_FOOD_FIELDS, missing_codes=False,
                            convert_categoricals=labels)
        if not labels:
            # The uncached inputs API returns both original numeric answers
            # and the food and unit labels needed to find the served row.
            named = get_dataframe(path, columns=_FOOD_FIELDS, missing_codes=False,
                                  convert_categoricals=True)
            keys = ['grappe', 'menage', 'passage', *_SOURCES.values(), 's13q03c']
            if not raw[keys].equals(named[keys]):
                raise ValueError('Mali 2014-15: labelled and numeric food records disagree')
        marks = derive_coded_acquisitions(raw, passage)
        for source, quantity in _SOURCES.items():
            hit = marks[source]
            piece = raw.loc[hit].assign(s=source)
            if not labels:
                piece['j'] = named.loc[hit, 's13q01']
                piece['u'] = named.loc[hit, quantity[:-1] + 'b']
            frames.append(piece)
    lines = pd.concat(frames, ignore_index=True)
    lines['i'] = (lines[['grappe', 'menage']].apply(i, axis=1) if len(lines)
                  else pd.Series(dtype='string'))
    return lines


def inputs_coded_acquisitions(wave='2014-15'):
    """Join original answers to the served food, unit and acquisition source."""
    from lsms_library.local_tools import _get_packaged_categorical_mapping
    from lsms_library.paths import countries_root

    if wave != '2014-15':
        raise ValueError(f'{_FOOD_CODE_KEY} covers 2014-15 only')
    lines = _coded_rows(labels=False)
    root = countries_root() / 'Mali'
    foods = _get_packaged_categorical_mapping(
        tablename='harmonize_food', idxvars='Code',
        dirs=[f'{root / wave / "_"}/', f'{root / "_"}/'],
        **{'Preferred Label': 'Preferred Label'})
    lines['j'] = lines.j.astype('string').str.strip().map(foods).astype('string')
    if lines.j.isna().any():
        raise ValueError('Mali 2014-15: unmapped food in a coded acquisition')
    unit = lines.u.astype('string').str.strip()
    lines['u'] = unit.replace(_unit_canonicalizer()).fillna('Unknown')
    return lines.assign(t=wave, visit=lines.passage, item=lines.s13q01).set_index(
        ['t', 'i', 'j', 'u', 's', 'visit', 'item'])


def _code_marks(work):
    """Rejoin on the raw food before several items can get the same name."""
    from lsms_library.local_tools import format_id

    lines = _coded_rows(labels=True)
    lines['visit'] = lines.passage.map(format_id)
    lines['RawFood'] = lines.s13q01
    keys = ['visit', 'i', 'RawFood']
    joined = lines[keys + ['s']].merge(work[keys].reset_index(), on=keys, how='left',
                                       validate='many_to_one')
    if joined['index'].isna().any():
        raise ValueError('Mali 2014-15: a coded food answer has no matching passage and item')
    return {s: work.index.isin(joined.loc[joined.s.eq(s), 'index']) for s in _SOURCES}


def food_acquired(df):
    '''Melt the three EACI 2014-15 acquisition streams into canonical
    long form (GH #380).

    Input (post-grab, post-concat of EACIALI_p1/p2): index
    ``(t, v, visit, i, j)`` with columns ``QuantityPurchased`` /
    ``UnitPurchased`` / ``ExpenditurePurchased`` /
    ``QuantityProduced`` / ``UnitProduced`` / ``QuantityInkind`` /
    ``UnitInkind`` and the native food label ``RawFood``.

    Output: index ``(t, v, i, j, u, s)`` with columns
    ``Quantity``, ``Expenditure`` and ``Derivation``.  ``s`` in
    ``{purchased, produced, inkind}``.  Only the purchased stream carries
    an Expenditure (value); produced / in-kind are quantity-only (NaN
    Expenditure), matching the EHCVM canonical contract.

    EACI asks the same households about seven days in each of two
    passages. The public series combines both, with 14 days of declared
    exposure (GH #851). Dropping ``visit`` here leaves the existing
    country reducer to sum contributions on the canonical index.
    '''
    work = df.reset_index()
    return _food_streams(work, _code_marks(work))


def _food_streams(work, coded):
    """Keep recorded stream lines, including code-only answers (#2482)."""
    if 'visit' in work.columns:
        work = work.drop(columns=['visit'])

    base = ['t', 'v', 'i', 'j']  # 'i' expands to (grappe, menage) already flattened
    base = [c for c in base if c in work.columns]

    unit_map = _unit_canonicalizer()

    def _stream(source, qty_col, unit_col, exp_col=None):
        cols = base + [qty_col, unit_col] + ([exp_col] if exp_col else [])
        sub = work[cols].copy()
        sub = sub.rename(columns={qty_col: 'Quantity', unit_col: 'u'})
        if exp_col:
            sub = sub.rename(columns={exp_col: 'Expenditure'})
        else:
            sub['Expenditure'] = np.nan
        sub['s'] = source
        # Canonicalize unit labels (Kg, Litre, ...) via the country `unit`
        # table; unmatched labels (e.g. Gramme, Centilitre, Sac large)
        # pass through unchanged.
        sub['u'] = sub['u'].astype('string').str.strip()
        if unit_map:
            sub['u'] = sub['u'].replace(unit_map)
        quantity = pd.to_numeric(sub['Quantity'], errors='coerce')
        sub['Quantity'] = quantity
        amount = pd.to_numeric(sub['Expenditure'], errors='coerce')
        # A code alone is evidence of the stream, even with both numeric
        # fields blank. Its key survives pooling with a measured passage.
        retained = coded[source]
        sub["Derivation"] = pd.Series(_FOOD_CODE_KEY, index=sub.index, dtype="string").where(retained)
        eligible = _measured(quantity, amount, sub["u"]) | retained
        if exp_col == 'ExpenditurePurchased':
            # pair: separate-amount.  A bill without a quantity must not
            # inflate another passage's price under the same reported unit.
            sub = separate_amount(sub)
        return sub[eligible]

    purchased = _stream('purchased', 'QuantityPurchased', 'UnitPurchased',
                        'ExpenditurePurchased')
    produced = _stream('produced', 'QuantityProduced', 'UnitProduced')
    inkind = _stream('inkind', 'QuantityInkind', 'UnitInkind')

    out = pd.concat([purchased, produced, inkind], ignore_index=True)
    out['Quantity'] = pd.to_numeric(out['Quantity'], errors='coerce')
    out['Expenditure'] = pd.to_numeric(out['Expenditure'], errors='coerce')
    out = out.set_index(base + ['u', 's'])[['Quantity', 'Expenditure', 'Derivation']]
    return out


def interview_date(df):
    # Int_t arrives already parsed (GH #1045: `datetime:` spec in data_info.yml).
    df['visit'] = df.groupby(level='i')['Int_t'].rank(method='first').astype(int).astype(str)
    df = df.set_index('visit', append=True)
    return df


# GH #2211. Separate file markers so a blank row retains its provenance.
import lsms_library.farm_participation as _fp  # noqa: E402
import lsms_library._participation_files as _fp_files  # noqa: E402

_FP_COVER1 = 'EACICONTROLE_p1'
_FP_COVER2 = 'EACICONTROLE_p2'
_FP_FISHING1 = 'EACIMEN_p1'
_FP_FISHING2 = 'EACIMEN_p2'
_FP_TREES = 'EACIS3B_p2'
_FP_ANIMALS = 'EACIS4A_p2'
_FP_FIELDS = {
    _FP_COVER1: ('s00q09', 's00q25', 's00q30'),
    _FP_COVER2: ('s00q09', 's00q25', 's00q30', 's00q31', 's00q33'),
    _FP_FISHING1: ('s00q09', 's15q01'),
    _FP_FISHING2: ('s00q09', 's15q01'),
    _FP_TREES: ('s3bq',),
    _FP_ANIMALS: ('s4aq0',),
}


def _fp_cover1(value):
    return _FP_COVER1


def _fp_cover2(value):
    return _FP_COVER2


def _fp_fishing1(value):
    return _FP_FISHING1


def _fp_fishing2(value):
    return _FP_FISHING2


def _fp_trees(value):
    return _FP_TREES


def _fp_animals(value):
    return _FP_ANIMALS


def farm_participation(df):
    """EAC-I 2014–15. Passage 2 Q30 routes the cover, unlike passage 1 Q30."""
    country = _Path(__file__).resolve().parents[2]
    wave = '2014-15'
    screens = _fp_files.passage_screens(df, wave, country, _FP_FIELDS, _FP_COVER1, _FP_COVER2)
    first = screens[_FP_COVER1].frame
    second = screens[_FP_COVER2].frame
    # The household files carry the selection result of their own passage.
    # These copies agree exactly. The two passages differ on 57 households.
    for cover, household in ((_FP_COVER1, _FP_FISHING1), (_FP_COVER2, _FP_FISHING2)):
        _fp.assert_copies_equal(screens[cover], screens[household],
                                [('s00q09', 's00q09')], households=first.index)
    # The 13 exceptional P2 results still have complete or partial interviews,
    # both dates, rosters and food reports. Keep their released answers on the
    # original keys, without assuming respondent continuity (CONTENTS.org).
    status = second['s00q09']
    if (not first['s00q09'].isin([1, 2]).all() or not status.isin([1, 2, 3, 4]).all()
            or status.eq(3).sum() != 11 or status.eq(4).sum() != 2
            or not second['s00q25'].isin([1, 2]).all()):
        raise ValueError('Mali 2014-15 farm_participation: review passage interview results')
    screens[_FP_ANIMALS] = _fp_files.livestock_labels(
        screens[_FP_ANIMALS], 's4aq0', {'1': 'Possède', '2': 'Ne possède pas'})

    no_agriculture = _fp.route(((_FP_COVER2, 's00q31'), [2]))
    no_animals = _fp.route(((_FP_COVER2, 's00q33'), [2]))
    questions = [
        _fp.Question('crops', 'current', 'cover',
                     (_fp.Source(_FP_COVER1, 's00q30', absent=()),)),
        _fp.Question('fishing', '12_months', 'agriculture-module',
                     (_fp.Source(_FP_FISHING1, 's15q01', absent=()),)),
        _fp.Question('agriculture', 'current', 'cover', (
            _fp.Source(_FP_COVER2, 's00q31', absent=(), skip=_fp.route(('s00q30', [1]))),
        ), visit=2),
        _fp.Question('livestock', 'current', 'cover', (
            _fp.Source(_FP_COVER2, 's00q33', absent=(),
                       skip=_fp.route(('s00q30', [1]), ('s00q31', [1]))),
        ), visit=2),
        _fp.Question('permanent_crops', '12_months', 'agriculture-module', (
            _fp.Source(_FP_TREES, 's3bq', absent=no_agriculture, skip=no_agriculture,
                       blank='unobserved'),
        ), visit=2),
        _fp.Question('livestock', 'current', 'agriculture-module', (
            _fp.Source(_FP_ANIMALS, 's4aq0', absent=no_animals, skip=no_animals,
                       blank='unobserved'),
        ), visit=2),
        # MEN_LOURD P2 p.25 gives three months despite the 12-month file label.
        _fp.Question('fishing', '3_months', 'agriculture-module',
                     (_fp.Source(_FP_FISHING2, 's15q01', absent=()),), visit=2),
    ]
    result, counts = _fp.build(wave, first.index, screens, questions)
    _fp.check_spine(wave, counts, 0, _fp.load_spine(country))
    return result


def plantings(frame):
    """Mali 2014-15 stand and crop observations (GH #2575)."""
    from lsms_library.countries.Mali._.eaci_plantings import eaci_2014
    return eaci_2014(frame)
