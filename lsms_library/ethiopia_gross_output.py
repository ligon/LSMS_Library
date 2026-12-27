"""Ethiopia's gross-output report: do a crop's recorded uses add up to its harvest?

GH #2298, a residual issue of GH #2015.  A read-path report on two served tables,
``crop_disposition(valuation='sale_price')`` (section 11, what became of the crop)
and ``crop_production`` (section 9, the harvest).  It changes no value, table,
default or cache hash, and nothing in it is a verdict: a difference between the two
sections does not say which answer is wrong, and no threshold separates a small one
from a large one.

Rulings (@ligon 2026-12-23):

1. From 2013-14 on, the check uses household-crops *not known unfinished*, under
   exactly that label.  No wave asks, per household and crop, whether the harvest
   was finished.  Section 9 asks why less was harvested than planted, field by
   field, and only where less was; "not ready / not finished" is one of the
   answers.  A household-crop with that answer on any field is known unfinished:
   by code, or in 2018-19 written in words beside that question or beside the
   question why the crop was damaged (ruling 5).  So is one with a field whose
   harvest is described in 2018-19 as "not harvested / still on the field", to be
   harvested until Yekatit 30, about 9 March (ruling 6; read in Amharic and in
   2021-22 too, an extension, not a ruling: :data:`STILL_ON_THE_FIELD`).  Any other
   is not known unfinished, which is not the same as finished.
2. 2011-12 is not checked: household consumption is recorded there only as a share
   of the crop, and a share is not a gross output.
3. 2013-14 and 2015-16 are left out for now: their uses include planned ones ("was
   (or will be)").

So 2018-19 and 2021-22 are checked, and :func:`household_crop_check` returns the
household-crops of the other waves too, as ``not checked`` with the reason.  Every
household-crop of a checked wave is either ``compared`` or ``not comparable`` with
one reason, so the counts add up to all of them.

For 2013-14 and 2015-16, :func:`past_use_comparison` separately compares only
the four section 11 amounts with realised timing (GH #2338). This subtotal
omits consumption, gifts and reimbursements, input repayments and animal feed.

The two later waves record the reason differently. The 2018-19 form allows two reasons
per field and the released file holds one (``s9q12``), while 2021-22 has a yes / no
answer on each reason (``s9q12a``-``h``), so 2018-19 can miss an unfinished harvest.
In both, a field with nothing harvested skips the question, so its crop may simply
not be ready; ``fields_not_harvested`` counts them.

Both sections cover one season, and the same twelve months for a permanent crop.
Section 9 records the condition the harvest was in (``s9q07``); section 11 records
none.  Eleven 2018-19 lines that say "cut" or "not yet threshed" in words beside
"other" are read as that condition (ruling 7; :data:`CONDITION_WRITE_INS`).
A crop measured cut or unthreshed weighs more than its grain, and no
conversion between conditions is held, so such a harvest is not compared, even with
uses that add up to nothing.
"""
from __future__ import annotations

import warnings
from collections.abc import Mapping
from typing import Any

import numpy as np
import pandas as pd

from .crop_disposition_uses import TIMING_REALISED, is_share

COUNTRY = 'Ethiopia'

# GH #2338. The ordinary report still excludes both waves.
_PAST_FILES = {'2013-14': 'sect9_ph_w2.dta', '2015-16': 'sect9_ph_w3.dta'}
_PAST_USES = ('sold', 'seed', 'lost', 'stored')
PAST_USE_ATTRS_KEY = 'crop_past_uses'
_NOT_READY = ('NOT READY/NOT FINISHED',)

#: ``status`` values.
COMPARED = 'compared'
NOT_COMPARABLE = 'not comparable'
NOT_CHECKED = 'not checked'

#: ``population`` values of a checked wave (ruling 1: never "finished").
NOT_KNOWN_UNFINISHED = 'not known unfinished'
KNOWN_UNFINISHED = 'known unfinished'

#: What section 9 Q7, the condition of the harvested crop, says in words where the
#: harvest is still to be finished: 370 lines of 2018-19 and one in Amharic (on the
#: field, to be gathered until Yekatit 30), and two lines of 2021-22.  The 2018-19
#: lines have a harvest quantity too.  The 370 are ruled to count (ruling 6, @ligon
#: 2026-12-23); the Amharic line and the two of 2021-22 are this module's extensions of
#: it, the same meaning in answer to the same question.
STILL_ON_THE_FIELD = (
    'Not harvested/ Still on the field/will be harvested until yekatit 30',
    'Not harvested/ Still on the field/will be harvested until yekatit 31',
    'bemasalay yale eske yekatit 30  yemisebeseb')

#: The section 9 file of each checked wave, and the answers that say a field's
#: harvest was not finished: ``(variable, code)``, and ``write_in``, the texts that
#: say so in words, by variable: those texts, whole (spaces around one aside, which
#: 2021-22 has), and no other.  The listed answer
#: is written beside the reason for harvesting less than planted (``s9q12_os``, 8
#: lines) and beside the reason the crop was damaged (``s9q14_os``, 10 lines; ruled to
#: count too, @ligon 2026-12-23), in 2018-19 only.  The write-ins that are not read
#: are listed, with counts, in Ethiopia's ``CONTENTS.org``.
CHECKED_WAVES: dict[str, dict[str, Any]] = {
    '2018-19': dict(file='sect9_ph_w4.dta', unfinished=('s9q12', 7),
                    write_in={'s9q12_os': _NOT_READY,
                              's9q14_os': _NOT_READY,
                              's9q07_os': STILL_ON_THE_FIELD}),
    '2021-22': dict(file='sect9_ph_w5.dta', unfinished=('s9q12g', 1),
                    write_in={'s9q07_os': STILL_ON_THE_FIELD}),
}

#: Why each other wave is not checked (rulings 2 and 3).
UNCHECKED_WAVES: dict[str, dict[str, str]] = {
    '2011-12': dict(
        code='consumption_share_only',
        text='household consumption is recorded only as a share of the crop '
             '(section 11 Q22, ph_s11q22_a), and a consumption share is not a gross '
             'output (ruling 2, @ligon 2026-12-23)'),
    '2013-14': dict(
        code='planned_uses',
        text='the uses include planned ones: the questions ask what "was (or will '
             'be)" used (left out for now, ruling 3, @ligon 2026-12-23)'),
    '2015-16': dict(
        code='planned_uses',
        text='the uses include planned ones: the questions ask what "was (or will '
             'be)" used (left out for now, ruling 3, @ligon 2026-12-23)'),
}

#: Why a household-crop of a checked wave is not compared, in precedence order: the
#: first that applies is recorded.
NOT_COMPARABLE_REASONS: dict[str, str] = {
    'known_unfinished': 'a field of the crop was not ready / not finished, or its harvest '
                        'was still on the field (section 9)',
    'no_harvest_line': 'section 11 lists the crop, section 9 does not',
    'harvest_lines_do_not_match': 'the served harvest rows are not the section 9 lines '
                                  'with a harvest quantity',
    'harvest_amount_unknown': 'a field was harvested and its quantity is not recorded',
    'nothing_harvested': 'section 9 records no harvest on any of its fields',
    'no_use_line': 'section 9 records a harvest, section 11 does not list the crop',
    'use_amount_unknown': 'a use has no usable amount (coded, blank, or denied by its '
                          'own gate)',
    'harvest_state_unconverted': 'a field was measured cut or unthreshed (section 9 Q7), '
                                 'section 11 records no condition, and no conversion '
                                 'between them is held',
    'no_common_unit': 'the amounts are in different units and one has no stated, '
                      'shipped or price-implied weight',
}

#: What a comparison rests on, from no conversion to the weakest one.  Where amounts
#: were converted, the class is that of the weakest factor used.
#:
#: - ``recorded_kg``: every positive amount on both sides was recorded in ``Kg``;
#: - ``same_unit``: every positive amount on both sides is in one other unit, so no
#:   weight is needed (a catch-all "other, specify" is never the same unit);
#: - ``stated_mass``: the unit's label or the country's declared table states the
#:   weight (a quintal);
#: - ``shipped``: a factor of the World Bank table the caller passed.  Where that
#:   factor is the unit's stated weight (the table lists the quintal at 100 kg too), the
#:   comparison rests on the stated weight and is counted there;
#: - ``price_implied``: a weight inferred from sales (GH #1559).
BASES = ('recorded_kg', 'same_unit', 'stated_mass', 'shipped', 'price_implied')

#: Two amounts, or two weights, this close are the same.  The World Bank tables hold
#: 32-bit factors: their gram is 0.0010000000475 kg.
_SAME = 1e-6

_LAYERS = {'metric': 0, 'shipped': 1, 'price_implied': 2}
_LAYER_BASIS = {0: 'stated_mass', 1: 'shipped', 2: 'price_implied'}

# A W2 quantity in a local unit may have a separate recorded weight.
_PAST_LAYERS = {'metric': 0, 'survey_kg': 1, 'shipped': 2, 'price_implied': 3}
_PAST_LAYER_BASIS = {0: 'stated_mass', 1: 'survey_kg', 2: 'shipped', 3: 'price_implied'}

#: Section 9 Q7, the condition of the harvested crop, by code (both waves).
CONDITIONS = {1: 'picked', 2: 'cut', 3: 'unthreshed', 4: 'threshed', 5: 'other'}
#: A listed condition written in words beside "other" is that condition (``s9q07_os``;
#: 2018-19, 4, 7 and 22 lines).  The 4 cut and 7 not yet threshed are ruled (ruling 7,
#: @ligon 2026-12-23); reading the 22 threshed the same way is this module's choice, and
#: changes no comparison.
CONDITION_WRITE_INS = {'CUT (BUT NOT YET PILED)': 'cut',
                       'PILED/UNSHELLED/NOT YET THRESHED': 'unthreshed',
                       'SHELLED/THRESHED': 'threshed'}
_UNCONVERTED = ('cut', 'unthreshed')

#: ``crop_production``'s structural plot marker: a sale on no one field, no harvest.
_FARM_LEVEL = 'Farm-level'

_QUANTILES = (0.1, 0.25, 0.5, 0.75, 0.9)

_KEYS = ['t', 'i', 'j']


def _section9(country, waves) -> pd.DataFrame:
    """Section 9's own lines, one row per ``(t, i, j)`` of *waves*, ids walked.

    ``lines``, ``fields_not_harvested`` (``s9q04`` is No), ``lines_with_quantity``,
    ``quantity`` (their sum, whatever the units: to check the join, never an amount),
    ``lines_harvested_without_quantity``, ``unfinished``, and over the lines with a
    positive quantity ``harvest_condition`` (one of :data:`CONDITIONS`, ``several`` or
    ``not recorded``) and ``state_unconverted`` (any is cut or unthreshed).  Read from the source
    file because no served table carries the finished evidence.  Keyed as
    ``crop_production`` keys a line: exact repeat records dropped, the crop through
    the wave's own crop table, the household id walked once.
    """
    from . import local_tools as tools
    from .paths import countries_root
    helpers = tools.get_formatting_functions(
        countries_root() / COUNTRY / '_' / 'ethiopia.py', '_ethiopia_gross_output_helpers')
    parts, unkeyed = [], {}
    for wave in waves:
        early = wave in _PAST_FILES
        file = _PAST_FILES[wave] if early else CHECKED_WAVES[wave]['file']
        raw = tools.get_dataframe(
            str(countries_root() / COUNTRY / wave / 'Data' / file),
            convert_categoricals=False)
        raw = raw[~raw.duplicated(keep='first')]
        number = lambda col: pd.to_numeric(raw[col], errors='coerce').to_numpy(dtype=float)  # noqa: E731
        words = lambda col: raw[col].astype('string').str.strip()  # noqa: E731
        if early:
            hh, crop_col, gate, qty = 'household_id2', 'crop_code', 'ph_s9q03', 'ph_s9q04_a'
            unfinished = (number('ph_s9q10_a') == 7) | (number('ph_s9q10_b') == 7)
            # Only the listed answers, written out in full (GH #2338).
            if wave == '2013-14':
                unfinished |= words('ph_s9q10_a_other').isin(_NOT_READY).to_numpy(dtype=bool)
            state = 'ph_s9q06'
            other = 'ph_s9q06_other' if wave == '2013-14' else 'ph_s9qo6_other'
        else:
            hh, crop_col, gate, qty = 'household_id', 's9q00b', 's9q04', 's9q05a'
            spec = CHECKED_WAVES[wave]
            variable, code = spec['unfinished']
            unfinished = number(variable) == code
            for column, texts in spec['write_in'].items():
                unfinished |= words(column).isin(texts).to_numpy(dtype=bool)
            state, other = 's9q07', 's9q07_os'
        condition = pd.Series(number(state)).map(CONDITIONS).fillna('not recorded')
        in_words = words(other).reset_index(drop=True).map(CONDITION_WRITE_INS)
        condition = condition.mask((condition == 'other') & in_words.notna(), in_words)
        crop_map = helpers['_eth_crop_label_map_for_wave'](wave)
        crop = pd.Series(number(crop_col)).map(
            lambda c: None if pd.isna(c) else crop_map.get(int(c), str(int(c))))
        amount = number(qty)
        quantity = np.isfinite(amount)
        gate_code = number(gate)
        missing = (gate_code == 1) & ~quantity
        extra = {}
        if early:
            # A missing gate permits a recorded amount. Only an explicit
            # No accounts for a blank amount. No beside a positive conflicts.
            missing |= ~np.isfinite(gate_code) & ~quantity
            extra['harvest_gate_conflict'] = (gate_code == 2) & (amount > 0)
        parts.append(pd.DataFrame({
            't': wave, 'i': raw[hh].map(tools.format_id).to_numpy(),
            'j': crop.to_numpy(dtype=object), 'lines': 1,
            'fields_not_harvested': gate_code == 2,
            'lines_with_quantity': quantity, 'quantity': np.nan_to_num(amount),
            'lines_harvested_without_quantity': missing,
            'unfinished': unfinished, **extra,
            'harvest_condition': condition.where(np.nan_to_num(amount) > 0).to_numpy(
                dtype=object)}))
        if early:
            # One W3 field has no household, answers No and has no amount.
            # Keep the count before grouping without inventing a key.
            field = parts[-1]
            unkeyed[wave] = int(field['i'].isna().sum())
            parts[-1] = field[field['i'].notna()]
    out = pd.concat(parts, ignore_index=True)
    if out['j'].isna().any():
        raise ValueError(f'{COUNTRY} section 9: {int(out["j"].isna().sum())} lines carry no '
                         f'crop code, so the household-crops cannot be counted')
    out = tools.id_walk(out.set_index(['t', 'i', 'j']), country.updated_ids, state='raw')
    out = out.reset_index()
    out['state_unconverted'] = out['harvest_condition'].isin(_UNCONVERTED)
    g = out.groupby(_KEYS, observed=True)
    counts = ['lines', 'fields_not_harvested', 'lines_with_quantity',
              'lines_harvested_without_quantity']
    if 'harvest_gate_conflict' in out:
        counts.append('harvest_gate_conflict')
    found = g['harvest_condition']
    result = pd.concat([
        g[counts].sum().astype(int), g['quantity'].sum(), g[['unfinished', 'state_unconverted']].any(),
        found.first().where(found.nunique() <= 1, 'several').rename('harvest_condition')],
        axis=1)
    if unkeyed:
        result.attrs['unkeyed_fields'] = unkeyed
    return result


def _flat(df: pd.DataFrame, what: str, *needs: str, check='household_crop_check') -> pd.DataFrame:
    from .crop_valuation import GrossOutputCheckError
    flat = df.reset_index()
    if 'country' in flat.columns:
        flat = flat[flat['country'].astype(str) == COUNTRY]
    if 'j' not in flat.columns and 'crop' in flat.columns:      # a Feature frame's crop axis
        flat = flat.rename(columns={'crop': 'j'})
    missing = [k for k in (*_KEYS, 'u', 'Quantity', *needs) if k not in flat.columns]
    if missing:
        raise GrossOutputCheckError(f'{check}: {what} carries no {missing}; '
                                    f"pass Ethiopia's served table")
    flat = flat.reset_index(drop=True)
    for k in _KEYS:
        flat[k] = flat[k].astype(str).to_numpy(dtype=object)
    return flat


def _check_valued_alike(record: Any, shipped_factors, *, check='household_crop_check') -> None:
    """Both sides must be converted alike: the uses' kilograms were set when the frame
    was valued, the harvest's are set here.  So the two calls must have the same factor
    table, by its digest in the valuation record, and the same sales, so no
    ``holdout=``.  The record is in ``attrs``; a frame that lost them is refused."""
    from .crop_valuation import GrossOutputCheckError, factor_table_digest
    mine = record.get(COUNTRY) if isinstance(record, Mapping) else None
    if not isinstance(mine, Mapping):
        raise GrossOutputCheckError(
            f'{check}: the frame carries no valuation record for Ethiopia, so '
            'which factor table its uses were converted with is not known.  Pass the frame '
            "as crop_disposition(valuation='sale_price') returned it (some operations, "
            'pd.concat among them, drop attrs)')
    held_out = mine.get('holdout')
    if isinstance(held_out, Mapping) and held_out.get('households'):
        raise GrossOutputCheckError(
            f'{check}: the uses were valued with holdout=, so the weights '
            'inferred from sales may differ between the uses and the harvest; value the '
            'frame without it')
    used = isinstance(mine.get('shipped_factors'), Mapping)
    if used and shipped_factors is None:
        raise GrossOutputCheckError(
            f'{check}: the uses were valued with a shipped factor table; pass '
            'the same table as shipped_factors=, so that the harvest is converted alike')
    if shipped_factors is not None and not used:
        raise GrossOutputCheckError(
            f'{check}: shipped_factors= was passed, but the uses were valued '
            "without it; call crop_disposition(valuation='sale_price', shipped_factors=...) "
            'with the same table')
    if not used:
        return
    digest = mine['shipped_factors'].get('table_digest')
    if digest is None:
        raise GrossOutputCheckError(
            f'{check}: the valuation record does not say which factor table the '
            'uses were valued with (a frame valued before the record kept a digest of it); '
            'value the frame again')
    if digest != factor_table_digest(shipped_factors, COUNTRY):
        raise GrossOutputCheckError(
            f'{check}: shipped_factors= is not the table the uses were valued '
            'with (a key, a factor or the set of rows differs); pass the same table')


def _donor_flags(cd: pd.DataFrame) -> np.ndarray:
    """Rows Site Q names, on the amounts as recorded: the valuation's own rule for the
    sales that donate no price.  The values and kilograms the valuation filled are
    blanked first, because the screen compares a row with its cell.  The valuation also
    leaves out sales whose kilograms carry the EHCVM sack signature and adds section 12
    sales; neither exists in the checked waves, and this relies on that."""
    from . import crop_valuation as V
    from . import quantity_audit as qa
    recorded = cd.assign(
        Value=np.where(V._strings(cd['ValuationSource']) == 'reported',
                       V._floats(cd, 'Value'), np.nan),
        Quantity_kg=np.where(V._strings(cd['KgSource']) == 'survey_kg',
                             V._floats(cd, 'Quantity_kg'), np.nan))
    hit = np.zeros(len(cd), dtype=bool)
    for column, tail in (('Quantity', 'high'), ('Quantity', 'low'), ('Quantity_kg', 'high'),
                         ('Quantity_kg', 'low'), ('Value', 'high')):
        hit |= np.asarray(qa.implausible_quantities(recorded, column, table='crop_disposition',
                                                    tail=tail), dtype=bool)
    return hit


def _past_sale_donors(country, cd):
    """The same sales that could supply a weight to a W2/W3 use.

    Keep the valuation's Site Q population. Section 12's own disposition
    rows never vote. Its eligible sales enter once through crop_production,
    under that table's screens. They contribute prices only (GH #2125).
    """
    from . import crop_valuation as V
    from . import quantity_audit as qa

    s11 = cd['production_obs'].str.startswith('reported:s11:')
    eligible = (s11 & cd['use'].eq('sold') & cd['Response'].eq('reported')
                & cd['Quantity'].gt(0) & cd['Value'].gt(0) & ~_donor_flags(cd))
    rows = cd[eligible]
    sales = rows[[*_KEYS, 'u', 'Quantity', 'Value']].assign(
        v=rows['v'] if 'v' in rows else None,
        state=rows['condition'] if 'condition' in rows else 'NA',
        kg=rows['Quantity_kg'].where(rows['KgSource'].eq('survey_kg')))
    extra = V._extra_sale_donors(country, pd.unique(cd['t']))
    if extra is not None:
        more = pd.DataFrame({k: extra[k] for k in
                             ('t', 'i', 'crop', 'u', 'Quantity', 'Value', 'v', 'state')})
        more = more.rename(columns={'crop': 'j'}).assign(kg=np.nan)
        sales = pd.concat([sales, more[~extra['flagged']]], ignore_index=True)
    if sales.empty:
        return sales

    # All rows left here may vote. Test the prices against the same other
    # sellers and neighbours used by the valuation, including the extra sales.
    units = sales['u'].to_numpy(dtype=object)
    q, kg = V._floats(sales, 'Quantity'), V._floats(sales, 'kg')
    f4 = V.f4_signature(units, q, kg)
    labels, _ = V._catch_all_units(COUNTRY)
    usable = qa._usable_units(units) & ~V._in_labels(units, labels)
    all_sales = np.ones(len(sales), dtype=bool)
    donor, *_ = V._screen_sale_prices(
        country, V._strings(sales['i']), V._strings(sales['t']), V._strings(sales['j']),
        V._strings(sales['state'], missing='NA'), units, V._strings(units),
        V._floats(sales, 'Value'), q, kg, sales['v'].to_numpy(dtype=object),
        judged=all_sales, offered=all_sales, usable=usable, f4=f4)
    return sales[donor & ~f4]


def _harvest_kilograms(country, cd, harvest, shipped_factors, *, screened_sales=False):
    """``(kg, layer)`` of the harvest rows, by the rungs the uses' kilograms came from.

    ``crop_valuation._stated_kilograms``: a shipped factor, a stated mass, then the
    weight implied by the sales that donated to the uses.  The price-ratio
    ``inferred`` layer of ``harvest_kg`` is not accepted, as it is not for a use.
    """
    from . import crop_valuation as V
    n, m = len(cd), len(harvest)
    both = lambda col: np.concatenate([V._strings(cd[col]), V._strings(harvest[col])])  # noqa: E731
    units = np.concatenate([cd['u'].to_numpy(dtype=object), harvest['u'].to_numpy(dtype=object)])
    quantity = np.r_[V._floats(cd, 'Quantity'), V._floats(harvest, 'Quantity')]
    # the served Value beside a sale is the sale's own (a rung fills uses only)
    value = np.r_[V._floats(cd, 'Value'), np.full(m, np.nan)]
    if screened_sales:   # GH #2338, _past_sale_donors already checked both sources
        sales = np.r_[np.ones(n, dtype=bool), np.zeros(m, dtype=bool)]
    else:
        with np.errstate(invalid='ignore'):
            sales = np.r_[(V._strings(cd['use']) == 'sold') & (V._strings(cd['Response']) == 'reported')
                          & (quantity[:n] > 0) & (value[:n] > 0) & ~_donor_flags(cd)
                          # the sales whose price the valuation left out (its own verdicts)
                          & ~np.isin(V._strings(cd['valuation_caution']),
                                     V.SALE_PRICE_CAUTIONS[:2]),
                          np.zeros(m, dtype=bool)]
    is_harvest = np.r_[np.zeros(n, dtype=bool), np.ones(m, dtype=bool)]
    with np.errstate(invalid='ignore'):
        want = is_harvest & (quantity > 0)
    table, _ = V._scoped_shipped_factors(shipped_factors, COUNTRY)
    kg, layer, *_ = V._stated_kilograms(
        country, units, quantity, np.full(n + m, 'NA', dtype=object), np.flatnonzero(want),
        t=both('t'), crop=both('j'), shipped_factors=table, sales=sales, value=value,
        implied_rows=is_harvest)
    return kg[n:], layer[n:]


def _name_stated(country, frame, quantity, kg, layer) -> np.ndarray:
    """*layer*, with ``shipped`` read as ``metric`` where the factor is the stated weight."""
    from . import crop_valuation as V
    layer = np.array(layer, dtype=object)
    rows = np.flatnonzero(layer == 'shipped')
    stated, *_ = V._stated_kilograms(
        country, frame['u'].to_numpy(dtype=object), quantity,
        np.full(len(frame), 'NA', dtype=object), rows, t=V._strings(frame['t']),
        crop=V._strings(frame['j']))
    with np.errstate(invalid='ignore'):
        layer[np.isfinite(stated) & (np.abs(stated - kg) <= _SAME * kg)] = 'metric'
    return layer


def _side(frame: pd.DataFrame, prefix: str) -> pd.DataFrame:
    """One side per household-crop: rows, amounts, units, kilograms, weakest layer."""
    g = frame.groupby(_KEYS, observed=True)
    return pd.DataFrame({
        f'{prefix}_rows': g.size(),
        f'{prefix}_positive': g['_pos'].sum(),
        f'{prefix}_unknown': g['_unknown'].sum(),
        f'{prefix}_units': g['_unit'].nunique(),
        f'{prefix}_unit': g['_unit'].first(),
        f'{prefix}_named': g['_named'].all(),
        f'{prefix}_native': g['_q'].sum(),
        f'{prefix}_kg_missing': g['_kg_missing'].sum(),
        f'{prefix}_kg': g['_kg'].sum(),
        f'{prefix}_rank': g['_rank'].max(),
        f'{prefix}_flagged': g['_flagged'].sum(),
    })


def _amounts(flat, quantity, positive, unknown, kg, layer, flagged, catch_all, *, layers=_LAYERS):
    from . import quantity_audit as qa
    unit = flat['u'].to_numpy(dtype=object)
    named = np.asarray(qa._usable_units(unit), dtype=bool) & ~catch_all
    ok = positive & np.isfinite(kg)
    rank = np.array([layers.get(x, -1) for x in layer], dtype=float)
    return flat[_KEYS].assign(
        _pos=positive, _unknown=unknown, _unit=np.where(positive, unit, None),
        _named=named | ~positive, _q=np.where(positive, quantity, 0.0),
        _kg_missing=positive & ~ok, _kg=np.where(ok, kg, 0.0),
        _rank=np.where(ok, rank, -1.0), _flagged=flagged)


def household_crop_check(crop_disposition: pd.DataFrame, crop_production: pd.DataFrame, *,
                         shipped_factors: pd.DataFrame | None = None) -> pd.DataFrame:
    """One row per Ethiopian household-crop: its recorded uses beside its harvest.

    *crop_disposition* is ``crop_disposition(valuation='sale_price')``,
    *crop_production* the served table covering its waves, and *shipped_factors* the
    factor table the first was valued with, if it was
    (``ethiopia.crop_conversion_factors(by_code=False)``).  A table on one side only, or
    another table, is refused, and so are a frame that lost its ``attrs`` and one valued
    with ``holdout=``.  A ``Feature`` frame's other countries are ignored.

    Pass the whole valued frame, not some of its households: the weights inferred from
    sales are estimated for the harvest from the sales in it.  A sale is never given such
    a weight, a harvest or another use in the same unit is (the valuation's rule), so a
    crop sold in that unit can be ``no_common_unit``.

    Index ``(t, i, j)``.  A checked wave's household-crops are all of those in section
    9's file or in section 11; another wave's are those in either served table.

    ``status`` / ``reason``
        ``compared``; ``not comparable`` with one of :data:`NOT_COMPARABLE_REASONS`;
        or ``not checked`` with the wave's reason (:data:`UNCHECKED_WAVES`).
    ``population``
        ``not known unfinished`` or ``known unfinished`` (ruling 1); NA in a wave that
        is not checked.
    ``basis``, ``harvest_layer``, ``use_layer``
        What the comparison rests on (:data:`BASES`), and the weakest factor on each
        side, NA where no weight was needed.  A side with no positive amount adds no
        conversion.
    ``harvest_condition``
        Section 9's condition over the fields with a harvest (:data:`CONDITIONS`),
        ``several`` or ``not recorded``.  Section 11's is never recorded.
    ``harvest``, ``uses``, ``unit``
        The two sums, in ``unit``, where compared.
    ``uses_minus_harvest`` / ``uses_over_harvest``
        Their difference, and their ratio where the harvest is above 0.  Both are the
        respondent's recall, by field in one section and by crop in the other, and
        neither number says which answer is wrong.
    ``uses_unvalued`` ... ``value_class`` / ``kg_class`` / ``Value_known``
        :func:`crop_valuation.gross_output_check`'s classes over the uses, as for Mali
        and Burkina Faso: ``full``, ``partial`` or ``none`` of the parts carry a value
        / kilograms.  NA without a section 11 line.
    ``fields``, ``fields_not_harvested``, ``flagged_amounts``
        Section 9 lines, those not harvested, and the amounts Site Q
        (``quantity_audit``) names on either side.  Described, never dropped.
    ``uses_positive``
        The uses above zero.  ``nothing_harvested_with_uses`` counts the household-crops
        that record one beside no harvest on any field.

    ``attrs['crop_gross_output']`` holds :func:`summarize`'s counts.
    """
    from . import crop_valuation as V
    from . import quantity_audit as qa
    from .country import Country

    if 'ValuationSource' not in crop_disposition.columns:
        raise V.GrossOutputCheckError("household_crop_check needs a valued frame: "
                                      "crop_disposition(valuation='sale_price')")
    _check_valued_alike(crop_disposition.attrs.get(V.ATTRS_KEY), shipped_factors)
    cd = _flat(crop_disposition, 'crop_disposition', 'use', 'Response', 'Quantity_kg', 'KgSource',
               'valuation_caution',
               'Value')
    cd = cd[~is_share(cd['use'])].reset_index(drop=True)   # a proportion is no amount (issue 2125)
    cp = _flat(crop_production, 'crop_production', 'plot_id')
    waves = sorted(cd['t'].unique())
    unread = [w for w in waves if w not in CHECKED_WAVES and w not in UNCHECKED_WAVES]
    if unread:
        raise V.GrossOutputCheckError(
            f'household_crop_check: no ruling covers the waves {unread}')
    absent = sorted(set(waves) - set(cp['t']))
    if absent:
        raise V.GrossOutputCheckError(
            f'household_crop_check: crop_production has no rows for {absent}')
    cp = cp[cp['t'].isin(waves)].reset_index(drop=True)

    checked = [w for w in waves if w in CHECKED_WAVES]
    parts = []
    skipped = [w for w in waves if w in UNCHECKED_WAVES]
    if skipped:
        either = pd.concat([cd[_KEYS], cp[_KEYS]])
        either = either[either['t'].isin(skipped)].drop_duplicates().set_index(_KEYS)
        parts.append(either.assign(status=NOT_CHECKED, reason=[
            UNCHECKED_WAVES[w]['code'] for w in either.index.get_level_values('t')]))
    if checked:
        country = Country(COUNTRY)
        parts.append(_checked(country, cd[cd['t'].isin(checked)].reset_index(drop=True),
                              cp[cp['t'].isin(checked)].reset_index(drop=True),
                              _section9(country, checked), shipped_factors, V, qa))
    out = _typed(pd.concat(parts) if parts else pd.DataFrame(
        index=pd.MultiIndex.from_arrays([[], [], []], names=_KEYS))).sort_index()
    out.attrs[V.GROSS_OUTPUT_ATTRS_KEY] = {COUNTRY: summarize(out)}
    return out


_STRINGS = ('status', 'reason', 'population', 'basis', 'harvest_layer', 'use_layer',
            'harvest_condition', 'unit', 'value_class', 'kg_class')
_FLOATS = ('harvest', 'uses', 'uses_minus_harvest', 'uses_over_harvest', 'Value_known')
_INTS = ('parts', 'parts_valued', 'parts_kg', 'fields', 'fields_not_harvested',
         'flagged_amounts', 'uses_positive')


def _typed(out: pd.DataFrame) -> pd.DataFrame:
    out = out.reindex(columns=[*_STRINGS[:7], *_FLOATS[:2], 'unit', *_FLOATS[2:4], 'value_class',
                               'kg_class', 'Value_known', *_INTS])
    return out.astype({**dict.fromkeys(_STRINGS, 'string'), **dict.fromkeys(_FLOATS, 'Float64'),
                       **dict.fromkeys(_INTS, 'Int64')})


def _past_scope(cd):
    """Select the four amounts and retain any incomplete section 11 line."""
    from .crop_valuation import GrossOutputCheckError

    line = [*_KEYS, 'production_obs']
    s11 = cd['production_obs'].str.startswith('reported:s11:', na=False)
    share = is_share(cd['use'])
    amount = s11 & ~share
    if cd.loc[amount].duplicated([*line, 'use']).any():
        raise GrossOutputCheckError('past_use_comparison: a section 11 use occurs twice '
                                    'on one observation')
    include = (amount & cd['use'].isin(_PAST_USES)
               & cd['use_timing'].eq(TIMING_REALISED).fillna(False))
    # A listed crop may cover several holders or repeat within a holder.
    # An answer on one observation cannot complete another observation.
    coverage = include[amount].groupby([cd.loc[amount, key] for key in line],
                                      observed=True).sum()
    incomplete = coverage[coverage.ne(len(_PAST_USES))].index.droplevel('production_obs').unique()
    return include.to_numpy(dtype=bool), incomplete


def _past_conflicts(country, cd, q, kg, keys):
    """Conflicting answers preclude comparisons even in a common native unit."""
    from . import crop_valuation as V

    # Only the stated mass can conflict with a directly recorded weight.
    # A shipped conversion or a price estimate is no second observation.
    recorded = (V._strings(cd['KgSource']) == 'survey_kg') & (kg > 0)
    stated, *_ = V._stated_kilograms(
        country, cd['u'].to_numpy(dtype=object), q, np.full(len(q), 'NA', dtype=object),
        np.flatnonzero(recorded & (q > 0)), t=V._strings(cd['t']), crop=V._strings(cd['j']))
    disagree = np.isfinite(stated) & ~np.isclose(stated, kg, rtol=_SAME, atol=0)
    loss = (V._strings(cd['use']) == 'lost') & (V._floats(cd, 'Percent') > 0)

    def any_line(mask):
        return keys.isin(pd.MultiIndex.from_frame(cd.loc[mask, _KEYS]))

    return (('use_zero_kg_positive', any_line((q == 0) & recorded)),
            ('loss_zero_percent_positive', any_line((q == 0) & loss)),
            ('use_weight_conflict', any_line(disagree)))


def _past_summary(cd, include, out, unkeyed):
    """Partition the input rows and household-crops, with no judgement of a gap."""
    summary = {}
    for wave, frame in cd.groupby('t', observed=True):
        here = out.xs(wave, level='t')
        got = here[here['status'] == COMPARED]
        selected = include[frame.index]
        s11 = frame['production_obs'].str.startswith('reported:s11:', na=False)
        shares = is_share(frame['use'])
        summary[wave] = {
            'unkeyed_fields': unkeyed.get(wave, 0),
            'included': _counts(frame.loc[selected, 'use']),
            'excluded': {'section_12': int((~s11).sum()),
                         'section_11_shares': int((s11 & shares).sum()),
                         'other_section_11_amounts': int((s11 & ~shares & ~selected).sum())},
            'household_crops': len(here), 'status': _counts(here['status']),
            'population': _counts(here['population']),
            'not_comparable': _counts(here['reason']),
            'by_basis': _counts(got['basis']),
            'past_value_class': _counts(here['value_class']),
            'past_kg_class': _counts(here['kg_class']),
            'compared': {('past_' + k if k.startswith('uses_') else k): v
                         for k, v in _comparison(got).items()}}
    return summary


def _check_past_prices(cd, record, converted):
    """Check the evidence needed to repeat the price screen on both sections."""
    from .crop_valuation import GrossOutputCheckError
    from .currency import CURRENCY_LEVEL, currency_for

    if not cd.empty and 'v' not in cd:
        raise GrossOutputCheckError('past_use_comparison needs the original cluster v to '
                                    'screen prices against neighbours. Omit market=.')
    for wave, frame in cd.groupby('t', observed=True):
        original = record.get('waves', {}).get(wave, {})
        counts = original.get('rows')
        if counts is not None and len(frame) != sum(counts.values()):
            raise GrossOutputCheckError('past_use_comparison needs the whole valued frame '
                                        f'for {wave} so that price donors agree')
        # A Feature concatenation can lose the conversion record. The
        # currency level or column survives. Check the original sale sum
        # as well in case a subsequent selection dropped both markers.
        currency = currency_for(COUNTRY, wave)
        wrong_unit = CURRENCY_LEVEL in frame and not frame[CURRENCY_LEVEL].eq(
            currency).fillna(False).all()
        expected = original.get('value', {}).get('reported')
        total = frame.loc[frame['ValuationSource'].eq('reported'), 'Value'].sum()
        if (converted or wrong_unit
                or (expected is not None and not np.isclose(total, expected, rtol=1e-9, atol=0))):
            raise GrossOutputCheckError('past_use_comparison needs the original sale values '
                                        f'in {currency} for {wave} to combine section 11 and '
                                        'section 12 prices. Omit numeraire=.')


def past_use_comparison(crop_disposition: pd.DataFrame, crop_production: pd.DataFrame, *,
                        shipped_factors: pd.DataFrame | None = None) -> pd.DataFrame:
    """Compare four recorded past uses to Ethiopia's 2013–14 and 2015–16 harvests.

    Supply the whole ``crop_disposition(valuation='sale_price')`` result and
    ``crop_production()`` covering the same waves. Pass the same
    ``shipped_factors=`` used for valuation, if any. Other countries and
    waves contribute no rows. Keep the original cluster and sale values
    (omit ``market=`` and ``numeraire=`` on disposition) to reproduce the
    valuation's local price checks and combine prices in Birr. See
    :func:`household_crop_check` for the common unit and harvest condition.

    Section 11's sold, seed, lost and stored amounts make up ``past_uses``.
    The questionnaire mixes plans with past consumption, gifts, repayments
    and feed. Those amounts, all shares and section 12 are excluded. A
    smaller subtotal can reflect omitted uses. A larger subtotal merits
    investigation. Neither identifies an erroneous answer.

    One row per ``(t, i, j)`` in section 9 or 11. The wave summary counts
    fields without a household in ``unkeyed_fields``. Both Q10 reasons count
    towards ``known unfinished``. Unusable amounts leave the comparison
    blank with a reason. A comparison in kilograms can rely on ``survey_kg``,
    the 2013–14 weight recorded beside a use. ``past_uses_minus_harvest``
    and ``past_uses_over_harvest`` describe the subtotal. Value and weight
    coverage also refer only to its parts. Wave counts, including exclusions,
    are in ``attrs['crop_past_uses']['Ethiopia']``.

    A missing harvest gate retains a recorded quantity. A No beside a
    positive harvest gives ``harvest_gate_conflict``. A zero use with positive
    recorded kilograms gives ``use_zero_kg_positive``, a zero loss with a
    positive percentage ``loss_zero_percent_positive``. Where positive
    recorded kilograms disagree with the quantity in a unit stating its
    mass, the reason is ``use_weight_conflict``. The first applicable reason
    is shown. No amount is inferred from a percentage.
    """
    from . import crop_valuation as V
    from . import quantity_audit as qa
    from .country import Country

    if 'ValuationSource' not in crop_disposition:
        raise V.GrossOutputCheckError("past_use_comparison needs a valued frame: "
                                      "crop_disposition(valuation='sale_price')")
    record = crop_disposition.attrs.get(V.ATTRS_KEY)
    check = 'past_use_comparison'
    _check_valued_alike(record, shipped_factors, check=check)
    cd = _flat(crop_disposition, 'crop_disposition', 'use', 'use_timing', 'production_obs',
               'Response', 'Quantity_kg', 'KgSource', 'Value', 'Percent', check=check)
    cd = cd[cd['t'].isin(_PAST_FILES)].reset_index(drop=True)
    cp = _flat(crop_production, 'crop_production', 'plot_id', check=check)
    waves = sorted(cd['t'].unique())
    cp = cp[cp['t'].isin(waves)].reset_index(drop=True)
    absent = sorted(set(waves) - set(cp['t']))
    if absent:
        raise V.GrossOutputCheckError(f'past_use_comparison: no crop_production for {absent}')
    _check_past_prices(cd, record[COUNTRY], 'conversion' in crop_disposition.attrs)

    if waves:
        country = Country(COUNTRY)
        scope = _past_scope(cd)
        fields = _section9(country, waves)
        out = _typed(_checked(country, cd, cp, fields, shipped_factors, V, qa,
                              past=scope)).sort_index()
        summary = _past_summary(cd, scope[0], out, fields.attrs.get('unkeyed_fields', {}))
    else:
        out = _typed(pd.DataFrame(index=pd.MultiIndex.from_arrays([[], [], []], names=_KEYS)))
        summary = {}
    renamed = {k: 'past_' + k for k in (
        'uses', 'uses_minus_harvest', 'uses_over_harvest', 'use_layer', 'uses_positive',
        'value_class', 'kg_class', 'parts', 'parts_valued', 'parts_kg')}
    out = out.rename(columns={**renamed, 'Value_known': 'past_value_known'})
    out.attrs[PAST_USE_ATTRS_KEY] = {COUNTRY: summary}
    return out


def _checked(country, cd, cp, s9, shipped_factors, V, qa, *, past=None) -> pd.DataFrame:
    labels, _ = V._catch_all_units(COUNTRY)

    def screened(frame, table):
        # Site Q compares within a wave, so the other waves' rows are not needed.
        return np.asarray(qa.implausible_quantities(frame, 'Quantity', table=table), dtype=bool)

    # The uses: the served rows, and the kilograms the valued frame gave them.
    flagged_use = screened(cd, 'crop_disposition')
    layers, bases = _LAYERS, _LAYER_BASIS
    donors = cd
    if past is not None:
        # Screen before selecting the subtotal. Its four use rows per
        # holder-crop are only part of the original valuation population.
        layers, bases = _PAST_LAYERS, _PAST_LAYER_BASIS
        donors = _past_sale_donors(country, cd)
        include, incomplete = past
        flagged_use = flagged_use[include]
        cd = cd[include].reset_index(drop=True)
    q = V._floats(cd, 'Quantity')
    resp = V._strings(cd['Response'])
    with np.errstate(invalid='ignore'):
        positive = (resp == 'reported') & (q > 0)
    use_kg = V._floats(cd, 'Quantity_kg')
    unknown = np.isin(resp, V.UNKNOWN_RESPONSES)
    if past is not None:
        # A percentage alone can make a W2 loss "reported".
        unknown |= (resp != 'gate-no') & ((resp != 'reported') | ~np.isfinite(q) | (q < 0))
        unknown |= (resp == 'gate-no') & (q > 0)
    uses = _amounts(cd, q, positive, unknown, use_kg,
                    _name_stated(country, cd, q, use_kg, V._strings(cd['KgSource'])),
                    flagged_use,
                    V._in_labels(cd['u'].to_numpy(dtype=object), labels), layers=layers)

    # The harvest: section 9's rows.  A sale on no one field is not a harvest.
    flagged_all = screened(cp, 'crop_production')
    line = (cp['plot_id'].astype(str) != _FARM_LEVEL).to_numpy()
    harvest = cp[line].reset_index(drop=True)
    hq = V._floats(harvest, 'Quantity')
    kg, layer = _harvest_kilograms(country, donors, harvest, shipped_factors,
                                   screened_sales=past is not None)
    layer = _name_stated(country, harvest, hq, kg, layer)
    with np.errstate(invalid='ignore'):
        hpos = hq > 0
    crops = _amounts(harvest, hq, hpos, np.zeros(len(harvest), dtype=bool), kg, layer,
                     flagged_all[line],
                     V._in_labels(harvest['u'].to_numpy(dtype=object), labels), layers=layers)
    served = pd.Series(np.isfinite(hq)).groupby(
        [harvest[k] for k in _KEYS], observed=True).sum().rename('served_lines')
    served = pd.concat([served, pd.Series(np.nan_to_num(hq)).groupby(
        [harvest[k] for k in _KEYS], observed=True).sum().rename('served_quantity')], axis=1)

    h, w = _side(crops, 'h'), _side(uses, 'w')
    keys = s9.index.union(w.index).union(h.index)
    if past is not None:
        keys = keys.union(incomplete)
    keys = keys.set_names(_KEYS)
    d = pd.concat([x.reindex(keys) for x in (s9, h, w, served)], axis=1)
    count = lambda col: d[col].fillna(0).to_numpy(dtype=float)                      # noqa: E731
    unfinished = d['unfinished'].astype('boolean').fillna(False).to_numpy(dtype=bool)

    # One unit on both sides, a real one, or kilograms.  An amount of 0 is 0 in any unit.
    hp, wp = count('h_positive') > 0, count('w_positive') > 0
    hu = d['h_unit'].to_numpy(dtype=object)
    wu = d['w_unit'].to_numpy(dtype=object)
    unit = np.where(hp, hu, wu)
    named = lambda side: d[f'{side}_named'].astype('boolean').fillna(True).to_numpy(dtype=bool)  # noqa: E731
    single = ((count('h_units') <= 1) & (count('w_units') <= 1)
              & (~(hp & wp) | ((hu == wu) & named('h') & named('w'))))
    in_kg = (count('h_kg_missing') == 0) & (count('w_kg_missing') == 0)

    absent_use = d['w_rows'].isna().to_numpy()
    unknown_use = count('w_unknown') > 0
    harvest_conflicts, use_conflicts = (), ()
    if past is not None:
        partial = keys.isin(incomplete)
        absent_use = absent_use & ~partial
        unknown_use |= partial
        if 'harvest_gate_conflict' in d:
            harvest_conflicts = (('harvest_gate_conflict', count('harvest_gate_conflict') > 0),)
        use_conflicts = _past_conflicts(country, cd, q, use_kg, keys)
    reason = np.full(len(d), None, dtype=object)
    for code, hit in (
            ('known_unfinished', unfinished),
            ('no_harvest_line', d['lines'].isna().to_numpy()),
            ('harvest_lines_do_not_match',
             (count('served_lines') != count('lines_with_quantity'))
             | ~np.isclose(count('served_quantity'), count('quantity'), rtol=_SAME, atol=0)),
            *harvest_conflicts,
            ('harvest_amount_unknown', count('lines_harvested_without_quantity') > 0),
            ('nothing_harvested', count('lines_with_quantity') == 0),
            ('no_use_line', absent_use),
            *use_conflicts,
            ('use_amount_unknown', unknown_use),
            ('harvest_state_unconverted', d['state_unconverted'].astype(
                'boolean').fillna(False).to_numpy(dtype=bool)),
            ('no_common_unit', ~single & ~in_kg)):
        reason = np.where((reason == None) & hit, code, reason)                     # noqa: E711
    ok = reason == None                                                             # noqa: E711

    rank = np.fmax(count('h_rank') * hp - ~hp, count('w_rank') * wp - ~wp)
    basis = np.array([bases.get(int(r)) for r in rank], dtype=object)
    is_kg = np.array([str(x).strip().casefold() == 'kg' for x in unit], dtype=bool)
    basis = np.where(single, np.where(is_kg | ~(hp | wp), 'recorded_kg', 'same_unit'), basis)
    if (ok & (basis == None)).any():                                                # noqa: E711
        raise AssertionError('household_crop_check: a comparison with no basis')
    native = lambda side: np.where(single, count(f'{side}_native'), count(f'{side}_kg'))  # noqa: E731
    amount_h, amount_w = np.where(ok, native('h'), np.nan), np.where(ok, native('w'), np.nan)
    with np.errstate(invalid='ignore', divide='ignore'):
        ratio = np.where(amount_h > 0, amount_w / amount_h, np.nan)
    layer_name = {v: k for k, v in layers.items()}
    converted = ok & ~single

    def side_layer(side, has):
        return [layer_name[int(r)] if c and p else None
                for r, c, p in zip(count(f'{side}_rank'), converted, has)]

    out = pd.DataFrame({
        'status': np.where(ok, COMPARED, NOT_COMPARABLE), 'reason': reason,
        'population': np.where(unfinished, KNOWN_UNFINISHED, NOT_KNOWN_UNFINISHED),
        'basis': np.where(ok, basis, None),
        'harvest_layer': side_layer('h', hp), 'use_layer': side_layer('w', wp),
        'harvest_condition': d['harvest_condition'].to_numpy(dtype=object),
        'harvest': amount_h, 'uses': amount_w,
        'unit': np.where(ok, np.where(single, np.where(hp | wp, unit, 'Kg'), 'Kg'), None),
        'uses_minus_harvest': amount_w - amount_h, 'uses_over_harvest': ratio,
        'fields': count('lines'), 'fields_not_harvested': count('fields_not_harvested'),
        'flagged_amounts': count('h_flagged') + count('w_flagged'),
        'uses_positive': count('w_positive'),
    }, index=keys)
    classes = _value_classes(cd, V)
    return out.join(classes, how='left')


def _value_classes(cd, V) -> pd.DataFrame:
    """``gross_output_check``'s full / partial / none over each crop's uses.

    Its population needs EHCVM's finished question, which Ethiopia does not ask, so
    the flags handed to it are blank and its population is not read.
    """
    plain = cd[[*_KEYS, 'use', 'Quantity', 'u', 'Quantity_kg', 'Value', 'Response',
                'ValuationSource']].assign(
        harvest_finished=pd.array([None] * len(cd), dtype='boolean'),
        harvest_recorded=pd.array([None] * len(cd), dtype='boolean')).set_index([*_KEYS, 'use'])
    plain.attrs = {}                       # else it is recognised as Ethiopia and left out
    got = V.gross_output_check(plain)
    return got[['value_class', 'kg_class', 'Value_known', 'parts', 'parts_valued', 'parts_kg']]


def _counts(series) -> dict[str, int]:
    return {str(k): int(n) for k, n in series.value_counts().sort_index().items()}


def _comparison(f: pd.DataFrame) -> dict[str, Any]:
    """Counts of one set of compared household-crops.  Plain numbers, no verdict."""
    ratio = f['uses_over_harvest'].dropna().astype(float)
    gap = f['uses_minus_harvest'].astype(float).to_numpy()
    scale = np.maximum(f['harvest'].astype(float).to_numpy(), f['uses'].astype(float).to_numpy())
    equal = np.abs(gap) <= _SAME * scale
    return {'household_crops': int(len(f)),
            'uses_less': int((~equal & (gap < 0)).sum()), 'uses_equal': int(equal.sum()),
            'uses_more': int((~equal & (gap > 0)).sum()),
            'uses_over_harvest_quantiles': ({str(p): float(ratio.quantile(p)) for p in _QUANTILES}
                                            if len(ratio) else {}),
            'with_flagged_amounts': int((f['flagged_amounts'] > 0).sum())}


def summarize(checked: pd.DataFrame) -> dict[str, Any]:
    """``{wave: record}`` of a :func:`household_crop_check` frame, JSON-safe.

    ``status`` and the reasons partition ``household_crops``; ``by_basis`` partitions
    the compared ones.  ``uses_equal`` is equality of the two recorded sums (to one
    part in 10^6), a description of the answers and not a pass.
    """
    waves: dict[str, Any] = {}
    flat = checked.reset_index()
    for wave, f in flat.groupby('t', observed=True):
        rec: dict[str, Any] = {'household_crops': int(len(f)), 'status': _counts(f['status'])}
        if wave in UNCHECKED_WAVES:
            rec['not_checked'] = dict(UNCHECKED_WAVES[wave])
            waves[str(wave)] = rec
            continue
        got = f[f['status'] == COMPARED]
        rec['population'] = _counts(f['population'])
        rec['not_comparable'] = {r: int((f['reason'] == r).sum()) for r in NOT_COMPARABLE_REASONS}
        rec['compared'] = _comparison(got)
        rec['by_basis'] = {b: _comparison(got[got['basis'] == b]) for b in BASES}
        rec['by_harvest_condition'] = {
            c: _comparison(got[got['harvest_condition'] == c])
            for c in sorted(got['harvest_condition'].dropna().unique())}
        rec['layers'] = {
            f'{a} / {b}': int(n) for (a, b), n in got[got['harvest_layer'].notna()
                                                       | got['use_layer'].notna()]
            .fillna({'harvest_layer': 'none needed', 'use_layer': 'none needed'})
            .groupby(['harvest_layer', 'use_layer']).size().items()}
        lines = f[f['population'] == NOT_KNOWN_UNFINISHED]
        for col in ('value_class', 'kg_class'):
            rec[col] = _counts(lines[col].dropna())
        rec['with_a_field_not_harvested'] = int((f['fields_not_harvested'] > 0).sum())
        rec['compared_with_a_field_not_harvested'] = int((got['fields_not_harvested'] > 0).sum())
        rec['nothing_harvested_with_uses'] = int(((f['reason'] == 'nothing_harvested')
                                                  & (f['uses_positive'] > 0)).sum())
        waves[str(wave)] = rec
    return waves
