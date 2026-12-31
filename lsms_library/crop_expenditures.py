"""What a household paid for crop inputs, and what the inputs it used were worth (GH #2395).

``Country(c).crop_expenditures()`` is calculated when it is asked for, from the served
``plot_inputs`` and, for the last price step of seed, ``crop_production``.  Neither table
changes and nothing is written to a cache.

Two views:

* the household table (the default): one row per household, input, crop, grade and unit, with
  what was paid, what was bought, what was used, and a price and a value for the use;
* ``view='purchases'``: one row per recorded purchase line, never added and never converted.
  Its ``pair == 'complete'`` rows are the only evidence any price here rests on, and what a
  Metrology fit reads.

Where a price comes from, in order (``Price_source``):

1. ``own``: the household's own purchase in the same unit, or through a stated size;
2. ``payment_for_use``: a payment asked for the very quantity used (declared per round);
3. ``local_median``: the median over at least three OTHER households, at cluster, District
   (keyed with Region), Region, country.  This step can be replaced, see below;
4. ``crop_sales``, seed only: the same ladder over the household sales of that crop.

A row that no step serves, or whose quantity cannot be right, keeps its recorded quantity and
unit, has no value, and says why in ``Price_note`` (:data:`NOTES`).

Two steps are replaceable, and nothing else is.  Each takes the rows to answer and the evidence
and returns one answer per row, in the same order:

* the price step, by default :func:`local_medians`; :class:`FittedPrices` asks a Metrology fit;
* the size step, by default :func:`stated_sizes`; :class:`FittedSizes` adds fitted sizes.

What no replacement can switch off stands in :func:`household_table`: the household's own
purchase, the ten-times rules, the crop sales, the rules on units, the mixed categories, the
notes and the counts.

What a country must say about its rounds is in ``countries/{C}/_/crop_expenditures.yml``
(:func:`rules_for`).  A country has the table when it has that file.  Plan, evidence and scores:
``.coder/ledger/2395-crop-expenditures.md``.  Guide: ``docs/guide/crop-expenditures.md``.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass, fields
from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml

from ._food_iu import explicit_unit
from .paths import countries_root

TABLE = 'crop_expenditures'
#: ``attrs`` key, ``{country: record}``.
ATTRS_KEY = 'crop_expenditures'
VIEWS = ('households', 'purchases')

GOOD = ['input', 'j', 'grade']
HOUSEHOLD_LEVELS = ['t', 'v', 'i', *GOOD, 'u']
PURCHASE_LEVELS = [*HOUSEHOLD_LEVELS, 'purchase_obs']
SEED = 'Seed'
ANY_CROP = '(not crop-specific)'
FARM = 'Farm-level'
UNKNOWN_UNIT = 'Unknown'
AS_REPORTED = 'as_reported'

#: A cell prices a row from this many OTHER households (GH #2147's floor).
OTHERS = 3
#: "Far off": more than this many times.
FAR = 10
#: A median is a yardstick for single purchases only from this many of them.
YARDSTICK = 5
#: The upper-tail rule on a use, in kg or L: over ``100 x p90`` of 30 or more uses, floor 1.
#: Site Q's own rule (``quantity_audit``), which reads recorded units.
USE_TIMES, USE_CELL, USE_FLOOR = 100, 30, 1.
#: Bounds, in kg or L, of the three size bands.  A price is never carried to a larger band.
BANDS = (.05, 200.)
#: Kilograms a bare sack may hold when a farm total is compared with the plot answers.  Mineral
#: fertilizer: 2,056 of the 2,066 purchases in a sack of stated size are of 25 to 50 kg.
BARE_SACKS = ('Sac',)
SACK_KG = {'mineral': (25., 50.), 'other': (25., 100.)}
MINERAL = r'Urea|NPK|DAP|hosphate|[Ii]norgani|Mixed fertilizer'
#: Labels that pool several products.  Others price one only where the country's rules say so.
MIXED_LABEL = r'\b[Oo]ther\b|\b[Aa]utres?\b'
#: Crops whose harvest is not what is sown, so their sales never price their seed.
#: (cotton, vegetables and melons).
HARVEST_NOT_SEED = (r'Coton|Cotton|Pastèque|Melon|Gombo|Tomate|Oignon|Piment|Poivron|Courge|Carotte|Chou|Salade'
                    r'|Aubergine|Jaxatu|Oseille|Betterave')
#: A fitted size rests on at least this many purchases, and as many in the anchor unit.
FIT_FLOOR = 10

OWN, OWN_SIZE = 'own', 'own_stated_size'
FOR_USE = 'payment_for_use'
LOCAL, LOCAL_SIZE = 'local_median', 'local_median_stated_size'
SALES, SALES_SIZE = 'crop_sales', 'crop_sales_stated_size'
#: What ``_stated_size`` becomes where a size came from a fit.
STATED, FITTED_SIZE = '_stated_size', '_fitted_size'
FITTED = 'fitted'
#: ``Price_source`` -> the registry entries behind it; ``payment_for_use`` has its country's own.
DERIVATION_KEYS = {
    OWN: ('::crop_expenditures::own-price',),
    OWN_SIZE: ('::crop_expenditures::own-price', '::crop_expenditures::price-through-size'),
    LOCAL: ('::crop_expenditures::local-median',),
    LOCAL_SIZE: ('::crop_expenditures::local-median', '::crop_expenditures::price-through-size'),
    SALES: ('::crop_expenditures::crop-sale-price',),
    SALES_SIZE: ('::crop_expenditures::crop-sale-price', '::crop_expenditures::price-through-size'),
    FITTED: ('::crop_expenditures::metrology-fit',),
}
DERIVATION_KEYS |= {k.replace(STATED, FITTED_SIZE): (*v[:1], '::crop_expenditures::metrology-fit')
                    for k, v in list(DERIVATION_KEYS.items()) if k.endswith(STATED)}

# Why a row has no value -----------------------------------------------------
NOT_USED = 'no use in this unit'
QUANTITY = 'quantity implausible'
HUNDRED = 'use over 100 times the usual'
NO_UNIT = 'unit names nothing'
MIXED = 'mixed category'
FERTILIZER_PRICE = 'price as high as fertilizer'
PURCHASE_UNIT = 'purchase unit uncertain'
FEW_OTHERS = 'fewer than 3 other buyers'
SMALLER = 'price only in a smaller unit'
OTHER_UNITS = 'bought only in other units'
NOT_SEED = 'crop sale is not the seed'
NOBODY = 'nobody bought it'
NO_FIT = 'no price in the fit'
CODE_LOST = 'input code compromised'
CODE_UNKNOWN = 'input code unverified'
# What to know about a price or a value ---------------------------------------
REPLACED = 'own price replaced'
TOO_HIGH = 'own price kept, too high'
UNCHECKED = 'own price not checked'
PART = 'part of the use has no price'
FEW_BUYERS = 'few buyers'
DOUBTFUL = 'unit doubtful'
PLOTS_PAID = 'plots disagree, value is the payment'
PLOTS_HIGH = 'plots disagree, total too high'
PLOTS_LOW = 'plots disagree, total too low'
ROUNDS = 'price unlike other rounds'
#: Every note, in the order in which a row's notes are written, joined by :data:`NOTE_SEP`.
NOTES = (NOT_USED, QUANTITY, HUNDRED, NO_UNIT, MIXED, FERTILIZER_PRICE, PURCHASE_UNIT, SMALLER, NO_FIT, FEW_OTHERS,
         OTHER_UNITS, NOT_SEED, NOBODY, REPLACED, TOO_HIGH, UNCHECKED, PART, FEW_BUYERS, DOUBTFUL,
         PLOTS_PAID, PLOTS_HIGH, PLOTS_LOW, ROUNDS, CODE_LOST, CODE_UNKNOWN)
NOTE_SEP = '; '

_MALI_SACK_PURCHASE = 'Mali::plot_inputs::purchase-sac-as-kilogram'

#: Which corrected payments may price OTHER households.  Every key a country registers on the
#: payment or the quantity bought in ``plot_inputs`` must be here (a test compares); a key that is
#: not prices nobody else.  ``own``: corrected from the household's own answers, or a change of
#: label, so still its own evidence.  ``not-a-payment``: the key speaks of the quantity used.
PAYMENT_CLASSES = {
    # EHCVM section 16B. Use corrections leave payments alone. Unit
    # corrections interpret the household's own answers. Keep the uncertain
    # payment and both implausible prices out of the pool for other farms.
    '::plot_inputs::use-in-50kg-sacks': 'not-a-payment',
    '::plot_inputs::use-from-plot-sacks': 'not-a-payment',
    '::plot_inputs::use-unit-read-as-kilogram': 'not-a-payment',
    '::plot_inputs::use-tonne-read-as-litre': 'not-a-payment',
    '::plot_inputs::purchase-in-50kg-sacks': 'own',
    '::plot_inputs::purchase-unit-read-as-kilogram': 'own',
    '::plot_inputs::purchase-tonne-read-as-litre': 'own',
    '::plot_inputs::payment-hundredfold': 'estimated',
    '::plot_inputs::purchase-prices-no-other-household': 'suspect',
    'Mali::plot_inputs::tonne-code-reunited': 'own',
    'Mali::plot_inputs::tonne-code-withheld': 'own',
    _MALI_SACK_PURCHASE: 'suspect',
    'Mali::plot_inputs::use-sac-as-kilogram': 'not-a-payment',
    'Mali::plot_inputs::use-sac-withheld': 'not-a-payment',
    'Mali::plot_inputs::organic-total-98-unknown': 'not-a-payment',
    'Niger::plot_inputs::organic-total-98-unknown': 'not-a-payment',
    # In 2011-12 the second report of a purchase is suppressed, and an
    # apparent unit code has no usable denominator. Neither can set a price.
    'Niger::plot_inputs::purchase-in-both-seasons': 'suspect',
    'Niger::plot_inputs::use-in-both-seasons': 'not-a-payment',
    'Niger::plot_inputs::quantity-used-99-unknown': 'not-a-payment',
    'Niger::plot_inputs::unit-code-as-quantity-bought': 'suspect',
}
PRICING_CLASSES = ('own', 'not-a-payment')

#: True on a ``plot_inputs`` row whose input label the survey file has lost (GH #2782).  It keeps its
#: quantities and payment, and neither gives a price nor gets one, whatever route is taken.
CODE_FLAG = 'Input_code_compromised'
#: The round the flag speaks of.  There, a row without a verdict is no evidence either.
CODES_JUDGED = ('CotedIvoire', '2021-22')
#: Households of that round whose labels the table being built shows to be sound (:meth:`_Fits.ask`).
_SOUND: ContextVar[frozenset] = ContextVar('sound_input_labels', default=frozenset())


class CropExpendituresError(ValueError):
    """An argument of ``crop_expenditures()`` that cannot be honoured."""


class FitPricesNothingWarning(UserWarning):
    """The fit in ``metrology=`` gives no price in a country and round where inputs were bought.

    Its rows then say :data:`NO_FIT` and have no value, so a total falls for want of a fit.
    """


# ---------------------------------------------------------------------------
# what a country says about its rounds
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Rules:
    """``countries/{C}/_/crop_expenditures.yml``, read once."""

    #: Rounds whose use is asked per plot; elsewhere the ``Farm-level`` row is the total.
    use_from_plots: tuple = ()
    #: ``{t, input, derivation}``: the payment on a plot line is for the quantity used on that line.
    payment_for_use: tuple = ()
    #: ``{t, input, used, bought, derivation[, note]}``: two labels of one form code that price each other.
    units_alike: tuple = ()
    #: ``{input, j, scores: {t: {priced, error, others}}}``: categories that pool products.
    mixed: tuple = ()
    #: ``{t, input, j, grade, u | per, median, purchases, others[, blank]}``.
    unlike_rounds: tuple = ()
    #: ``{t, input, j, grade[, u], median, purchases, fertilizer, derivation}``: bought at the price of
    #: fertilizer, so others never price a use in the unit ``u``; without ``u``, in kilograms.
    priced_as_fertilizer: tuple = ()
    #: ``{t, input, j, grade, u, derivation}``: purchases in this unit price their own household only.
    own_only: tuple = ()


def _rules_path(country: str) -> Path:
    return countries_root() / country / '_' / f'{TABLE}.yml'


@lru_cache(maxsize=None)
def _read_rules(path: Path) -> Rules:
    block = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
    known = {f.name for f in fields(Rules)}
    if not isinstance(block, Mapping) or set(block) - known:
        raise ValueError(f"{path}: expected only {sorted(known)}")
    return Rules(**{k: tuple(v or ()) for k, v in block.items()})


def rules_for(country: str) -> Rules:
    """What *country* says about its rounds; refused where it has no such file."""
    if not supports(country):
        raise CropExpendituresError(unsupported(country))
    return _read_rules(_rules_path(country))


def supports(country: str) -> bool:
    """Whether *country* serves this table."""
    return _rules_path(country).is_file()


def listed(country: str) -> list[str]:
    """``[TABLE]`` where *country* serves it, for the places that list a country's tables."""
    return [TABLE] if supports(country) else []


def countries() -> list[str]:
    """The countries that serve this table."""
    return sorted(p.parent.parent.name for p in countries_root().glob(f'*/_/{TABLE}.yml'))


def unsupported(country: str) -> str:
    return (f"{country} does not serve {TABLE}.  Countries that do: "
            f"{', '.join(countries()) or 'none'}")


# ---------------------------------------------------------------------------
# the served rows, flat
# ---------------------------------------------------------------------------

def _numbers(frame: pd.DataFrame, name: str) -> pd.Series:
    if name not in frame:
        return pd.Series(np.nan, index=frame.index, dtype=float)
    return pd.Series(pd.to_numeric(frame[name], errors='coerce').to_numpy(dtype=float, na_value=np.nan),
                     index=frame.index)


def _labels(frame: pd.DataFrame, name: str, missing: str = '') -> pd.Series:
    if name not in frame:
        return pd.Series(missing, index=frame.index, dtype=object)
    s = frame[name]
    return s.astype(str).astype(object).where(s.notna() & s.astype(str).ne(''), missing)


def _usable(units: Iterable[Any], country: str) -> np.ndarray:
    """A unit that names something: not missing, not money, not a catch-all."""
    from .crop_valuation import _catch_all_units
    from .quantity_audit import _usable_units
    units = pd.Series(list(units), dtype=object)
    return np.asarray(_usable_units(units), dtype=bool) & ~units.isin(_catch_all_units(country)[0]).to_numpy()


def _code_notes(d: pd.DataFrame, country: str) -> pd.Series:
    """Why the input label of a row is no evidence (:data:`CODE_LOST`, :data:`CODE_UNKNOWN`), or ''.

    A True flag holds under any country name.  For the rest the country and the round must be known.
    """
    home, judged = CODES_JUDGED
    named = set(_labels(d, 'country', country))
    if home in named | {country} and named - {country}:
        raise CropExpendituresError(f"{TABLE} is calculated for one country at a time: the rows are of "
                                    f"{sorted(named)}, the country asked for is {country!r}")
    flag, t = _labels(d, CODE_FLAG), _labels(d, 't')
    if country == home and t.eq('').any():
        raise CropExpendituresError(f"{home}: rows without the round `t`, so nothing says whether {CODE_FLAG} applies to "
                                    "them.  Keep `t` when selecting a round, e.g. .xs(..., level='t', drop_level=False)")
    unknown = t.eq(judged) & ~flag.isin(['True', 'False']) if country == home else False
    return pd.Series(np.select([flag.eq('True'), unknown], [CODE_LOST, CODE_UNKNOWN], ''), index=d.index, dtype=object)


def _flat(plot_inputs: pd.DataFrame, geo: pd.DataFrame | None, country: str, held_out: frozenset = frozenset()) -> pd.DataFrame:
    """One line per served row, as text and floats, with its place.

    Quantities are screened without the rows whose label is lost, and purchases also without those
    of *held_out*: they price nothing and so need no verdict.
    """
    from .quantity_audit import implausible_purchases, implausible_quantities
    d = plot_inputs.reset_index()
    flat = pd.DataFrame({k: _labels(d, k) for k in ('t', 'v', 'i', 'plot_id', 'input')})
    if 'plot_id' not in d:                          # a table on the household's own grain
        flat['plot_id'] = FARM
    flat['code'] = _code_notes(d, country)
    flat['j'] = _labels(d, 'crop' if 'crop' in d else 'j', ANY_CROP)
    flat['u'], flat['bought_u'] = _labels(d, 'u', UNKNOWN_UNIT), _labels(d, 'Unit_purchased', UNKNOWN_UNIT)
    improved = {'True': 'improved', 'False': 'not improved'}
    flat['grade'] = _labels(d, 'Improved').map(improved).fillna(AS_REPORTED)
    flat['used'], flat['bought'] = _numbers(d, 'Quantity'), _numbers(d, 'Quantity_purchased')
    flat['paid'] = _numbers(d, 'Value_purchased')
    flat['Derivation'] = _labels(d, 'Derivation')
    flat['purchased'], flat['applied'] = _labels(d, 'Purchased').eq('True'), _labels(d, 'Applied').eq('True')
    flat['farm'] = flat.plot_id.eq(FARM)
    sound = flat.code.eq('').to_numpy()
    judged = sound & ~flat.i.isin(held_out).to_numpy()
    flat['used_bad'] = flat['bought_bad'] = False
    flat.loc[sound, 'used_bad'] = np.asarray(implausible_quantities(plot_inputs[sound], 'Quantity', table='plot_inputs'), dtype=bool)
    flat.loc[judged, 'bought_bad'] = np.asarray(implausible_purchases(plot_inputs[judged]), dtype=bool)
    return _placed(flat, geo, country)


def _placed(rows: pd.DataFrame, geo: pd.DataFrame | None, country: str) -> pd.DataFrame:
    """Join Region and District on ``(t, v)``; a District is keyed with its Region."""
    place = pd.DataFrame(columns=['t', 'v', 'Region', 'District'], dtype=object)
    if geo is not None and len(geo):
        g = geo.reset_index()
        place = pd.DataFrame({k: _labels(g, k) for k in place}).drop_duplicates(['t', 'v'])
    out = rows.merge(place, on=['t', 'v'], how='left')
    out[['Region', 'District']] = out[['Region', 'District']].fillna('')
    known = out.District.ne('') & out.Region.ne('')
    return out.assign(_district=np.where(known, out.Region + '|' + out.District, ''), country=country)


def _payment_may_price(derivation: pd.Series) -> np.ndarray:
    """False where a corrected payment is not known to be the household's own evidence."""
    from .derivations import MULTI_SEP
    ok = {d: all(PAYMENT_CLASSES.get(k) in PRICING_CLASSES for k in d.split(MULTI_SEP)) if d else True
          for d in derivation.unique()}
    return derivation.map(ok).to_numpy(dtype=bool)


def _purchase_lines(flat: pd.DataFrame, country: str) -> pd.DataFrame:
    """One line per served row that records a purchase, with what it can be used for."""
    p = flat[flat.purchased | flat.bought.gt(0) | flat.paid.gt(0)].copy()
    p['pair'] = np.select(
        [~p.bought.gt(0) & ~p.paid.gt(0), ~p.bought.gt(0), p.paid.isna(), ~p.paid.gt(0),
         ~_usable(p.bought_u, country)],
        ['neither', 'no_quantity', 'no_payment', 'zero_payment', 'no_unit'], 'complete')
    p['pair'] = p.pair.mask(p.pair.eq('complete') & p.code.ne(''), p.code.str.replace(' ', '_'))
    p['purchase_obs'] = p.groupby(['t', 'v', 'i', *GOOD, 'bought_u'], sort=False).cumcount() + 1
    return p


def _joined(keys: pd.Series) -> str:
    from .derivations import union_keys
    got = union_keys([k for k in keys if k])
    return '' if pd.isna(got) else got


def _added(rows: pd.DataFrame, by: list[str], **sums: tuple[str, str]) -> pd.DataFrame:
    """Add up *sums* within *by*, and join the registry keys of the rows added."""
    out = rows.groupby(by, sort=False).agg(**sums)
    keyed = rows[rows.Derivation.ne('')]
    out['Derivation'] = (keyed.groupby(by, sort=False).Derivation.agg(_joined).reindex(out.index).fillna('')
                         if len(keyed) else '')
    return out


def _paid_for_use(rows: pd.DataFrame, rules: Rules) -> pd.Series:
    """Plot lines whose payment was asked for the quantity used on that line."""
    out = pd.Series(False, index=rows.index)
    for r in rules.payment_for_use:
        out |= rows.t.eq(str(r['t'])) & rows.input.eq(r['input']) & ~rows.farm
    return out


def _households(flat: pd.DataFrame, lines: pd.DataFrame, rules: Rules) -> pd.DataFrame:
    """Use and purchase on one grain.  A purchase in another unit than the use is its own row."""
    by_plot = flat.t.isin(rules.use_from_plots)
    use = _added(flat[(flat.farm != by_plot) & flat.used.gt(0)], HOUSEHOLD_LEVELS,
                 Quantity=('used', 'sum'), used_bad=('used_bad', 'any'))
    p = lines[lines.bought.gt(0) | lines.paid.gt(0)]
    # A payment asked for the use stands beside that use, in its unit.
    p = p.assign(u=p.u.where(_paid_for_use(p, rules) & p.bought.isna(), p.bought_u))
    total = lambda s: s.sum(min_count=1)  # noqa: E731
    bought = _added(p, HOUSEHOLD_LEVELS, Expenditure=('paid', total), Quantity_purchased=('bought', total))
    out = use.join(bought, how='outer', lsuffix='', rsuffix='_p', sort=False).reset_index()
    keys = out[['Derivation', 'Derivation_p']].fillna('')
    both = keys.ne('').all(axis=1)
    out['Derivation'] = keys.Derivation.where(keys.Derivation.ne(''), keys.Derivation_p)
    out.loc[both, 'Derivation'] = [_joined(pd.Series(k)) for k in keys[both].to_numpy()]
    out['used_bad'] = out.used_bad.eq(True)
    return out.drop(columns='Derivation_p')


# ---------------------------------------------------------------------------
# the replaceable steps
# ---------------------------------------------------------------------------

def stated_sizes(rows: pd.DataFrame, evidence: pd.DataFrame | None = None) -> pd.DataFrame:
    """The default size step: the size the unit label states, or none.

    Returns ``size`` (kg or L in one unit), ``dimension`` (``'kg'`` / ``'L'``) and ``size_source``.
    """
    known = {u: explicit_unit(u) for u in rows.u.unique()}
    got = [known[u] for u in rows.u]
    return pd.DataFrame({'size': [z[1] if z else np.nan for z in got], 'dimension': [z[0] if z else '' for z in got],
                         'size_source': ['stated' if z else '' for z in got]}, index=rows.index)


def _band(size: pd.Series) -> np.ndarray:
    """0 under 50 g or ml, 2 above 200 kg or L, 1 for every other unit, sized or not."""
    s = size.fillna(1.).to_numpy()
    return np.select([s < BANDS[0], s <= BANDS[1]], [0, 1], 2)


LEVELS = (('v', 'v'), ('District', '_district'), ('Region', 'Region'), ('country', 'country'))


def _median_of_others(evidence: pd.DataFrame, rows: pd.DataFrame, by: list[str]) -> tuple[np.ndarray, np.ndarray]:
    """Median price over the OTHER households of the cell *by*, and how many they are.

    A household counts once, at its payments over its quantities.
    """
    hh = evidence.groupby([*by, 'i'], sort=False)[['paid', 'q']].sum()
    price = (hh.paid / hh.q).rename('p').reset_index().sort_values([*by, 'p'], kind='stable')
    g = price.groupby(by, sort=False)
    price['rank'], price['n'] = g.cumcount(), g.p.transform('size')
    price['start'] = np.arange(len(price)) - price['rank']
    p = price.p.to_numpy()
    x = (rows[[*by, 'i']].merge(price.drop_duplicates(by)[[*by, 'start', 'n']], on=by, how='left')
         .merge(price[[*by, 'i', 'rank']], on=[*by, 'i'], how='left'))
    own = x['rank'].notna().to_numpy()
    others = x.n.fillna(0).to_numpy(dtype=int) - own
    start, rank = x.start.fillna(0).to_numpy(dtype=int), x['rank'].fillna(0).to_numpy(dtype=int)

    def at(k):
        k = np.maximum(k, 0)
        return p[np.minimum(start + k + (own & (k >= rank)), len(p) - 1)]
    median = (at((others - 1) // 2) + at(others // 2)) / 2
    return np.where(others >= OTHERS, median, np.nan), others


def _ladder(rows: pd.DataFrame, evidence: pd.DataFrame) -> pd.DataFrame:
    """Price per ``unit``, from the narrowest place with enough other households.

    Evidence marked ``own_cluster_only`` counts at the cluster and nowhere wider.
    """
    n = len(rows)
    price, level, count = np.full(n, np.nan), np.full(n, '', dtype=object), np.zeros(n, dtype=int)
    for name, column in LEVELS if n else ():
        e = evidence[evidence[column].ne('') & (~evidence.own_cluster_only if name != 'v' else True)]
        if not len(e):
            continue
        got, others = _median_of_others(e, rows, ['t', *GOOD, 'unit', column])
        take = np.isnan(price) & np.isfinite(got) & rows[column].ne('').to_numpy()
        price[take], level[take], count[take] = got[take], name, others[take]
    return pd.DataFrame({'Price': price, 'Price_level': level, 'Price_households': count}, index=rows.index)


def _only_smaller(rows: pd.DataFrame, evidence: pd.DataFrame) -> np.ndarray:
    """Rows with a size whose input was bought only in smaller size bands."""
    key = ['t', *GOOD, 'dimension']
    given = evidence[evidence['size'].notna()]
    top = given.assign(_band=_band(given['size'])).groupby(key)._band.max()
    top = top.reindex(pd.MultiIndex.from_frame(rows[key])).to_numpy(dtype=float, na_value=np.nan)
    return rows['size'].notna().to_numpy() & (top < _band(rows['size']))


def _through_size(find: Callable, rows: pd.DataFrame, evidence: pd.DataFrame) -> pd.DataFrame:
    """``find`` per kg or L, times the size of the row's unit; a price never goes up a band."""
    out = pd.DataFrame({'Price': np.nan, 'Price_level': '', 'Price_households': 0}, index=rows.index)
    e = evidence[evidence['size'].notna()]
    e = e.assign(unit=e.dimension, q=e.q * e['size'], _band=_band(e['size']))
    band = _band(rows['size'])
    for b in range(len(BANDS) + 1):
        r = rows[rows['size'].notna().to_numpy() & (band == b)]
        if len(r):
            got = find(r.assign(unit=r.dimension), e[e._band.ge(b)])
            out.loc[r.index] = got.assign(Price=got.Price * r['size'])
    return out


def _first(*steps: tuple[pd.DataFrame, str]) -> pd.DataFrame:
    """The first step with a price, per row, under its own name."""
    out = None
    for got, name in steps:
        got = got.assign(Price_source=np.where(got.Price.notna(), name, ''))
        out = got if out is None else out.where(out.Price.notna(), got)
    return out


def local_medians(rows: pd.DataFrame, evidence: pd.DataFrame) -> pd.DataFrame:
    """The default price step: the median over three or more other households.

    *rows* and *evidence* hold ``t, i, v, _district, Region, country, input, j, grade, unit``
    (``unit``: the recorded unit, or the one it is priced with), ``size`` and ``dimension``, and
    *rows* ``bought_as``, the label purchases have for the unit;
    *evidence* also ``paid``, ``q`` and ``own_cluster_only``.  Same unit first, then per kilogram
    or litre between units that have a size.  Returns ``Price`` for one recorded unit,
    ``Price_source``, ``Price_level`` and ``Price_households``, one row per row asked.
    """
    return _first((_ladder(rows, evidence), LOCAL), (_through_size(_ladder, rows, evidence), LOCAL_SIZE))


# ---------------------------------------------------------------------------
# evidence
# ---------------------------------------------------------------------------

def _far_from_country(e: pd.DataFrame, by: list[str]) -> tuple[np.ndarray, np.ndarray]:
    """(too low, too high): over ten times off the country median, in cells of five or more."""
    y = np.log(e.paid / e.q)
    g = y.groupby([e[k] for k in by])
    off, enough = (y - g.transform('median')).to_numpy(), g.transform('size').ge(YARDSTICK).to_numpy()
    return enough & (off < -np.log(FAR)), enough & (off > np.log(FAR))


def _mixed_rows(rows: pd.DataFrame, rules: Rules) -> np.ndarray:
    """Rows of a category that pools products and that other households may not price."""
    pools = rows.input.str.contains(MIXED_LABEL, regex=True) | rows.j.str.contains(MIXED_LABEL, regex=True)
    may = [(str(t), m['input'], m['j']) for m in rules.mixed for t, score in m['scores'].items() if score['others']]
    return (pools & ~pd.MultiIndex.from_frame(rows[['t', 'input', 'j']]).isin(may)).to_numpy(dtype=bool)


def _evidence(lines: pd.DataFrame, rules: Rules, size_step: Callable) -> pd.DataFrame:
    """The purchases that may price anything, with ``own_only`` / ``own_cluster_only`` marks."""
    e = lines[lines.pair.eq('complete') & ~lines.bought_bad].drop(columns='u').rename(columns={'bought_u': 'u'})
    e = e.assign(q=e.bought, unit=_priced_as(e, rules, 'bought')).reset_index(drop=True)
    e[['size', 'dimension', 'size_source']] = size_step(e, e)
    low, high = _far_from_country(e, ['t', *GOOD, 'unit'])
    # A payment too high or an unclassified correction prices its own household only; a payment too low
    # also its own cluster, where whole clusters can share a unit.
    e['own_only'] = high | ~_payment_may_price(e.Derivation) | _own_only(e, rules)
    e['own_cluster_only'], e['too_low'] = low, low
    return e


def _priced_as(rows: pd.DataFrame, rules: Rules, side: str) -> pd.Series:
    """The unit a row is priced in: its own, or the declared twin of its label."""
    unit = rows.u
    for a in rules.units_alike:
        hit = rows.t.eq(str(a['t'])) & rows.input.eq(a['input']) & rows.u.eq(a[side])
        unit = unit.mask(hit, a['used'])
    return unit


def _bought_as(rows: pd.DataFrame, rules: Rules) -> pd.Series:
    """The label under which purchases record the row's unit, which is the one a fit knows."""
    label = rows.u
    for a in rules.units_alike:
        label = label.mask(rows.t.eq(str(a['t'])) & rows.input.eq(a['input']) & rows.u.eq(a['used']), a['bought'])
    return label


def _sale_lines(crop_production: pd.DataFrame | None, geo, country: str, size_step: Callable,
                held_out: frozenset = frozenset()) -> pd.DataFrame:
    """Household crop sales as evidence for seed, ``kg`` being the survey's own kilograms of a sale.

    The sales of *held_out* go before any other is judged against the country median.
    """
    if crop_production is None or not len(crop_production):
        crop_production = pd.DataFrame(columns=['t', 'v', 'i', 'crop', 'Unit_sold', 'Quantity_sold', 'Value_sold'])
    c = crop_production.reset_index()
    s = pd.DataFrame({k: _labels(c, k) for k in ('t', 'v', 'i')})
    s['j'], s['u'] = _labels(c, 'crop' if 'crop' in c else 'j'), _labels(c, 'Unit_sold', UNKNOWN_UNIT)
    s['q'], s['paid'], kg = _numbers(c, 'Quantity_sold'), _numbers(c, 'Value_sold'), _numbers(c, 'Quantity_sold_kg')
    s['kg'] = kg.where(kg.gt(0), s.q * _numbers(c, 'KgFactor_sold'))
    s = s[~s.i.isin(held_out) & s.paid.gt(0) & (s.q.gt(0) | s.kg.gt(0)) & _usable(s.u, country)
          & ~s.j.str.contains(HARVEST_NOT_SEED, regex=True)]
    s = _placed(s.assign(input=SEED, grade=AS_REPORTED, own_cluster_only=False), geo, country).reset_index(drop=True)
    s['unit'] = s.u
    s[['size', 'dimension', 'size_source']] = size_step(s, s)
    # A sale far off its country median per container, or per kilogram or litre, prices nothing at all.
    sized, off = s['size'].notna(), np.zeros(len(s), dtype=bool)
    for q, unit in ((s.q.where(~sized), s.u), ((s.q * s['size']).where(sized, s.kg), s.dimension.where(sized, 'kg'))):
        rows = np.flatnonzero(q.gt(0))
        low, high = _far_from_country(s.assign(q=q, unit=unit).iloc[rows], ['t', 'j', 'unit'])
        off[rows] |= low | high
    s = s[~off].reset_index(drop=True)
    return s


def _sale_prices(rows: pd.DataFrame, sales: pd.DataFrame) -> pd.DataFrame:
    """The ladder over crop sales: the same unit, then per kilogram or litre."""
    rows = rows.assign(grade=AS_REPORTED)
    told = sales[sales.q.gt(0)]
    weighed = sales[sales['size'].isna() & sales.kg.gt(0)]
    per_kg = pd.concat([told, weighed.assign(q=weighed.kg, size=1., dimension='kg')], ignore_index=True)
    return _first((_ladder(rows, told), SALES), (_through_size(_ladder, rows, per_kg), SALES_SIZE))


# ---------------------------------------------------------------------------
# the household table
# ---------------------------------------------------------------------------

def _own_prices(rows: pd.DataFrame, evidence: pd.DataFrame) -> pd.DataFrame:
    """The household's own payments over its own quantities, same unit first."""
    def find(r, e):
        by = ['t', 'i', *GOOD, 'unit']
        s = e.groupby(by)[['paid', 'q']].sum()
        got = (s.paid / s.q).reindex(pd.MultiIndex.from_frame(r[by])).to_numpy(dtype=float)
        return pd.DataFrame({'Price': got, 'Price_level': '', 'Price_households': 0}, index=r.index)
    return _first((find(rows, evidence), OWN), (_through_size(find, rows, evidence), OWN_SIZE))


def _payments_for_use(flat: pd.DataFrame, rows: pd.DataFrame, rules: Rules) -> tuple[pd.Series, pd.Series]:
    """(payment, quantity it covers) where the survey asked what was paid for the use itself."""
    line = flat[_paid_for_use(flat, rules) & flat.used.gt(0) & flat.paid.gt(0) & _payment_may_price(flat.Derivation)]
    got = line.groupby(HOUSEHOLD_LEVELS)[['paid', 'used']].sum().reindex(pd.MultiIndex.from_frame(rows[HOUSEHOLD_LEVELS]))
    return got.paid.set_axis(rows.index), got.used.set_axis(rows.index)


def _over_100_times(rows: pd.DataFrame) -> np.ndarray:
    """A use over 100 times the 90th percentile of the input's uses in the round, in kg or L."""
    q = (rows.Quantity * rows['size']).where(rows.Quantity.gt(0) & rows.size_source.eq('stated'))
    g = q.groupby([rows.t, rows.input, rows.dimension])
    p90 = g.transform(lambda s: s.quantile(.9)).where(g.transform('count').ge(USE_CELL)).clip(lower=USE_FLOOR)
    return q.gt(USE_TIMES * p90).to_numpy()


def _unit_doubtful(rows: pd.DataFrame, evidence: pd.DataFrame) -> np.ndarray:
    """Priced from outside a cluster that seems to use the unit for something smaller.

    Three or more purchases there by OTHER households in that unit, seed left out, at least half of
    them more than ten times below their country median.
    """
    # GH #2451. Only for this test, count the originally reported sacks.
    # Otherwise a corrected mineral purchase can silently clear the warning
    # on a different product, including manure. Work on the already screened
    # evidence so a held-out household never influences the test.
    from .derivations import MULTI_SEP
    marked = {d for d in evidence.Derivation.unique() if _MALI_SACK_PURCHASE in d.split(MULTI_SEP)}
    if marked:
        evidence = evidence.copy()
        evidence.loc[evidence.Derivation.isin(marked), 'unit'] = 'Sac'
        evidence['too_low'], _ = _far_from_country(evidence, ['t', *GOOD, 'unit'])
    by = ['t', 'v', 'unit']
    e = evidence[evidence.input.ne(SEED)]
    cell, own = (e.groupby(k).too_low.agg(['sum', 'size']) for k in (by, [*by, 'i']))
    at, mine = pd.MultiIndex.from_frame(rows[by]), pd.MultiIndex.from_frame(rows[[*by, 'i']])
    low, n = (cell[k].reindex(at).fillna(0).to_numpy() - own[k].reindex(mine).fillna(0).to_numpy() for k in ('sum', 'size'))
    outside = rows.Price.notna() & rows.Price_level.ne('') & rows.Price_level.ne('v') & rows.input.ne(SEED)
    return outside.to_numpy() & (n >= OTHERS) & (low >= n / 2)


def plot_answers(flat: pd.DataFrame, rows: pd.DataFrame, rules: Rules) -> pd.Series:
    """How many times the household's total is above (+) or below (-) its plot answers together.

    1 where they overlap, NA where there is no second answer or no common measure.  Both sides must
    state sizes in one dimension, or be the same label.  A bare sack may hold anything in
    :data:`SACK_KG`; the figure is the smallest ratio any size in that range allows.
    """
    d = flat[flat.used.gt(0) & ~flat.t.isin(rules.use_from_plots)]
    z = stated_sizes(d)
    sack = d.u.isin(BARE_SACKS)
    low, high = (np.where(d.input.str.contains(MINERAL, regex=True), SACK_KG['mineral'][k], SACK_KG['other'][k]) for k in (0, 1))
    d = d.assign(dim=np.where(sack, 'kg', z.dimension.where(z.dimension.ne(''), d.u)),
                 lo=d.used * np.where(sack, low, z['size'].fillna(1.)), hi=d.used * np.where(sack, high, z['size'].fillna(1.)),
                 named=z.dimension.ne('') | sack | _usable(d.u, ''))
    key = ['t', 'i', 'input', 'j']
    total, plots = (d[d.farm == farm].groupby(key).agg(dim=('dim', 'first'), dims=('dim', 'nunique'), lo=('lo', 'sum'),
                                                       hi=('hi', 'sum'), named=('named', 'all')) for farm in (True, False))
    c = total.join(plots, how='inner', rsuffix='_p')
    c = c[c.dims.eq(1) & c.dims_p.eq(1) & c.dim.eq(c.dim_p) & c.named & c.named_p]
    times = np.select([c.lo > c.hi_p, c.lo_p > c.hi], [c.lo / c.hi_p, -c.lo_p / c.hi], 1.)
    return pd.Series(times, index=c.index, dtype=float).reindex(pd.MultiIndex.from_frame(rows[key])).set_axis(rows.index)


def compare_rounds(evidence: pd.DataFrame) -> pd.DataFrame:
    """The purchase prices that are unlike the same country's other rounds.

    A cell is one input, crop, grade and unit (``u``), or all stated sizes together (``per``), in
    one round, with five purchases or more.  It is listed where its median is over ten times off
    the median of the other rounds' medians.  Between two rounds that lists both, since nothing
    says which is off.  Only where two or more other rounds agree with each other, within ten
    times, does the cell lose its values: ``blank``.

    ``countries/{C}/_/crop_expenditures.yml`` holds the result, so that a request for one round
    need not read the others; a test compares the two.
    """
    e = evidence.assign(price=evidence.paid / evidence.q, per='')
    sized = e[e['size'].notna()]
    e = pd.concat([e, sized.assign(price=sized.price / sized['size'], per=sized.dimension, u='')])
    cell = [*GOOD, 'u', 'per']
    m = e.groupby([*cell, 't']).price.agg(median='median', purchases='size').reset_index()
    m = m[m.purchases.ge(YARDSTICK)].reset_index(drop=True)
    out = []
    for _, g in m.groupby(cell):
        for k, row in g.iterrows() if len(g) > 1 else ():
            rest = g['median'].drop(k)
            if abs(np.log(row['median'] / rest.median())) > np.log(FAR):
                out.append({**row, 'others': rest.median(), 'rounds': len(g),
                            'blank': len(rest) > 1 and rest.max() <= FAR * rest.min()})
    return pd.DataFrame(out, columns=['t', *cell, 'median', 'purchases', 'others', 'rounds', 'blank'])


def _in_cell(rows: pd.DataFrame, c: Mapping[str, Any]) -> pd.Series:
    """Rows of the round, input, crop and grade that an entry of the country's rules names."""
    return rows.t.eq(str(c['t'])) & rows.input.eq(c['input']) & rows.j.eq(c['j']) & rows.grade.eq(c['grade'])


def _own_only(rows: pd.DataFrame, rules: Rules) -> np.ndarray:
    """Purchases the country excludes from other households' prices, by the unit bought."""
    out = np.zeros(len(rows), dtype=bool)
    unit = rows.get('bought_as', rows.u)
    for c in rules.own_only:
        out |= (_in_cell(rows, c) & unit.eq(c['u'])).to_numpy(dtype=bool)
    return out


def _priced_as_fertilizer(rows: pd.DataFrame, local: pd.DataFrame, rules: Rules) -> np.ndarray:
    """Rows to which other households give a price that is listed as fertilizer's.

    An entry names the unit used (``u``); without one it speaks of prices per kilogram.
    """
    out = np.zeros(len(rows), dtype=bool)
    per_kg = rows.dimension.eq('kg') & (rows.size_source.eq('stated') | local.Price_source.eq(LOCAL_SIZE))
    for c in rules.priced_as_fertilizer:
        cell = _in_cell(rows, c) & (rows.unit.eq(c['u']) if 'u' in c else per_kg)
        out |= (cell & local.Price.notna()).to_numpy()
    return out


def _unlike_rounds(rows: pd.DataFrame, rules: Rules, blank: bool = False) -> np.ndarray:
    """Rows priced by other households in a cell listed as unlike the country's other rounds.

    A cell names the unit bought (``u``), or ``per: kg`` / ``per: L`` for prices taken through a size.
    """
    out = np.zeros(len(rows), dtype=bool)
    for c in rules.unlike_rounds:
        if blank and not c.get('blank'):
            continue
        cell = _in_cell(rows, c)
        cell &= (rows.dimension.eq(c['per']) & rows.Price_source.eq(LOCAL_SIZE) if 'per' in c
                 else rows.unit.eq(c['u']) & rows.Price_source.isin([LOCAL, FITTED]))
        out |= cell.to_numpy()
    return out


def household_table(flat: pd.DataFrame, lines: pd.DataFrame, evidence: pd.DataFrame, sales: pd.DataFrame,
                    held_out: frozenset, country: str, rules: Rules, *, price_step: Callable = local_medians,
                    size_step: Callable = stated_sizes) -> pd.DataFrame:
    """The household rows with a price, a value and the notes; flat, every rule of the module applied."""
    x = _households(flat, lines, rules)
    place = flat.drop_duplicates(['t', 'v'])[['t', 'v', 'Region', 'District', '_district', 'country']]
    x = x.merge(place, on=['t', 'v'], how='left')
    x['unit'] = _priced_as(x, rules, 'used')
    # A purchase recorded under the twin label is priced in the same unit.
    x['unit'] = x.unit.where(x.unit.ne(x.u), _priced_as(x, rules, 'bought'))
    x['bought_as'] = _bought_as(x, rules)
    x[['size', 'dimension', 'size_source']] = size_step(x, evidence)

    named, used = _usable(x.u, country), x.Quantity.gt(0).to_numpy()
    seed, mixed = x.input.eq(SEED).to_numpy(), _mixed_rows(x, rules)
    others = evidence[~evidence.own_only]
    own, local = _own_prices(x, evidence), price_step(x, others)
    x['step_price'] = local.Price.notna()
    # Whatever the price step: no price up a size band, and none from others for a mixed category.
    local.loc[_only_smaller(x, others) | mixed, 'Price'] = np.nan
    # A fit supplies its own native prices without consulting the screened purchases.
    # A median carried from other units, e.g. kilograms to grams, remains eligible.
    restricted = _own_only(x, rules)
    local.loc[restricted & local.Price_source.eq(FITTED), 'Price'] = np.nan
    # Nor from purchases that look like fertilizer; a household that bought keeps its own price.
    dear = _priced_as_fertilizer(x, local, rules)
    local.loc[dear, 'Price'] = np.nan
    sold = _sale_prices(x, sales)
    sold.loc[mixed, 'Price'] = np.nan

    # An own price over ten times off the local one gives way to it, unless it is too high and the
    # household used at most twice what it bought: the same wrong unit on both sides cancels.
    bought = x.groupby(['t', 'i', *GOOD, 'unit']).Quantity_purchased.transform('sum').to_numpy()
    with np.errstate(divide='ignore', invalid='ignore'):
        off = np.log(own.Price.to_numpy() / local.Price.to_numpy())
    paid_twice = used & (x.Quantity.to_numpy() <= 2 * bought)
    far = np.abs(off) > np.log(FAR)
    kept = far & (off > 0) & paid_twice
    replaced = far & ~kept
    own.loc[replaced, 'Price'] = np.nan
    got = own.where(own.Price.notna(), local)
    got = got.where(got.Price.notna(), sold)

    note = {n: np.zeros(len(x), dtype=bool) for n in NOTES}
    ours = np.isin(got.Price_source, [OWN, OWN_SIZE]) & named
    note[REPLACED] = replaced & named
    note[TOO_HIGH] = kept & named
    note[UNCHECKED] = ours & local.Price.isna().to_numpy()
    got.loc[~named, 'Price'] = np.nan
    got.loc[got.Price.isna(), ['Price_source', 'Price_level', 'Price_households']] = ['', '', 0]

    paid, covers = _payments_for_use(flat[~flat.i.isin(held_out)], x, rules)
    pays = paid.notna().to_numpy() & named
    rest = (x.Quantity - covers).where(x.Quantity > covers, 0.)
    note[PART] = pays & rest.gt(0).to_numpy() & got.Price.isna().to_numpy()
    value = (paid + (rest * got.Price).fillna(0.)).where(pays, x.Quantity * got.Price)
    got.loc[pays, ['Price_source', 'Price_level', 'Price_households']] = [FOR_USE, '', 0]
    got.loc[pays, 'Price'] = (value / x.Quantity)[pays]
    for n in (REPLACED, TOO_HIGH, UNCHECKED):
        note[n] &= ~pays
    x = x.assign(**{c: got[c] for c in ('Price', 'Price_source', 'Price_level', 'Price_households')}, Value=value)

    note[QUANTITY], note[HUNDRED] = x.used_bad.to_numpy() & used, _over_100_times(x)
    note[DOUBTFUL] = _unit_doubtful(x, evidence)
    note[ROUNDS] = _unlike_rounds(x, rules)
    few = np.zeros(len(x), dtype=bool)
    for a in rules.units_alike:
        few |= (x.t.eq(str(a['t'])) & x.input.eq(a['input']) & x.unit.eq(a['used'])).to_numpy() & (a.get('note') == FEW_BUYERS)
    note[FEW_BUYERS] = few & x.Price_source.isin([LOCAL, LOCAL_SIZE]).to_numpy()
    times = plot_answers(flat, x, rules)
    apart = times.abs().gt(FAR).to_numpy() & used
    payment = x.Price_source.eq(OWN).to_numpy() & paid_twice
    note[PLOTS_PAID] = apart & payment
    note[PLOTS_HIGH], note[PLOTS_LOW] = (apart & ~payment & side.to_numpy() for side in (times.gt(0), times.lt(0)))

    no_value = note[QUANTITY] | note[HUNDRED] | note[DOUBTFUL] | note[PLOTS_HIGH] | _unlike_rounds(x, rules, blank=True)
    x.loc[no_value, ['Price', 'Value', 'Price_source', 'Price_level', 'Price_households']] = [np.nan, np.nan, '', '', 0]
    for n in (REPLACED, TOO_HIGH, UNCHECKED, PART, FEW_BUYERS):
        note[n] &= x.Price.notna().to_numpy()

    note[NOT_USED] = ~used
    why = used & x.Price.isna().to_numpy() & ~no_value
    for n, hit in _reasons(x, evidence, named, mixed, dear, restricted, seed, fitted=price_step is not local_medians):
        note[n] = why & hit
        why &= ~hit
    text = np.full(len(x), '', dtype=object)
    for n in NOTES:
        hit = note[n]
        text[hit] = [f'{old}{NOTE_SEP}{n}' if old else n for old in text[hit]]
    fitted = pd.MultiIndex.from_frame(evidence[evidence.size_source.eq(FITTED)][['t', *GOOD]].drop_duplicates())
    fitted = x.size_source.eq(FITTED) | pd.MultiIndex.from_frame(x[['t', *GOOD]]).isin(fitted)
    x['Price_source'] = x.Price_source.mask(fitted, x.Price_source.str.replace(STATED, FITTED_SIZE))
    return x.assign(Price_note=text, plot_times=times)


def _reasons(x, evidence, named, mixed, dear, restricted, seed, fitted):
    """Why a used row has no price: the first that holds."""
    def seen(by, e=evidence):
        return pd.MultiIndex.from_frame(x[by]).isin(pd.MultiIndex.from_frame(e[by].drop_duplicates()))
    good = ['t', *GOOD]
    return ((NO_UNIT, ~named), (MIXED, mixed), (FERTILIZER_PRICE, dear), (PURCHASE_UNIT, restricted),
            (SMALLER, _only_smaller(x, evidence)),
            (NO_FIT, np.full(len(x), fitted)), (FEW_OTHERS, seen([*good, 'unit'])), (OTHER_UNITS, seen(good)),
            (NOT_SEED, seed & x.j.str.contains(HARVEST_NOT_SEED, regex=True).to_numpy()),
            (NOBODY, np.ones(len(x), dtype=bool)))


# ---------------------------------------------------------------------------
# a Metrology fit in the place of a step
# ---------------------------------------------------------------------------

STAGE, KINDS = 'farm_input', ('prices', 'sizes')


def fit_targets(rows: pd.DataFrame, country: str, level: str, dimension: str = 'kg') -> pd.DataFrame:
    """The Metrology ``UNIT_KEY`` of each row, for a fit whose ``domain['market']`` is *level*.

    ``good`` is the input, for seed ``Seed: <crop>``; ``form`` the grade; ``stage`` ``farm_input``;
    ``period`` the round.  ``market`` is the cluster ``v``, the ``Region``, ``Region|District``, or
    the country's name.  ``unit`` is what the label states, else *dimension*.  A fit made with these
    labels answers here; *rows* may be a purchase view with its index reset.
    """
    from .currency import currency_for
    if level not in dict(LEVELS):
        raise CropExpendituresError(f"The fit's domain has market={level!r}; use one of {[k for k, _ in LEVELS]}")
    market = (country if level == 'country' else rows.Region + '|' + rows.District if level == 'District' else rows[level])
    money = {t: currency_for(country, t) for t in rows.t.unique()}
    stated = stated_sizes(rows).dimension
    return pd.DataFrame({
        'country': country, 't': rows.t, 'period': rows.t, 'market': market,
        'good': rows.input.where(rows.input.ne(SEED), rows.input + ': ' + rows.j), 'form': rows.grade, 'stage': STAGE,
        'unit': stated.where(stated.ne(''), dimension), 'currency': rows.t.map(money), 'u': rows.u},
        index=rows.index).astype('string')


class _Fits:
    """One fit or several, narrowest place first, asked for one row at a time."""

    def __init__(self, fits, country: str):
        self.country = country
        self.fits = [(f, f.manifest['domain'].get('market')) for f in fits]

    def ask(self, rows: pd.DataFrame, good_enough: Callable) -> pd.DataFrame:
        """The first answer that is good enough, per row, with the ``level`` of its fit."""
        out, rows = None, rows.assign(u=rows.get('bought_as', rows.u))
        for fit, level in self.fits:
            for dimension in ('kg', 'L'):
                want = fit_targets(rows, self.country, level, dimension)
                each = want.drop_duplicates().reset_index(drop=True)
                got = fit.conversions(each).assign(level=level)
                got = got[good_enough(got)]
                _refuse_lost_codes(fit, got)
                got = want.merge(got, how='left', on=list(want)).set_axis(rows.index)
                out = got if out is None else out.where(out.level.notna(), got)
        return out


def _refuse_lost_codes(fit, answers: pd.DataFrame) -> None:
    """Refuse answers that may rest on purchases whose input label is lost (GH #2782).

    They may where they are for the round of :data:`CODES_JUDGED`, or share a component with another
    round.  Then every purchase of that round behind the fit must be by a household whose labels the
    table being built shows to be sound: one that is not in the table proves nothing.
    """
    home, judged = CODES_JUDGED
    ours = answers[answers.country.eq(home)]
    periods = [ours[c] for c in ('factor_periods', 'native_periods') if c in ours]
    if not (ours.t.eq(judged).any() or any(set(p) - {t} for s in periods for p, t in zip(s, ours.t))):
        return
    why = 'carries no reports, so nothing says which purchases it used'
    for r in fit.manifest['reports']:
        rows = fit.measurements(r['table'], role=r['role']).evaluation.reset_index()
        used = rows.country.eq(home) & rows.t.eq(judged) & ~rows.evaluation.isin(['held_out', 'external'])
        lost = set(rows.i[used]) - _SOUND.get()
        if lost:
            why = f'used purchases of {len(lost)} households that these rows do not show to have a sound label'
            break
    else:
        if fit.manifest['reports']:
            return
    raise CropExpendituresError(
        f"{TABLE}: {home} {judged}: the fit {fit.fit_id[:12]} {why}.  Fit it on the 'complete' lines of view='purchases', "
        f"which leave out {CODE_FLAG}, and give the whole round of plot_inputs")


class FittedPrices(_Fits):
    """The price step from fits: the fit's price for one recorded unit.

    A cell answers from three reports on, as many as the local medians ask of households.  The fit
    counts reports, the asking household's own among them, so ``Price_households`` stays missing.
    """

    def __call__(self, rows: pd.DataFrame, evidence: pd.DataFrame) -> pd.DataFrame:
        got = self.ask(rows, lambda k: k.native_price.notna() & k.native_n.ge(OTHERS))
        price = pd.to_numeric(got.native_price, errors='coerce').to_numpy(dtype=float, na_value=np.nan)
        return pd.DataFrame({'Price': price, 'Price_source': np.where(np.isnan(price), '', FITTED),
                             'Price_level': got.level.astype(object).where(got.level.notna(), ''),
                             'Price_households': 0}, index=rows.index)


class FittedSizes(_Fits):
    """The size step with fits: a stated size stays; any other unit has the size the fit implies.

    Refused below ten purchases in the unit or ten in the anchor unit.  Ten is a choice, not a
    finding: with fewer, a cart of manure came out at 60 kg on one anchor, and a cart of urea at 1.5
    kg on seven purchases.
    """

    def __call__(self, rows: pd.DataFrame, evidence: pd.DataFrame | None = None) -> pd.DataFrame:
        out = stated_sizes(rows)
        ask = rows[out['size'].isna() & _usable(rows.u, self.country)]
        if len(ask):
            got = self.ask(ask, lambda k: (k.price_equivalent.notna() & k.factor_n.ge(FIT_FLOOR)
                                           & k.factor_anchor_n.fillna(0).ge(FIT_FLOOR)))
            hit = got[got.level.notna()]
            out.loc[hit.index, 'size'] = hit.price_equivalent.astype(float)
            out.loc[hit.index, 'dimension'], out.loc[hit.index, 'size_source'] = hit.unit.astype(object), FITTED
        return out


def read_metrology(metrology: Any) -> dict[str, list]:
    """``metrology=`` as ``{'prices': fits, 'sizes': fits}``; a bare fit or list gives prices."""
    from .metrology import Metrology
    if metrology is None:
        return {}
    given = metrology if isinstance(metrology, Mapping) else {'prices': metrology}
    out = {k: [f] if isinstance(f, Metrology) else list(f) if isinstance(f, (list, tuple)) else [] for k, f in given.items()}
    if not out or set(out) - set(KINDS) or not all(f and all(isinstance(x, Metrology) for x in f) for f in out.values()):
        raise CropExpendituresError(
            f"{TABLE}() metrology= takes a Metrology fit, a list of fits with the narrowest place first, or "
            "{'prices': ..., 'sizes': ...} to say which step they replace")
    return out


def _check_fit_purchases(country: str, rules: Rules, *steps: Callable) -> None:
    """A gram report can affect even a fitted kilogram price through the shared price per kg."""
    fits = {f.fit_id: f for step in steps if isinstance(step, _Fits) for f, _ in step.fits}
    if not (fits and rules.own_only):
        return
    cells = fit_targets(pd.DataFrame(rules.own_only), country, 'country')
    columns = ['period', 'stage', 'good', 'form', 'native_unit']
    excluded = pd.MultiIndex.from_frame(cells.rename(columns={'u': 'native_unit'})[columns])
    filters = dict(countries=[country], waves=cells.t.unique().tolist())

    def check(fit, rows):
        if pd.MultiIndex.from_frame(rows[columns]).isin(excluded).any():
            raise CropExpendituresError(
                f"{TABLE}() metrology=: fit {fit.fit_id[:12]} includes purchases restricted to their own "
                f"households in {country}. Refit without the own_only purchases in {TABLE}.yml")

    for fit in fits.values():
        # Reports are optional and may be incomplete. A positive native count
        # independently shows that purchases in this unit supported the fit.
        rows = fit.conversions(**filters)
        check(fit, rows[rows.native_n.gt(0)].rename(columns={'u': 'native_unit'}))
        for r in fit.manifest['reports']:
            rows = fit.measurements(r['table'], role=r['role'], **filters)
            check(fit, rows[~rows.evaluation.isin(['held_out', 'external'])])


def _refuse_trained(fits: Mapping[str, list], country: str, held_out: frozenset) -> None:
    """Refuse a fit that used a withheld household: ``holdout=`` cannot take it out again."""
    for fit in {f.fit_id: f for group in fits.values() for f in group}.values():
        reports = fit.manifest['reports']
        if not reports:
            raise CropExpendituresError(f"{TABLE}() holdout=: the fit {fit.fit_id[:12]} carries no reports, so nothing "
                                        "says whether it used the withheld households")
        for r in reports:
            rows = fit.measurements(r['table'], role=r['role']).evaluation.reset_index()
            used = rows.country.eq(country) & rows.i.isin(held_out) & ~rows.evaluation.isin(['held_out', 'external'])
            if used.any():
                raise CropExpendituresError(
                    f"{TABLE}() holdout=: the fit {fit.fit_id[:12]} was made with purchases of {rows.i[used].nunique()} "
                    "of the withheld households; fit it again without them")


# ---------------------------------------------------------------------------
# from served frames to a served frame
# ---------------------------------------------------------------------------

def _record(x: pd.DataFrame, flat: pd.DataFrame, rules: Rules) -> dict[str, Any]:
    """Counts per round, for ``attrs``.  Plain numbers and strings, so a parquet can carry them."""
    out: dict[str, Any] = {}
    key = ['t', 'i', 'input']
    plot_use = flat[~flat.farm & flat.used.gt(0) & ~flat.t.isin(rules.use_from_plots)].drop_duplicates(key)
    totals = pd.MultiIndex.from_frame(flat[flat.farm & (flat.used.gt(0) | flat.bought.gt(0) | flat.paid.gt(0))][key])
    alone = plot_use[~pd.MultiIndex.from_frame(plot_use[key]).isin(totals)].groupby('t').size()
    unsaid = flat[(flat.farm != flat.t.isin(rules.use_from_plots)) & flat.applied & flat.used.isna()].groupby('t').size()
    for t, d in x.groupby('t'):
        notes = {}
        for n in NOTES:
            hit = d.Price_note.str.split(NOTE_SEP, regex=False).map(lambda s, n=n: n in s)
            if hit.any():
                notes[n] = {'rows': int(hit.sum()), 'Value': float(d.Value[hit].sum())}
        used = d[d.Quantity.gt(0)]
        out[str(t)] = {
            'rows': len(d), 'used': len(used), 'valued': int(d.Value.notna().sum()),
            'Value': float(d.Value.sum()), 'Expenditure': float(d.Expenditure.sum()),
            'price_source': {k: int(v) for k, v in used.Price_source[used.Value.notna()].value_counts().items()},
            'price_level': {k: int(v) for k, v in used.Price_level[used.Price_level.ne('')].value_counts().items()},
            'notes': notes, 'inputs_on_plots_only': int(alone.get(t, 0)), 'use_without_quantity': int(unsaid.get(t, 0))}
    return {'waves': out}


def _blank_to_na(s: pd.Series) -> pd.Series:
    return s.astype(object).where(s.ne(''), pd.NA).astype('string')


def _with_iu(x: pd.DataFrame, out: pd.DataFrame) -> pd.DataFrame:
    """``Quantity`` in kg or L in ``food_acquired``'s five columns; a unit with no size stays missing."""
    from ._food_iu import IU_COLUMNS
    known = (x.Quantity.notna() & x['size'].notna()).to_numpy()
    stated = known & x.size_source.eq('stated').to_numpy()
    columns = (np.where(known, x.Quantity * x['size'], np.nan), pd.array(np.where(known, x.dimension, None), dtype='string'),
               np.where(stated, 0., np.nan),
               pd.array(np.select([stated, known], ['exact', 'price_equivalent'], 'unsupported'), dtype='string'),
               pd.array(np.select([stated, known], ['metric', 'metrology'], 'none'), dtype='string'))
    return out.assign(**dict(zip(IU_COLUMNS, columns)))


def _unpriced(flat: pd.DataFrame, lines: pd.DataFrame, note: str, rules: Rules) -> pd.DataFrame:
    """Household rows with what was recorded, the sizes their units state, and *note* for a price."""
    x = _households(flat, lines, rules)
    x[['size', 'dimension', 'size_source']] = stated_sizes(x)
    return x.assign(Price=np.nan, Value=np.nan, Price_source='', Price_level='',
                    Price_households=0, Price_note=note, step_price=False)


def build(plot_inputs: pd.DataFrame, crop_production: pd.DataFrame | None, geo: pd.DataFrame | None, country: str, *,
          view: str = 'households', units: str | None = None, rules: Rules | None = None,
          held_out: Iterable[str] = (), price_step: Callable = local_medians,
          size_step: Callable = stated_sizes) -> pd.DataFrame:
    """Either view, from the served ``plot_inputs`` and ``crop_production`` of one country.

    *geo* has ``Region`` and ``District`` on ``(t, v)``.  The purchases and sales of the households
    in *held_out* price nothing, their own rows included, and no other purchase or sale is judged by
    them; their rows are served all the same.

    A row whose input label is lost (:data:`CODE_FLAG`) keeps its quantities and payment, and no step
    sees it: its purchase is not a ``complete`` pair, and it gets no price.  A Metrology fit made with
    such a purchase is refused.  A step of the caller's own answers for the evidence it brings along.
    """
    rules, held = rules if rules is not None else rules_for(country), frozenset(held_out)
    flat = _flat(plot_inputs, geo, country, held)
    lines = _purchase_lines(flat, country)
    if view == 'purchases':
        x = lines.drop(columns='u').rename(columns={'bought_u': 'u', 'paid': 'Expenditure', 'bought': 'Quantity_purchased'})
        levels, columns = PURCHASE_LEVELS, ['Expenditure', 'Quantity_purchased', 'Region', 'District', 'pair', 'Derivation']
        record = {'waves': {str(t): {str(k): int(n) for k, n in g.value_counts().items()} for t, g in x.groupby('t').pair}}
    else:
        _check_fit_purchases(country, rules, price_step, size_step)
        clean, buys = flat[flat.code.eq('')], lines[lines.code.eq('')]
        x = [_unpriced(d, lines[lines.code.eq(note)], note, rules) for note, d in flat[flat.code.ne('')].groupby('code')]
        if len(clean) or not x:
            here = flat[flat.t.eq(CODES_JUDGED[1]) & (country == CODES_JUDGED[0])]
            token = _SOUND.set(frozenset(here.i) - frozenset(here.i[here.code.ne('')]))
            try:
                evidence = _evidence(buys[~buys.i.isin(held)], rules, size_step)
                sales = _sale_lines(crop_production, geo, country, size_step, held)
                x.insert(0, household_table(clean, buys, evidence, sales, held, country, rules,
                                            price_step=price_step, size_step=size_step))
            finally:
                _SOUND.reset(token)
        x = pd.concat(x, ignore_index=True) if len(x) > 1 else x[0]
        levels, columns = HOUSEHOLD_LEVELS, ['Expenditure', 'Quantity_purchased', 'Quantity', 'Price', 'Value', 'Price_source',
                                             'Price_level', 'Price_households', 'Price_note', 'Derivation']
        x['Price_households'] = x.Price_households.astype('Int64').where(x.Price_households.gt(0))
        record = _record(x, flat, rules)
        if price_step is not local_medians:
            for t, n in x.step_price.groupby(x.t).sum().items():
                record['waves'][str(t)]['fit_prices'] = int(n)
    out = x[columns].set_axis(pd.MultiIndex.from_frame(x[levels]))
    for c in out.columns.intersection(['Region', 'District', 'pair', 'Price_source', 'Price_level', 'Price_note', 'Derivation']):
        out[c] = _blank_to_na(out[c])
    if view != 'purchases' and flat.code.ne('').any() and not out.index.is_unique:
        raise CropExpendituresError("Inconsistent input code flags on the same household input")
    if units == 'iu':
        out = _with_iu(x, out)
    out = out.sort_index()
    out.attrs[ATTRS_KEY] = {country: record}
    return out


# ---------------------------------------------------------------------------
# the public call
# ---------------------------------------------------------------------------

def check_request(*, view: Any, labels: Any, units: Any, metrology: Any, holdout: Any, allow_inferred: Any = True) -> str:
    """Refuse, before anything is read, what this table cannot do; returns the view."""
    view = VIEWS[0] if view is None else view
    if view not in VIEWS:
        raise CropExpendituresError(f"{TABLE}() view= must be one of {list(VIEWS)}; got {view!r}")
    if labels not in (None, 'Preferred', 'Preferred Label'):
        raise TypeError(f"{TABLE}() serves the crops as plot_inputs labels them and does not accept labels=")
    if units not in (None, 'iu'):
        raise CropExpendituresError(f"{TABLE}() units= must be 'iu' or left out; got {units!r}")
    if view == 'purchases' and not (units is None and metrology is None and holdout is None):
        raise TypeError(f"{TABLE}(view='purchases') serves purchases as recorded; units=, metrology= and holdout= "
                        "belong to the household table")
    if allow_inferred is not True:
        raise TypeError(f"{TABLE}() does not accept allow_inferred=: units='iu' converts by the sizes the labels state, and "
                        "by a fit only where metrology={'sizes': fit} asks for it")
    read_metrology(metrology)
    return view


def serve(country: Any, *, waves=None, view: str = 'households', units=None, metrology=None, holdout=None,
          market=None, currency=None, numeraire=None) -> pd.DataFrame:
    """``Country(c).crop_expenditures(...)``; every argument already checked."""
    fits, held = read_metrology(metrology), holdout.of(country.name) if holdout is not None else frozenset()
    if fits and held:
        _refuse_trained(fits, country.name, held)
    plots = country.plot_inputs(waves=waves)
    geo = country.cluster_features(waves=waves)
    crops = country.crop_production(waves=waves) if view == 'households' and 'crop_production' in country.data_scheme else None
    if held:
        _warn_not_matched(held, plots, country.name)
    out = build(plots, crops, geo, country.name, view=view, units=units, held_out=held,
                price_step=FittedPrices(fits['prices'], country.name) if 'prices' in fits else local_medians,
                size_step=FittedSizes(fits['sizes'], country.name) if 'sizes' in fits else stated_sizes)
    record = out.attrs[ATTRS_KEY]
    if held:
        record[country.name]['holdout'] = {'households': len(held), 'found': len(held & set(plots.index.unique('i')))}
    if 'prices' in fits:
        _warn_prices_nothing(record[country.name]['waves'], country.name)
    if fits:
        record[country.name]['metrology'] = {k: [f.fit_id for f in v] for k, v in fits.items()}
    # The ids of plot_inputs are final; without the flag they would be walked a second time.
    out.attrs.update({k: plots.attrs[k] for k in ('id_converted', 'missing_codes') if k in plots.attrs})
    out = country._finalize_result(out, country._materialization_entry(TABLE), TABLE, currency=currency)
    if view == 'households':
        _state_derivations(out, country.name)
    if market is not None and len(out):
        out = country._add_market_index(out, column=market, table=TABLE)
    if numeraire is not None and len(out):
        from .conversion import _conversion_table, convert
        with _conversion_table(TABLE):
            out = convert(out, to=numeraire, country=country.name)
    out.attrs[ATTRS_KEY] = record
    return out


def _warn_not_matched(held: frozenset, plots: pd.DataFrame, country: str) -> None:
    import warnings
    from .crop_valuation import HoldoutNotMatchedWarning
    missing = len(held - set(plots.index.unique('i')))
    if missing:
        warnings.warn(f"{country}/{TABLE}: {missing} of the {len(held)} households in holdout= have no plot_inputs row in "
                      "the waves read, so nothing of theirs was withheld", HoldoutNotMatchedWarning, stacklevel=6)


def _warn_prices_nothing(waves: Mapping[str, Any], country: str) -> None:
    """:class:`FitPricesNothingWarning`, from the counts per round; a round without payments says nothing of a fit.

    ``fit_prices`` counts the rows the fit has a price for, whether or not a rule then lets it stand.
    """
    import warnings
    lost = {t: w['notes'][NO_FIT]['rows'] for t, w in waves.items()
            if NO_FIT in w['notes'] and not w['fit_prices'] and w['Expenditure'] > 0}
    if lost:
        warnings.warn(f"{country}/{TABLE}: the fit in metrology= prices nothing in {', '.join(lost)}; uses left without a "
                      f"value there: {sum(lost.values()):,} ({NO_FIT!r}).  It must be made from this country's purchases of "
                      "the round, with the names that crop_expenditures.fit_targets writes",
                      FitPricesNothingWarning, stacklevel=6)


def derivation_counts(df: pd.DataFrame, country: str) -> dict[str, int]:
    """``{registry key: rows of df it speaks for}``, from the served columns."""
    source, note = (df[c].astype(object).fillna('') for c in ('Price_source', 'Price_note'))
    counts: dict[str, int] = {}
    for name, n in source.value_counts().items():
        for key in DERIVATION_KEYS.get(name, ()):
            counts[key] = counts.get(key, 0) + int(n)
    counts['::crop_expenditures::no-value'] = int((df.Quantity.notna() & df.Value.isna()).sum())
    counts['::crop_expenditures::plots-disagree'] = int(note.str.contains('plots disagree').sum())
    counts['::crop_expenditures::price-unlike-other-rounds'] = int(note.str.contains(ROUNDS).sum())
    rules, at = rules_for(country), {k: df.index.get_level_values(k) for k in ('t', 'input', 'u')}
    dear = note.str.contains(FERTILIZER_PRICE).to_numpy()
    # A round can have an entry per unit under one key: each cell of round and input counts once.
    for key, t, name in {(r['derivation'], str(r['t']), r['input']) for r in rules.priced_as_fertilizer}:
        counts[key] = counts.get(key, 0) + int((dear & (at['t'] == t) & (at['input'] == name)).sum())
    if rules.own_only:
        uses = df.index[df.Quantity.notna()].to_frame(index=False)
        for r in rules.own_only:
            key = r['derivation']
            counts[key] = counts.get(key, 0) + int((_in_cell(uses, r) & uses.u.eq(r['u'])).sum())
    for a in rules.units_alike:
        cell = (at['t'] == str(a['t'])) & (at['input'] == a['input']) & at['u'].isin([a['used'], a['bought']])
        counts[a['derivation']] = int((cell & source.ne('').to_numpy()).sum())
    for r in rules.payment_for_use:
        counts[r['derivation']] = counts.get(r['derivation'], 0) + int(((at['t'] == str(r['t'])) & source.eq(FOR_USE)).sum())
    return {k: n for k, n in counts.items() if n}


def _state_derivations(df: pd.DataFrame, country: str) -> None:
    """List in ``attrs['derivations']`` the entries behind this frame's prices, with their rows."""
    from .derivations import ATTRS_KEY as KEY
    from .derivations import records_for
    listed = records_for(country, TABLE)
    summary = {k: v for k, v in ((df.attrs.get(KEY) or {}).get(country) or {}).items() if k not in listed}
    for key, rows in derivation_counts(df, country).items():
        summary[key] = {'rows': rows, 'columns': list(listed[key].columns), 'in': TABLE}
    df.attrs[KEY] = {**(df.attrs.get(KEY) or {}), country: summary}


def purchase_inputs(wave=None, country=None) -> pd.DataFrame:
    """``inputs`` of the registry entries on purchases: the purchase view, which joins to the table."""
    return _served('crop_expenditures', wave, country, view='purchases')


def use_inputs(wave=None, country=None) -> pd.DataFrame:
    """``inputs`` of the entries on use, payment and plots: the served ``plot_inputs``."""
    return _served('plot_inputs', wave, country)


def sale_inputs(wave=None, country=None) -> pd.DataFrame:
    """``inputs`` of the crop-sale entry: the served ``crop_production`` rows with a sale."""
    d = _served('crop_production', wave, country)
    return d[pd.to_numeric(d.Value_sold, errors='coerce').gt(0)]


def _served(table: str, wave, country, **kw) -> pd.DataFrame:
    from .country import Country
    got = {c: getattr(Country(c), table)(waves=None if wave is None else [wave], **kw)
           for c in ([country] if country else countries())}
    out = got[country] if country else pd.concat(got, names=['country'])
    out.attrs['id_converted'] = True
    return out


def merge_attrs(frames: Iterable[Any]) -> dict[str, Any]:
    """The union of the per-country records, for ``feature._ATTRS_CARRIERS``."""
    out: dict[str, Any] = {}
    for f in frames:
        out.update((f if isinstance(f, Mapping) else getattr(f, 'attrs', {})).get(ATTRS_KEY) or {})
    return out
