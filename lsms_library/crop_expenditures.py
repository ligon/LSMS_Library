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
HARVEST_NOT_SEED = ('Coton', 'Cotton')
#: The same of vegetables and melons: proposed, see ``Switches.vegetable_sales``.
VEGETABLES = (r'Pastèque|Melon|Gombo|Tomate|Oignon|Piment|Poivron|Courge|Carotte|Chou|Salade'
              r'|Aubergine|Jaxatu|Oseille|Betterave')
#: A fitted size rests on at least this many purchases, and as many in the anchor unit.
FIT_FLOOR = 10

OWN, OWN_SIZE = 'own', 'own_stated_size'
FOR_USE = 'payment_for_use'
LOCAL, LOCAL_SIZE = 'local_median', 'local_median_stated_size'
SALES, SALES_SIZE = 'crop_sales', 'crop_sales_stated_size'
FITTED = 'fitted'
#: ``Price_source`` -> the registry entries behind it.
DERIVATION_KEYS = {
    OWN: ('::crop_expenditures::own-price',),
    OWN_SIZE: ('::crop_expenditures::own-price', '::crop_expenditures::price-through-size'),
    FOR_USE: ('::crop_expenditures::payment-for-use',),
    LOCAL: ('::crop_expenditures::local-median',),
    LOCAL_SIZE: ('::crop_expenditures::local-median', '::crop_expenditures::price-through-size'),
    SALES: ('::crop_expenditures::crop-sale-price',),
    SALES_SIZE: ('::crop_expenditures::crop-sale-price', '::crop_expenditures::price-through-size'),
    FITTED: ('::crop_expenditures::fitted-price',),
}

# Why a row has no value -----------------------------------------------------
NOT_USED = 'no use in this unit'
QUANTITY = 'quantity implausible'
HUNDRED = 'use over 100 times the usual'
NO_UNIT = 'unit names nothing'
MIXED = 'mixed category'
FEW_OTHERS = 'fewer than 3 other buyers'
SMALLER = 'price only in a smaller unit'
OTHER_UNITS = 'bought only in other units'
NOT_SEED = 'crop sale is not the seed'
NOBODY = 'nobody bought it'
NO_FIT = 'no price in the fit'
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
NOTES = (NOT_USED, QUANTITY, HUNDRED, NO_UNIT, MIXED, FEW_OTHERS, SMALLER, OTHER_UNITS, NOT_SEED,
         NOBODY, NO_FIT, REPLACED, TOO_HIGH, UNCHECKED, PART, FEW_BUYERS, DOUBTFUL, PLOTS_PAID,
         PLOTS_HIGH, PLOTS_LOW, ROUNDS)
NOTE_SEP = '; '

#: Which corrected payments may price OTHER households.  Every key a country registers on the
#: payment or the quantity bought in ``plot_inputs`` must be here (a test compares); a key that is
#: not prices nobody else.  ``own``: corrected from the household's own answers, or a change of
#: label, so still its own evidence.  ``not-a-payment``: the key speaks of the quantity used.
PAYMENT_CLASSES = {
    'Mali::plot_inputs::tonne-code-reunited': 'own',
    'Mali::plot_inputs::tonne-code-withheld': 'own',
    'Mali::plot_inputs::organic-total-98-unknown': 'not-a-payment',
    'Niger::plot_inputs::organic-total-98-unknown': 'not-a-payment',
}
PRICING_CLASSES = ('own', 'not-a-payment')


class CropExpendituresError(ValueError):
    """An argument of ``crop_expenditures()`` that cannot be honoured."""


@dataclass(frozen=True)
class Switches:
    """Rules proposed to the maintainer and not approved, all off (GH #2395).

    Module-level on purpose, not arguments of the public call: each goes away when it is ruled on.
    """

    #: Rows noted ``unit doubtful`` have no value.
    blank_doubtful: bool = False
    #: A crop sale more than ten times off its country median prices nobody.
    screen_sales: bool = False
    #: Sales of vegetables and melons price their seed.  Off means they stop.
    vegetable_sales: bool = True
    #: Rows noted ``plots disagree, total too high`` have no value.
    blank_plots_high: bool = False
    #: Rows priced from a cell marked ``proposed_blank`` in the country's rules have no value.
    blank_unlike_rounds: bool = False


SWITCHES = Switches()


# ---------------------------------------------------------------------------
# what a country says about its rounds
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Rules:
    """``countries/{C}/_/crop_expenditures.yml``, read once."""

    #: Rounds whose use is asked per plot; elsewhere the ``Farm-level`` row is the total.
    use_from_plots: tuple = ()
    #: Rounds, input: the payment on a plot line is for the quantity used on that line.
    payment_for_use: tuple = ()
    #: ``{t, input, used, bought[, note]}``: two labels of one form code that price each other.
    units_alike: tuple = ()
    #: ``{input, j, scores: {t: {priced, error, others}}}``: categories that pool products.
    mixed: tuple = ()
    #: ``{t, input, j, grade, u | per, median, purchases, others[, proposed_blank]}``.
    unlike_rounds: tuple = ()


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


def _flat(plot_inputs: pd.DataFrame, geo: pd.DataFrame | None) -> pd.DataFrame:
    """One line per served row, as text and floats, with its place."""
    from .quantity_audit import implausible_purchases, implausible_quantities
    d = plot_inputs.reset_index()
    flat = pd.DataFrame({k: _labels(d, k) for k in ('t', 'v', 'i', 'plot_id', 'input')})
    flat['j'] = _labels(d, 'crop' if 'crop' in d else 'j', ANY_CROP)
    flat['u'], flat['bought_u'] = _labels(d, 'u', UNKNOWN_UNIT), _labels(d, 'Unit_purchased', UNKNOWN_UNIT)
    improved = {'True': 'improved', 'False': 'not improved'}
    flat['grade'] = _labels(d, 'Improved').map(improved).fillna(AS_REPORTED)
    flat['used'], flat['bought'] = _numbers(d, 'Quantity'), _numbers(d, 'Quantity_purchased')
    flat['paid'] = _numbers(d, 'Value_purchased')
    flat['Derivation'] = _labels(d, 'Derivation')
    flat['purchased'], flat['applied'] = _labels(d, 'Purchased').eq('True'), _labels(d, 'Applied').eq('True')
    flat['farm'] = flat.plot_id.eq(FARM)
    flat['used_bad'] = np.asarray(implausible_quantities(plot_inputs, 'Quantity', table='plot_inputs'), dtype=bool)
    flat['bought_bad'] = np.asarray(implausible_purchases(plot_inputs), dtype=bool)
    return _placed(flat, geo)


def _placed(rows: pd.DataFrame, geo: pd.DataFrame | None) -> pd.DataFrame:
    """Join Region and District on ``(t, v)``; a District is keyed with its Region."""
    place = pd.DataFrame(columns=['t', 'v', 'Region', 'District'], dtype=object)
    if geo is not None and len(geo):
        g = geo.reset_index()
        place = pd.DataFrame({k: _labels(g, k) for k in place}).drop_duplicates(['t', 'v'])
    out = rows.merge(place, on=['t', 'v'], how='left')
    out[['Region', 'District']] = out[['Region', 'District']].fillna('')
    known = out.District.ne('') & out.Region.ne('')
    return out.assign(_district=np.where(known, out.Region + '|' + out.District, ''), country='all')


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


def _households(flat: pd.DataFrame, lines: pd.DataFrame, rules: Rules) -> pd.DataFrame:
    """Use and purchase on one grain.  A purchase in another unit than the use is its own row."""
    by_plot = flat.t.isin(rules.use_from_plots)
    use = _added(flat[(flat.farm != by_plot) & flat.used.gt(0)], HOUSEHOLD_LEVELS,
                 Quantity=('used', 'sum'), used_bad=('used_bad', 'any'))
    p = lines[lines.bought.gt(0) | lines.paid.gt(0)].drop(columns='u').rename(columns={'bought_u': 'u'})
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
    (``unit``: the recorded unit, or the one it is priced with), ``size`` and ``dimension``;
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
    # A payment too high, a mixed category or an unclassified correction prices its own household only;
    # a payment too low also its own cluster, where whole clusters can share a unit.
    e['own_only'] = high | _mixed_rows(e, rules) | ~_payment_may_price(e.Derivation)
    e['own_cluster_only'], e['too_low'] = low, low
    return e


def _priced_as(rows: pd.DataFrame, rules: Rules, side: str) -> pd.Series:
    """The unit a row is priced in: its own, or the declared twin of its label."""
    unit = rows.u
    for a in rules.units_alike:
        hit = rows.t.eq(str(a['t'])) & rows.input.eq(a['input']) & rows.u.eq(a[side])
        unit = unit.mask(hit, a['used'])
    return unit


def _sale_lines(crop_production: pd.DataFrame | None, geo, country: str, size_step: Callable,
                switches: Switches) -> pd.DataFrame:
    """Household crop sales as evidence for seed, ``kg`` being the survey's own kilograms of a sale."""
    if crop_production is None or not len(crop_production):
        crop_production = pd.DataFrame(columns=['t', 'v', 'i', 'crop', 'Unit_sold', 'Quantity_sold', 'Value_sold'])
    c = crop_production.reset_index()
    s = pd.DataFrame({k: _labels(c, k) for k in ('t', 'v', 'i')})
    s['j'], s['u'] = _labels(c, 'crop' if 'crop' in c else 'j'), _labels(c, 'Unit_sold', UNKNOWN_UNIT)
    s['q'], s['paid'], kg = _numbers(c, 'Quantity_sold'), _numbers(c, 'Value_sold'), _numbers(c, 'Quantity_sold_kg')
    s['kg'] = kg.where(kg.gt(0), s.q * _numbers(c, 'KgFactor_sold'))
    s = s[s.paid.gt(0) & (s.q.gt(0) | s.kg.gt(0)) & _usable(s.u, country) & ~s.j.isin(HARVEST_NOT_SEED)]
    if not switches.vegetable_sales:
        s = s[~s.j.str.contains(VEGETABLES, regex=True)]
    s = _placed(s.assign(input=SEED, grade=AS_REPORTED, own_cluster_only=False), geo).reset_index(drop=True)
    s['unit'] = s.u
    s[['size', 'dimension', 'size_source']] = size_step(s, s)
    if switches.screen_sales and len(s):
        # A sale off its country median, per container or per kilogram, prices nothing in any form.
        off = np.zeros(len(s), dtype=bool)
        sized = s['size'].notna()
        for rows, q, unit in ((s.q.gt(0), s.q * s['size'].fillna(1.), s.dimension.where(sized, s.u)),
                              (s.kg.gt(0) & ~sized, s.kg, pd.Series('kg', index=s.index))):
            low, high = _far_from_country(s[rows].assign(q=q[rows], unit=unit[rows]), ['t', 'j', 'unit'])
            off[np.flatnonzero(rows)] |= low | high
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
    ruled = pd.Series(False, index=flat.index)
    for r in rules.payment_for_use:
        ruled |= flat.t.eq(str(r['t'])) & flat.input.eq(r['input'])
    line = flat[ruled & ~flat.farm & flat.used.gt(0) & flat.paid.gt(0) & _payment_may_price(flat.Derivation)]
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


def _unlike_rounds(rows: pd.DataFrame, rules: Rules, proposed: bool = False) -> np.ndarray:
    """Rows priced by other households in a cell listed as unlike the country's other rounds.

    A cell names the unit bought (``u``), or ``per: kg`` / ``per: L`` for prices taken through a size.
    """
    out = np.zeros(len(rows), dtype=bool)
    for c in rules.unlike_rounds:
        if proposed and not c.get('proposed_blank'):
            continue
        cell = rows.t.eq(str(c['t'])) & rows.input.eq(c['input']) & rows.j.eq(c['j']) & rows.grade.eq(c['grade'])
        cell &= (rows.dimension.eq(c['per']) & rows.Price_source.eq(LOCAL_SIZE) if 'per' in c
                 else rows.unit.eq(c['u']) & rows.Price_source.isin([LOCAL, FITTED]))
        out |= cell.to_numpy()
    return out


def household_table(flat: pd.DataFrame, lines: pd.DataFrame, evidence: pd.DataFrame, sales: pd.DataFrame,
                    country: str, rules: Rules, *, price_step: Callable = local_medians,
                    size_step: Callable = stated_sizes, switches: Switches = SWITCHES) -> pd.DataFrame:
    """The household rows with a price, a value and the notes; flat, every rule of the module applied."""
    x = _households(flat, lines, rules)
    place = flat.drop_duplicates(['t', 'v'])[['t', 'v', 'Region', 'District', '_district', 'country']]
    x = x.merge(place, on=['t', 'v'], how='left')
    x['unit'] = _priced_as(x, rules, 'used')
    # A purchase recorded under the twin label is priced in the same unit.
    x['unit'] = x.unit.where(x.unit.ne(x.u), _priced_as(x, rules, 'bought'))
    x[['size', 'dimension', 'size_source']] = size_step(x, evidence)

    named, used = _usable(x.u, country), x.Quantity.gt(0).to_numpy()
    seed, mixed = x.input.eq(SEED).to_numpy(), _mixed_rows(x, rules)
    others = evidence[~evidence.own_only]
    own, local = _own_prices(x, evidence), price_step(x, others)
    sold = _sale_prices(x, sales)
    sold.loc[~seed | mixed, 'Price'] = np.nan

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
    got.loc[~named, ['Price', 'Price_source']] = [np.nan, '']

    paid, covers = _payments_for_use(flat, x, rules)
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

    no_value = note[QUANTITY] | note[HUNDRED]
    no_value |= note[DOUBTFUL] & switches.blank_doubtful
    no_value |= note[PLOTS_HIGH] & switches.blank_plots_high
    no_value |= _unlike_rounds(x, rules, proposed=True) & switches.blank_unlike_rounds
    x.loc[no_value, ['Price', 'Value', 'Price_source', 'Price_level', 'Price_households']] = [np.nan, np.nan, '', '', 0]
    for n in (REPLACED, TOO_HIGH, UNCHECKED, PART, FEW_BUYERS):
        note[n] &= x.Price.notna().to_numpy()

    note[NOT_USED] = ~used
    why = used & x.Price.isna().to_numpy() & ~no_value
    for n, hit in _reasons(x, evidence, named, mixed, seed, fitted=price_step is not local_medians):
        note[n] = why & hit
        why &= ~hit
    text = np.full(len(x), '', dtype=object)
    for n in NOTES:
        hit = note[n]
        text[hit] = [f'{old}{NOTE_SEP}{n}' if old else n for old in text[hit]]
    return x.assign(Price_note=text, plot_times=times)


def _reasons(x, evidence, named, mixed, seed, fitted):
    """Why a used row has no price: the first that holds."""
    def seen(by, e=evidence):
        return pd.MultiIndex.from_frame(x[by]).isin(pd.MultiIndex.from_frame(e[by].drop_duplicates()))
    good = ['t', *GOOD]
    smaller = np.zeros(len(x), dtype=bool)
    band, given = _band(x['size']), evidence[evidence.dimension.ne('')]
    for b in range(1, len(BANDS) + 1):
        smaller |= (band == b) & seen([*good, 'dimension'], given[_band(given['size']) < b])
    return ((NO_UNIT, ~named), (MIXED, mixed), (NO_FIT, np.full(len(x), fitted)), (FEW_OTHERS, seen([*good, 'unit'])),
            (SMALLER, smaller), (OTHER_UNITS, seen(good)), (NOT_SEED, seed & x.j.isin(HARVEST_NOT_SEED).to_numpy()),
            (NOBODY, np.ones(len(x), dtype=bool)))


# ---------------------------------------------------------------------------
# from served frames to a served frame
# ---------------------------------------------------------------------------

def _record(x: pd.DataFrame, flat: pd.DataFrame, rules: Rules, switches: Switches) -> dict[str, Any]:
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
    return {'waves': out, 'proposals': {f.name: getattr(switches, f.name) for f in fields(Switches)}}


def _blank_to_na(s: pd.Series) -> pd.Series:
    return s.astype(object).where(s.ne(''), pd.NA).astype('string')


def build(plot_inputs: pd.DataFrame, crop_production: pd.DataFrame | None, geo: pd.DataFrame | None, country: str, *,
          view: str = 'households', rules: Rules | None = None, held_out: Iterable[str] = (),
          price_step: Callable = local_medians, size_step: Callable = stated_sizes,
          switches: Switches | None = None) -> pd.DataFrame:
    """Either view, from the served ``plot_inputs`` and ``crop_production`` of one country.

    *geo* has ``Region`` and ``District`` on ``(t, v)``.  The purchases and sales of the households
    in *held_out* price nothing, their own rows included; their rows are served all the same.
    """
    rules, switches = rules if rules is not None else rules_for(country), switches or SWITCHES
    flat = _flat(plot_inputs, geo)
    lines = _purchase_lines(flat, country)
    if view == 'purchases':
        p = lines.drop(columns='u').rename(columns={'bought_u': 'u', 'paid': 'Expenditure', 'bought': 'Quantity_purchased'})
        out = p.set_index(PURCHASE_LEVELS)[['Expenditure', 'Quantity_purchased', 'Region', 'District', 'pair', 'Derivation']]
        for c in ('Region', 'District', 'pair', 'Derivation'):
            out[c] = _blank_to_na(out[c])
        record = {'waves': {str(t): {str(k): int(n) for k, n in g.value_counts().items()} for t, g in p.groupby('t').pair}}
    else:
        held = set(held_out)
        evidence = _evidence(lines[~lines.i.isin(held)], rules, size_step)
        sales = _sale_lines(crop_production, geo, country, size_step, switches)
        x = household_table(flat, lines, evidence, sales[~sales.i.isin(held)], country, rules, price_step=price_step,
                            size_step=size_step, switches=switches)
        record = _record(x, flat, rules, switches)
        out = x.set_index(HOUSEHOLD_LEVELS)[['Expenditure', 'Quantity_purchased', 'Quantity', 'Price', 'Value', 'Price_source',
                                             'Price_level', 'Price_households', 'Price_note', 'Derivation']]
        out['Price_households'] = out.Price_households.astype('Int64').where(out.Price_households.gt(0))
        for c in ('Price_source', 'Price_level', 'Price_note', 'Derivation'):
            out[c] = _blank_to_na(out[c])
    if out.Derivation.isna().all():
        out = out.drop(columns='Derivation')
    out = out.sort_index()
    out.attrs[ATTRS_KEY] = {country: record}
    return out


def merge_attrs(frames: Iterable[Any]) -> dict[str, Any]:
    """The union of the per-country records, for ``feature._ATTRS_CARRIERS``."""
    out: dict[str, Any] = {}
    for f in frames:
        out.update((f if isinstance(f, Mapping) else getattr(f, 'attrs', {})).get(ATTRS_KEY) or {})
    return out
