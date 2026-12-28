"""Malawi 2024–25 v01 crop ranks, omitted panel copies and rainy unit labels.

Keep write-ins and all respondent keys inside the measurements. Only counts
and public labels reach test assertions. No survey text is used to name a crop.
"""
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.countries.Malawi._ import malawi as mw
from lsms_library.local_tools import format_id, get_dataframe, id_walk
from lsms_library.paths import countries_root

pytestmark = pytest.mark.requires_s3
WAVE = '2024-25'
DATA = countries_root() / 'Malawi' / WAVE / 'Data'
PLOT = ['hhid', 'gardenid', 'plotid']
RANKS = list(mw._D20_SLOTS)
FIRST, SECOND = mw._D20_TEXTS


def _read(name):
    xs = DATA / 'Cross_Sectional' / f'{name}.dta'
    pn = DATA / 'Panel' / f'{name}_24.dta'
    return (get_dataframe(str(xs), convert_categoricals=False),
            get_dataframe(str(pn), convert_categoricals=False))


def _module(name, covers):
    xs, pn = _read(name)
    x_ids, p_ids, refresh = covers
    x = mw._crop_2024_select(xs, 'case_id', x_ids)
    p = mw._crop_2024_select(pn, 'y5_hhid', p_ids)
    shared = p['hhid'].isin(refresh)
    copy = p.loc[shared].copy()
    copy['hhid'] = copy['hhid'].map(refresh)
    return x, p.loc[~shared], copy


def _by_plot(frame):
    for field in ('gardenid', 'plotid'):
        frame[field] = frame[field].map(format_id)
    if frame[PLOT].isna().any(axis=None):
        raise AssertionError('Incomplete plot key')
    return frame.set_index(PLOT)


def _compare_copies(xs, pn, refresh):
    xs = xs.loc[xs.index.get_level_values('hhid').isin(refresh.values())]
    if not xs.index.is_unique or not pn.index.is_unique or not xs.index.isin(pn.index).all():
        raise AssertionError('Expected one IHPS copy per shared IHS6 plot')
    if not pn.index.isin(xs.index).all():
        raise AssertionError('Panel copy without an IHS6 plot')
    pn = pn.reindex(xs.index)

    # At the positions that hold code 49 in IHS6, the panel copy is blank.
    # Only IHS6 has code 49 in these ranks. The panel auxiliary is separate.
    is49 = xs[RANKS].eq(49)
    positions = is49.dot([1, 2, 3, 4, 5])
    aux = pn['ag_d20__49']
    different = xs[RANKS].mask(is49).compare(pn[RANKS])
    positive = positions.gt(0)
    a, b = xs[SECOND], pn[SECOND]
    normalized = mw._normalise_unit_text
    return (len(xs), int(is49.sum().sum()), len(different),
            int(aux.gt(0).sum()), int((positive & positions.eq(aux)).sum()),
            int(a.fillna('').ne(b.fillna('')).sum()),
            int(normalized(a).fillna('').ne(normalized(b).fillna('')).sum()))


def _compare_g(d, g):
    if not d.index.is_unique or g.reset_index().duplicated(PLOT + ['crop_code']).any():
        raise AssertionError('Repeated D plot or G plot and crop key')
    if not g.index.isin(d.index).all():
        raise AssertionError('G crop without a D plot')
    observed = g['crop_code']
    ranks = d[RANKS].reindex(g.index)
    count = ranks.eq(observed, axis=0).sum(axis=1)
    panel = 'ag_d20__49' in d
    expected = observed.ne(49).astype(int) if panel else 1
    if not count.eq(expected).all():
        raise AssertionError('Unexpected count of matching ranks on the same plot')

    first = mw._normalise_unit_text(d[FIRST]).notna()
    second = mw._normalise_unit_text(d[SECOND]).notna()
    if not (first == d.index.isin(g.index[observed.eq(48)])).all():
        raise AssertionError('First write-in presence differs from G48')
    if not (second == d.index.isin(g.index[observed.eq(49)])).all():
        raise AssertionError('Second write-in presence differs from G49')
    if panel:
        aux = d['ag_d20__49']
        if not aux.gt(0).eq(second).all() or not aux.isna().eq(~d.index.isin(g.index)).all():
            raise AssertionError('Unexpected panel auxiliary coverage')
        if not aux.loc[~second & aux.notna()].eq(0).all():
            raise AssertionError('Expected zero on other panel plots with G records')
    return len(d), len(g), int(first.sum()), int(second.sum()), int((first & second).sum())


def _served_counts(country, table, raw, prefix, module):
    harvest = module == 'G'
    if not harvest:
        raw = raw.loc[raw.ag_i02a.gt(0) | raw.ag_i03.gt(0)]
    plot = (raw.gardenid.map(format_id) + '_' + raw.plotid.map(format_id)
            if harvest else 'Farm-level')
    unit, label = ('ag_g13b', 'u') if harvest else ('ag_i02b', 'Unit_sold')
    codes, _ = mw._unit_codes(raw, unit, unit + '_oth')
    expected = codes.map({3: '90 kg Bag', 11: 'Basket (Dengu)', 13: 'Other (Specify)'})
    obs = 'reported:' + module + ':' + raw.crop_code.map(format_id)
    keys = ['i', 'plot_id', 'production_obs']
    left = pd.DataFrame(dict(t=WAVE, i=prefix + raw.hhid, plot_id=plot, production_obs=obs,
                             native=raw.crop_code, other=raw[unit].eq(13), expected=expected))
    left = id_walk(left.set_index(['t', 'i']), country.updated_ids, state='raw').reset_index()
    right = table.loc[table.production_obs.str.startswith(f'reported:{module}:', na=False)]
    rows = left.merge(right[keys + [label, 'crop', 'Derivation']], how='left', on=keys,
                      validate='one_to_one', indicator=True)
    if not rows['_merge'].eq('both').all():
        raise AssertionError('Missing served observation')
    names = {48: 'Other (Specify) 1', 49: 'Other (Specify) 2', 50: 'Cowpea (Khobwe)'}
    target = rows.loc[rows.native.isin(names)]
    if not target.crop.eq(target.native.map(names)).fillna(False).all():
        raise AssertionError('Expected the native crop label')
    key = mw.CROP_TEXT_KEYS['crop_production']
    if rows.Derivation.str.contains(key, regex=False, na=False).any():
        raise AssertionError('Unexpected crop-text derivation')
    units = rows.loc[rows.other]
    if not units[label].eq(units.expected).fillna(False).all():
        raise AssertionError('Unit label differs from the answer on the owned line')
    labels = ('90 kg Bag', 'Basket (Dengu)', 'Other (Specify)')
    return (len(rows), int(rows.native.eq(50).sum()),
            *(int(units[label].eq(x).sum()) for x in labels))


@pytest.fixture(scope='module')
def counts():
    covers = mw._crop_2024_covers(*_read('hh_mod_a_filt'))
    d = tuple(_by_plot(x.copy()) for x in _module('ag_mod_d', covers))
    g = _module('ag_mod_g', covers)
    i = _module('ag_mod_i', covers)
    country = Country('Malawi')
    rows = country.crop_production(waves=[WAVE]).reset_index()
    return dict(
        copies=_compare_copies(d[0], d[2], covers[2]),
        plots=[_compare_g(x, _by_plot(y.copy())) for x, y in zip(d, g)],
        rainy=[_served_counts(country, rows, raw, prefix, module)
               for module, halves in [('G', g), ('I', i)]
               for raw, prefix in zip(halves[:2], [mw.CS_24, ''])],
        n_rainy=int(rows.production_obs.str.startswith(('reported:G:', 'reported:I:')).sum()),
    )


def test_d20_ranks_on_the_shared_plots(counts):
    # Plots, code-49 ranks, other rank differences, positive auxiliaries,
    # matching positions, and differing second texts before/after normalization.
    assert counts['copies'] == (1306, 4, 0, 4, 4, 3, 1)


def test_d20_and_g_within_each_release(counts):
    # D plots, G lines, first text, second text, both texts.
    assert counts['plots'] == [(18783, 31745, 1034, 204, 160),  # IHS6
                                (2871, 4660, 120, 22, 7),      # retained IHPS
                                (1306, 2179, 57, 4, 2)]        # omitted copies


def test_rainy_labels_from_the_owning_interview(counts):
    # Rows, native code 50, then code-13 units served as bag, basket or Other.
    assert counts['rainy'] == [(31745, 1223, 22, 45, 354), (4660, 197, 4, 2, 83),
                               (7766, 157, 10, 2, 101), (1020, 52, 1, 0, 29)]
    assert counts['n_rainy'] == 36405 + 8786
