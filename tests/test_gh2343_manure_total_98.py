"""GH #2343 (maintainer ruling 2026-12-23): an organic total of 98 under corralling is unknown.

Every EHCVM-2 (2021-22) form prints, at the parcel question 16A.24, "[Inscrire 98 pour les
cas de parcage diect ou indirect ou le repondant ne peut determiner la quantite]", and
prints no such code at the household total 16B.03.  The ruling: a household
organic-fertilizer total ``s16bq03a`` of exactly 98 is served with ``Quantity`` NA where at
least one of the household's own ``s16aq24a`` is 98; the line and its unit stay, and the row
carries ``<country>::plot_inputs::organic-total-98-unknown``.  Togo's grappe 310 menage 2
(99 kg beside four coded plots) is blanked by name.  Every other 98 and 99 is served as
recorded.  One rule, ``lsms_library.ehcvm.derive_unknown_manure_total``, in Benin, Mali,
Niger, Senegal and Togo.

``TestRule`` and ``TestConfig`` read no survey file.  ``TestReleased`` (``requires_s3``)
runs the rule on the released files, ``TestServed`` (``requires_s3``) reads the served
2021-22 ``plot_inputs`` of each country.
"""
from __future__ import annotations

import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library import ehcvm
from lsms_library.derivations import COLUMN, records_for
from lsms_library.paths import countries_root

ROOT = countries_root()
WAVE = '2021-22'
FILES = {'Niger': 'ner2021', 'Senegal': 'sen2021', 'Togo': 'tgo2021', 'Benin': 'ben2021',
         'Mali': 'mli2021'}
#: Lines blanked by the rule (ruling item 1), and by name (item 2, Togo only).
RULE = {'Niger': 23, 'Senegal': 28, 'Togo': 7, 'Benin': 2, 'Mali': 3}
NAMED = {'Togo': [(310, 2, 1, 99.0)]}
#: Released s16bq03a values a country's script serves missing for another, documented reason.
#: Niger 2021-22's "don't know" 9999 (GH #865) migrated from script-side masking to
#: Niger/_/missing_codes.yml under GH #2219, so get_dataframe decodes it at read time.
SENTINELS: dict[str, tuple[float, ...]] = {}
KEY = '{}::plot_inputs::organic-total-98-unknown'


def _s16b(rows):
    """Applied s16b lines: (grappe, menage, s16bq01, s16bq03a)."""
    out = pd.DataFrame(rows, columns=['grappe', 'menage', 's16bq01', 's16bq03a'])
    out['s16bq02'] = 1
    return out


def _s16a(rows):
    return pd.DataFrame(rows, columns=['grappe', 'menage', 's16aq24a'])


class TestRule:

    def test_an_organic_98_beside_a_coded_plot_is_unknown(self):
        b = _s16b([(1, 1, 1, 98.0), (1, 2, 2, 98.0), (1, 3, 1, 98.0)])
        a = _s16a([(1, 1, 98.0), (1, 1, 40.0), (1, 2, 98.0), (1, 3, 12.0)])
        assert ehcvm.derive_unknown_manure_total(b, a).tolist() == [True, True, False]

    def test_a_household_98_whose_plots_add_to_98_is_a_total(self):
        # Burkina Faso 2018-19 grappe 489 menage 81: 20 + 32 + 46 = 98.  Without the plot
        # condition this line would be blanked.
        b = _s16b([(489, 81, 1, 98.0)])
        a = _s16a([(489, 81, 20.0), (489, 81, 32.0), (489, 81, 46.0)])
        assert not ehcvm.derive_unknown_manure_total(b, a).any()

    def test_only_organic_inputs(self):
        # NPK (5), seed (19), herbicide (8): a 98 beside a coded plot is served as recorded.
        b = _s16b([(2, 1, 5, 98.0), (2, 1, 19, 98.0), (2, 1, 8, 98.0), (2, 1, 1, 98.0)])
        a = _s16a([(2, 1, 98.0)])
        assert ehcvm.derive_unknown_manure_total(b, a).tolist() == [False, False, False, True]

    @pytest.mark.parametrize('total', [99.0, 97.0, 98.5, 980.0, 9998.0, 0.0])
    def test_only_the_value_98(self, total):
        b = _s16b([(3, 1, 1, total)])
        a = _s16a([(3, 1, 98.0)])
        assert not ehcvm.derive_unknown_manure_total(b, a).any()

    def test_only_the_households_own_plots(self):
        b = _s16b([(4, 1, 1, 98.0), (4, 2, 1, 98.0)])
        a = _s16a([(4, 2, 98.0), (5, 1, 98.0), (4, 1, None), (1, 4, 98.0)])
        assert ehcvm.derive_unknown_manure_total(b, a).tolist() == [False, True]

    def test_a_named_line_is_blanked_and_no_other(self):
        named = ehcvm.NamedUnknownTotal(310, 2, 1, 99.0, reason='ruling item 2')
        b = _s16b([(310, 2, 1, 99.0), (310, 3, 1, 99.0), (310, 2, 5, 99.0)])
        a = _s16a([(310, 2, 98.0), (310, 3, 98.0)])
        assert ehcvm.derive_unknown_manure_total(b, a).tolist() == [False, False, False]
        got = ehcvm.derive_unknown_manure_total(b, a, exceptions=(named,))
        assert got.tolist() == [True, False, False]

    @pytest.mark.parametrize('rows,match', [
        ([(310, 2, 1, 98.5)], 'was written for 99.0'),
        ([(310, 5, 1, 99.0)], 'names 0 lines'),
        ([(310, 2, 1, 99.0), (310, 2, 1, 99.0)], 'names 2 lines'),
    ])
    def test_a_named_line_the_release_does_not_hold_refuses(self, rows, match):
        named = ehcvm.NamedUnknownTotal(310, 2, 1, 99.0, reason='ruling item 2')
        with pytest.raises(ehcvm.UnknownManureTotalError, match=match):
            ehcvm.derive_unknown_manure_total(_s16b(rows), _s16a([]), exceptions=(named,))

    def test_a_named_line_the_rule_already_blanks_refuses(self):
        named = ehcvm.NamedUnknownTotal(1, 1, 1, 98.0, reason='redundant')
        with pytest.raises(ehcvm.UnknownManureTotalError, match='already served unknown'):
            ehcvm.derive_unknown_manure_total(_s16b([(1, 1, 1, 98.0)]), _s16a([(1, 1, 98.0)]),
                                              exceptions=(named,))

    def test_a_label_read_refuses(self):
        b = _s16b([(1, 1, 1, 98.0)])
        b['s16bq01'] = "Engrais organiques - déchets d'animaux"
        with pytest.raises(ehcvm.UnknownManureTotalError, match='numeric codes'):
            ehcvm.derive_unknown_manure_total(b, _s16a([(1, 1, 98.0)]))
        with pytest.raises(ehcvm.UnknownManureTotalError, match='lacks s16aq24a'):
            ehcvm.derive_unknown_manure_total(_s16b([]), pd.DataFrame({'grappe': [1]}))

    def test_integers_in_object_columns_and_an_empty_parcel_file(self):
        b = _s16b([(1, 1, 1, 98.0)]).astype(object)
        empty = pd.DataFrame(columns=['grappe', 'menage', 's16aq24a'])
        assert not ehcvm.derive_unknown_manure_total(b, empty).any()
        assert ehcvm.derive_unknown_manure_total(b, _s16a([(1, 1, 98)]).astype(object)).all()

    def test_the_stamp_blanks_the_quantity_only(self):
        frame = pd.DataFrame({
            'Quantity': pd.array([98.0, 98.0, 5.0], dtype='Float64'),
            'u': ['Charrette', 'Kg', 'Kg'],
            'Quantity_purchased': [98.0, None, 2.0],
            COLUMN: pd.array(['Mali::plot_inputs::tonne-code-withheld', pd.NA, pd.NA],
                             dtype='string'),
        }, index=pd.Index(['a', 'b', 'c'], name='i'))
        out = ehcvm.stamp_unknown_manure_total(frame, [True, False, False], 'Mali')
        assert out['Quantity'].isna().tolist() == [True, False, False]
        assert out['Quantity'].tolist()[1:] == [98.0, 5.0]
        pd.testing.assert_frame_equal(out.drop(columns=['Quantity', COLUMN]),
                                      frame.drop(columns=['Quantity', COLUMN]))
        assert out[COLUMN].tolist()[0] == ('Mali::plot_inputs::organic-total-98-unknown+'
                                           'Mali::plot_inputs::tonne-code-withheld')
        assert out[COLUMN].isna().tolist() == [False, True, True]
        assert frame['Quantity'].tolist()[0] == 98.0      # the input is not modified
        bare = ehcvm.stamp_unknown_manure_total(frame.drop(columns=[COLUMN]), [False, True, False],
                                                'Togo')
        assert bare[COLUMN].tolist()[1] == KEY.format('Togo')
        assert str(bare[COLUMN].dtype) == 'string'
        with pytest.raises(ehcvm.UnknownManureTotalError, match='one value per row'):
            ehcvm.stamp_unknown_manure_total(frame, [True], 'Mali')

    def test_inputs_carry_the_released_total_and_the_reason(self):
        named = ehcvm.NamedUnknownTotal(310, 2, 1, 99.0, reason='by name')
        b = _s16b([(310, 2, 1, 99.0), (1, 1, 1, 98.0), (1, 1, 5, 98.0)])
        b['i'] = ['E2_310002', 'E2_1001', 'E2_1001']
        b['input'] = ['Organic manure', 'Organic manure', 'NPK']
        a = _s16a([(310, 2, 98.0), (310, 2, 98.0), (1, 1, 98.0), (1, 1, 3.0), (1, 1, None)])
        got = ehcvm.unknown_manure_total_inputs(b, a, WAVE, exceptions=(named,))
        assert got.index.tolist() == [(WAVE, 'E2_310002', 'Organic manure'),
                                      (WAVE, 'E2_1001', 'Organic manure')]
        assert got['s16bq03a'].tolist() == [99.0, 98.0]
        assert got['s16aq24a'].tolist() == [(98.0, 98.0), (98.0, 3.0)]
        assert got['basis'].tolist() == [
            'by name', "16A.24 is 98 on 1 of the household's 2 answered plots"]


def _mapping(country):
    path = ROOT / country / WAVE / '_' / 'mapping.py'
    spec = importlib.util.spec_from_file_location(f'gh2343_{country}_mapping', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestConfig:

    @pytest.mark.parametrize('country', sorted(FILES))
    def test_one_registered_entry_per_country(self, country):
        rec = records_for(country, 'plot_inputs')[KEY.format(country)]
        assert rec.waves == [WAVE] and rec.columns == ['Quantity']
        assert rec.resolve() is ehcvm.derive_unknown_manure_total
        assert rec.inputs == (f'lsms_library.countries.{country}.{WAVE}._.mapping:'
                              'inputs_unknown_manure_total')

    def test_the_named_exception_is_togos_one_line(self):
        named = _mapping('Togo').UNKNOWN_MANURE_TOTAL_EXCEPTIONS
        assert [(e.grappe, e.menage, e.input_code, e.recorded) for e in named] == NAMED['Togo']
        assert all(e.reason for e in named)
        assert _mapping('Benin').UNKNOWN_MANURE_TOTAL_EXCEPTIONS == ()


def _read(country, name, wave=WAVE, **kwargs):
    from lsms_library.local_tools import get_dataframe
    tag = FILES.get(country)
    path = ROOT / country / wave / 'Data' / name.format(tag=tag)
    return get_dataframe(str(path), **kwargs)


def _applied(raw):
    return raw.loc[raw['s16bq02'].eq(1).fillna(False).to_numpy(dtype=bool)]


def _exceptions(country):
    return tuple(ehcvm.NamedUnknownTotal(*n, reason='test') for n in NAMED.get(country, ()))


@pytest.mark.requires_s3
class TestReleased:

    @pytest.mark.parametrize('country', sorted(FILES))
    def test_the_rule_names_the_ruled_lines(self, country):
        b = _applied(_read(country, 's16b_me_{tag}.dta', convert_categoricals=False))
        a = _read(country, 's16a_me_{tag}.dta', convert_categoricals=False)
        rule = ehcvm.derive_unknown_manure_total(b, a)
        assert int(rule.sum()) == RULE[country]
        assert b.loc[rule.to_numpy(), 's16bq03a'].eq(98).all()
        assert b.loc[rule.to_numpy(), 's16bq01'].isin(ehcvm.ORGANIC_INPUT_CODES).all()
        named = ehcvm.derive_unknown_manure_total(b, a, exceptions=_exceptions(country))
        assert int(named.sum()) == RULE[country] + len(NAMED.get(country, ()))

    @pytest.mark.parametrize('country', sorted(FILES))
    def test_codes_1_and_2_are_the_organic_fertilizers(self, country):
        codes = _read(country, 's16b_me_{tag}.dta', convert_categoricals=False)['s16bq01']
        labels = _read(country, 's16b_me_{tag}.dta', convert_categoricals=True)['s16bq01']
        pairs = dict(zip(codes, labels.astype('string')))
        assert pairs[1] == "Engrais organiques - déchets d'animaux"
        assert pairs[2] == 'Engrais organiques - Ordures ménagères'

    # (country, grappe, menage, released s16bq03a): lines the ruling serves as recorded
    # (item 3), each the only line of that value in its household.
    KEPT = [('Senegal', 441, 8, 98.0), ('Togo', 389, 1, 98.0), ('Benin', 251, 57, 99.0),
            ('Mali', 853, 6, 98.0), ('Mali', 313, 9, 99.0)]

    @pytest.mark.parametrize('country,grappe,menage,total', KEPT)
    def test_kept_lines_are_not_named_by_the_rule(self, country, grappe, menage, total):
        b = _applied(_read(country, 's16b_me_{tag}.dta', convert_categoricals=False))
        a = _read(country, 's16a_me_{tag}.dta', convert_categoricals=False)
        line = (b['grappe'].eq(grappe) & b['menage'].eq(menage) & b['s16bq03a'].eq(total)).to_numpy()
        assert line.sum() == 1
        assert not ehcvm.derive_unknown_manure_total(b, a)[line].any()

    def test_burkina_2018_19_489_81_is_a_total(self):
        # The plot condition's released case: an organic 98 whose plots add to 98.
        b = _applied(_read('Burkina_Faso', 's16b_me_bfa2018.dta', wave='2018-19',
                           convert_categoricals=False))
        a = _read('Burkina_Faso', 's16a_me_bfa2018.dta', wave='2018-19',
                  convert_categoricals=False)
        line = (b['grappe'].eq(489) & b['menage'].eq(81)
                & b['s16bq01'].isin(ehcvm.ORGANIC_INPUT_CODES)).to_numpy()
        assert b.loc[line, 's16bq03a'].tolist() == [98.0]
        plots = a.loc[a['grappe'].eq(489) & a['menage'].eq(81), 's16aq24a'].dropna()
        assert sorted(plots.tolist()) == [20.0, 32.0, 46.0]
        assert not ehcvm.derive_unknown_manure_total(b, a)[line].any()


def _triples(*columns):
    """One hashable line per row: each amount rounded to 1e-6, None for missing."""
    numbers = [pd.to_numeric(c, errors='coerce') for c in columns]
    return [tuple(None if pd.isna(x) else round(float(x), 6) for x in row)
            for row in zip(*numbers)]


def _households(frame, by):
    """The multiset of households, each the sorted tuple of its lines with an amount."""
    from collections import Counter
    lines = frame[[any(v is not None for v in line) for line in frame['line']]]
    key = lambda line: tuple((v is not None, v or 0.0) for v in line)  # noqa: E731
    return Counter(tuple(sorted(g, key=key)) for _, g in lines.groupby(by)['line'])


_SERVED = {}


def _served(country):
    if country not in _SERVED:
        import lsms_library as ll
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            c = ll.Country(country)
            frame = c.plot_inputs(waves=[WAVE])
            inputs = c.derivation_inputs(KEY.format(country))
        if 'plot_id' in frame.index.names:
            frame = frame[frame.index.get_level_values('plot_id') == 'Farm-level']
        _SERVED[country] = frame, inputs
    return _SERVED[country]


@pytest.mark.requires_s3
class TestServed:

    @pytest.mark.parametrize('country', sorted(FILES))
    def test_the_ruled_lines_are_served_unknown_with_the_key(self, country):
        frame, inputs = _served(country)
        keyed = frame[COLUMN].astype('string').str.contains(KEY.format(country), regex=False)
        keyed = keyed.fillna(False).to_numpy(dtype=bool)
        assert keyed.sum() == RULE[country] + len(NAMED.get(country, ()))
        assert frame.loc[keyed, 'Quantity'].isna().all()
        served = frame[keyed].reset_index().set_index(['t', 'i', 'input']).index
        assert served.sort_values().equals(inputs.index.sort_values())
        released = sorted(inputs['s16bq03a'].tolist())
        assert released == sorted([98.0] * RULE[country] + [n[3] for n in NAMED.get(country, ())])
        # The unit stays: a line with no released unit is served Unknown, as before.
        units = frame[keyed].reset_index().set_index(['t', 'i', 'input'])['u']
        assert (units.loc[inputs.index].eq('Unknown').to_numpy()
                == inputs['s16bq03b'].isna().to_numpy()).all()

    @pytest.mark.parametrize('country', sorted(FILES))
    def test_every_other_line_is_served_as_released(self, country):
        """Every served s16b line, household by household, after the #2214 adjustments.

        Review of PR #2394 (finding 1): the registry says every other row equals the released
        ``s16bq03a``, which counting 98s and 99s does not check (blanking every 100 in Senegal
        passed).  A household is compared as the multiset of its lines, each the triple
        (``s16bq03a``, ``s16bq09a``, ``s16bq07a``) released and (``Quantity``,
        ``Quantity_purchased``, ``Quantity_received_as_gift``) served.  The ruled lines are
        restated from the released files, not from the library's rule: an organic line (16B.01
        code 1 or 2) of 98 in a household with a 16A.24 code 98, and Togo's named line; their
        used quantity is missing, as is a ``SENTINELS`` value.  A line with none of the three
        amounts is left out on both sides, because a line whose payload is all missing is not
        served.
        """
        from collections import Counter
        frame, _ = _served(country)
        from tests.s16b_oracle import reviewed_answers
        raw = _read(country, 's16b_me_{tag}.dta', convert_categoricals=False)
        b = _applied(reviewed_answers(raw, country, WAVE))
        a = _read(country, 's16a_me_{tag}.dta', convert_categoricals=False)
        hit = pd.to_numeric(a['s16aq24a'], errors='coerce').eq(98)
        coded = set(zip(a.loc[hit, 'grappe'], a.loc[hit, 'menage']))
        used = pd.to_numeric(b['s16bq03a'], errors='coerce')
        ruled = (b['s16bq01'].isin([1, 2]) & used.eq(98)
                 & pd.Series([k in coded for k in zip(b['grappe'], b['menage'])], index=b.index))
        for grappe, menage, code, value in NAMED.get(country, ()):
            ruled |= (b['grappe'].eq(grappe) & b['menage'].eq(menage) & b['s16bq01'].eq(code)
                      & used.eq(value))
        assert int(ruled.sum()) == RULE[country] + len(NAMED.get(country, ()))
        hh = (b['grappe'].astype('Int64').astype('string') + '/'
              + b['menage'].astype('Int64').astype('string'))
        sentinel = used.isin(SENTINELS.get(country, ()))
        assert int(sentinel.sum()) == len(SENTINELS.get(country, ()))
        released = pd.DataFrame({'hh': hh, 'line': _triples(
            used.mask(ruled | sentinel), b['s16bq09a'], b['s16bq07a'])})
        served = frame.reset_index()
        served['line'] = _triples(served['Quantity'], served['Quantity_purchased'],
                                  served['Quantity_received_as_gift'])
        want = _households(released, 'hh')
        got = _households(served, 'i')
        assert sum(want.values()) > 1000
        assert got == want

    @pytest.mark.parametrize('country', sorted(FILES))
    def test_every_other_98_and_99_is_served_as_recorded(self, country):
        frame, inputs = _served(country)
        b = _applied(_read(country, 's16b_me_{tag}.dta', convert_categoricals=False))
        for column, source in (('Quantity', 's16bq03a'), ('Quantity_purchased', 's16bq09a'),
                               ('Quantity_received_as_gift', 's16bq07a')):
            for value in (98.0, 99.0):
                blanked = int(inputs['s16bq03a'].eq(value).sum()) if column == 'Quantity' else 0
                served = int(pd.to_numeric(frame[column], errors='coerce').eq(value).sum())
                assert served == int(b[source].eq(value).sum()) - blanked, (column, value)
