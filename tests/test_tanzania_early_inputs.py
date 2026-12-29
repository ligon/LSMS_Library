"""Tanzania original NPS agriculture releases. No household identifiers in the checks."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_nps_inputs as inputs
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.paths import countries_root

R1, R2, R3, R4, EXT = plots.SOURCES
OLD = ['2008-09', '2010-11', '2012-13', '2014-15']
MARK = 'Tanzania::plot_inputs::'
KEYS = ['t', 'i', 'plot_id', 'input', 'season', 'input_obs']


def _section(monkeypatch, source, section, records, approvals=None):
    """Invented original answers, under their native variable names."""
    monkeypatch.setattr(inputs, 'REVIEWED', approvals or {})
    member = (source.sec3a if section == '3A' else source.sec3b) if section[0] == '3' else (
        crops.members(source)[section])
    names = inputs.PLOT[source.round] if section[0] == '3' else (inputs.SEED[source.round],)
    prefix = ('s' + section.lower() + 'q' if source.round == 1 else 'ag' + section.lower() + '_')
    raw = pd.DataFrame([{source.household_key: 'fixture', 'plotnum': 7, **row} for row in records])
    # All questions exist in a member even when nobody answers a field.
    for q in names:
        for suffix in q[1:]:
            if suffix and prefix + suffix not in raw.columns:
                raw[prefix + suffix] = float('nan')
    return inputs._section(source, section, member, raw, {'fixture', 'other'}, set(),
                           {1: 'DAP', 2: 'Urea', 8: 'Other Fertilizer'},
                           {31: 'Pulses', 32: 'Pulses'}, {'kg': 'Kg', 'small cup': 'Small Cup'})


@pytest.mark.parametrize('source,section,prefix,kind', [
    (R1, '4A', 's4aq', '22'), (R2, '4B', 'ag4b_', '23')])
def test_early_seed_records_both_answers_without_unasked_quantities(
        source, section, prefix, kind, monkeypatch):
    raw = [{'zaocode': code, 'plotnum': k, prefix + '19': bought, prefix + kind: grade}
           for k, (code, bought, grade) in enumerate(((31, 2, None), (31, 1, 1), (32, 1, 2), (32, None, None)))]
    frame, _, _ = _section(monkeypatch, source, section, raw)
    assert frame.Purchased.tolist() == [False, True, True]
    assert frame[['Quantity', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased']].isna().all().all()
    assert pd.isna(frame.Improved.iloc[0]) and frame.Improved.iloc[1:].tolist() == [False, True]
    assert frame.u.eq('Unknown').all()
    assert frame.input_obs.tolist() == [f'reported:{section}:{code}' for code in (31, 31, 32)]
    assert frame.VoucherReceipt.tolist() == (
        ['unasked'] * 3 if source.round == 1 else ['skipped', 'missing', 'missing'])
    assert frame.VoucherReceipt2.isna().all()


def test_repeated_native_seed_reports_keep_units_and_answers(monkeypatch):
    raw = [dict(zaocode=31, ag4b_08=1, ag4b_10_1=4, ag4b_10_2=1, ag4b_10c_1=2, ag4b_10c_2=3,
                ag4b_12=45, ag4b_13a=2),
           dict(zaocode=32, ag4b_08=2, ag4b_10_1=3, ag4b_10_2=5, ag4b_10c_1=0, ag4b_13a=1),
           dict(zaocode=31, ag4b_08=3, ag4b_10_1=1, ag4b_10_2=3, ag4b_10c_1=1, ag4b_12=91)]
    frame, _, _ = _section(monkeypatch, EXT, '4B', raw)
    assert frame.input_obs.tolist() == ['reported:4B:31/row:0', 'reported:4B:32', 'reported:4B:31/row:1']
    assert frame.SourceMember.eq('3455/ag_sec_4b.DTA').all()
    assert frame.crop.eq('Pulses').all()
    assert frame.season.eq('short rains').all()
    assert frame.u.tolist() == ['kg', 'Unknown', 'small cup']
    assert frame.Unit_purchased.iloc[0] == 'Small Cup'
    assert frame.Unit_purchased.iloc[1:].isna().all()
    assert frame.Quantity_purchased.tolist() == [2, 0, 1]
    assert frame.Improved.tolist() == [True, False, True]
    assert frame.VoucherReceipt.tolist() == ['no', 'yes', 'missing']
    assert pd.isna(frame.Value_purchased.iloc[1])
    assert not frame.Purchased.iloc[1]


@pytest.mark.parametrize('left,right,answer', [(1, 2, 'mixed'), (2, 1, 'mixed'),
                                                 (1, 1, 'yes'), (2, 2, 'no')])
def test_sum_matching_fertilizers_preserves_each_voucher_answer(monkeypatch, left, right, answer):
    raw = dict(ag3a_47=1, ag3a_48=2, ag3a_49=7, ag3a_50=left, ag3a_51=8,
               ag3a_54=1, ag3a_55=2, ag3a_56=9, ag3a_57=right, ag3a_58=0)
    f, _, _ = _section(monkeypatch, R3, '3A', [raw])
    a, = f.itertuples(index=False)
    assert a.input == 'Urea' and a.Quantity == 16 and a.Value_purchased == 8 and a.Purchased
    assert a.VoucherReceipt == answer
    assert a.VoucherReceipt1 == ('yes' if left == 1 else 'no')
    assert a.VoucherReceipt2 == ('yes' if right == 1 else 'no')
    f, _, _ = _section(monkeypatch, R3, '3A', [{**raw, 'ag3a_55': 1}])
    assert f.input.tolist() == ['Urea', 'DAP']
    assert f.Quantity.tolist() == [7, 9] and f.Value_purchased.tolist() == [8, 0]
    assert pd.isna(f.VoucherReceipt2.iloc[0]) and pd.isna(f.VoucherReceipt1.iloc[1])
    assert f.VoucherReceipt.tolist() == [a.VoucherReceipt1, a.VoucherReceipt2]


def test_a_missing_product_is_distinguished_from_explicit_other(monkeypatch):
    blank = dict(ag3a_47=1, ag3a_49=7, ag3a_50=1, ag3a_51=18)
    frame, original, _ = _section(monkeypatch, EXT, '3A', [blank, {**blank, 'plotnum': 8, 'ag3a_48': 8}])
    assert frame.input.eq('Other Fertilizer').all()
    assert pd.notna(frame.Derivation.iloc[0])
    assert frame.Derivation.iloc[0] == MARK + 'fertilizer-type-unreported'
    assert pd.isna(frame.Derivation.iloc[1])
    answers = original[1][inputs.UNNAMED]
    assert len(answers) == 1 and answers.ag3a_48.isna().all()


def test_organic_42_has_conflicting_unit_evidence(monkeypatch):
    answer = dict(ag3b_39=1, ag3b_40=24, ag3b_41=1, ag3b_42=7, ag3b_43=52)
    f, _, _ = _section(monkeypatch, R2, '3B', [answer])
    row, = f.itertuples()
    assert row.input == 'Organic Fertilizer' and row.Quantity == 24 and row.u == 'kg'
    assert row.Quantity_purchased == 7 and row.Value_purchased == 52 and pd.isna(row.Unit_purchased)
    assert row.VoucherReceipt == 'unasked'


def test_round_four_short_herbicide_and_pesticide_are_independent(monkeypatch):
    raw = dict(ag3b_60=1, ag3b_62_1=3, ag3b_62_2=2, ag3b_63=12, ag3b_65a=1,
               ag3b_65b_1=1, ag3b_65b_2=3, ag3b_65c=47)
    frame, _, _ = _section(monkeypatch, R4, '3B', [raw])
    assert frame.input.tolist() == ['Herbicide', 'Pesticide']
    assert frame.u.tolist() == ['litre', 'millilitre']
    assert frame.Value_purchased.tolist() == [12, 47]


@pytest.mark.parametrize('answer', [None, 2])
def test_an_unreviewed_payment_needs_confirmation(monkeypatch, answer):
    raw = dict(ag3b_45=answer, ag3b_48=2, ag3b_49=400)
    with pytest.raises(ValueError, match='payment without a confirmed input'):
        _section(monkeypatch, R2, '3B', [raw])
    with pytest.raises(ValueError, match='negative payment'):
        _section(monkeypatch, R2, '3B', [{**raw, 'ag3b_49': -1}])


def _approval(source, row, payment, fields, rule):
    payload = [(key, None if row[key] is None else (
        row[key] if isinstance(row[key], str) else float(row[key]).hex())) for key in fields]
    digest = hashlib.sha256(json.dumps(payload, separators=(',', ':')).encode()).hexdigest()
    return {(source.catalog, payment, 1): (rule, digest)}


def test_withheld_slot_leaves_its_sibling_and_keeps_every_answer(monkeypatch):
    raw = dict(y4_hhid='fixture', plotnum=7, ag3a_47=1, ag3a_48=2, ag3a_49=12, ag3a_50=1, ag3a_51=30,
               ag3a_54=2, ag3a_55=None, ag3a_56=20, ag3a_57=2, ag3a_58=35)
    fields = ['y4_hhid', 'plotnum', 'ag3a_58', 'ag3a_54', 'ag3a_55', 'ag3a_56', 'ag3a_57']
    review = _approval(EXT, raw, 'ag3a_58', fields, inputs.WITHHELD)
    out, trace, _ = _section(monkeypatch, EXT, '3A', [raw], review)
    row, = out.itertuples()
    assert row.input == 'Urea' and row.Quantity == 12 and row.Value_purchased == 30
    assert row.VoucherReceipt1 == 'yes' and pd.isna(row.VoucherReceipt2)
    answers = trace[2][inputs.WITHHELD]
    assert set(fields) <= set(answers)
    assert answers.ag3a_55.isna().all() and answers.ag3a_57.tolist() == [2]
    with pytest.raises(ValueError, match='reviewed input'):
        _section(monkeypatch, EXT, '3A', [{**raw, 'ag3a_57': 1}], review)


SEED = dict(y3_hhid='fixture', plotnum=7, zaocode=31, ag4a_08=1, ag4a_10_1=4,
            ag4a_10_2=1, ag4a_11=2, ag4a_12=8)
FIELDS = ['y3_hhid', 'plotnum', 'zaocode', 'ag4a_12', 'ag4a_08', 'ag4a_10_1', 'ag4a_10_2', 'ag4a_11']


def test_a_reviewed_low_payment_and_an_equal_unreviewed_amount(monkeypatch):
    review = _approval(R3, SEED, 'ag4a_12', FIELDS, inputs.THOUSANDS)
    frame, traces, _ = _section(monkeypatch, R3, '4A', [SEED, {**SEED, 'plotnum': 8}], review)
    assert frame.Value_purchased.tolist() == [8000, 8]
    assert frame.Quantity.tolist() == [4, 4] and frame.Quantity_purchased.isna().all()
    assert frame.Derivation.iloc[0] == MARK + 'early-payment-thousandfold'
    assert pd.isna(frame.Derivation.iloc[1])
    assert traces[0][inputs.THOUSANDS].ag4a_12.tolist() == [8]


@pytest.mark.parametrize('field', FIELDS + ['repeat', 'moved', 'conflicting repeat', 'absent'])
def test_a_reviewed_answer_cannot_change_move_or_repeat(monkeypatch, field):
    review = _approval(R3, SEED, 'ag4a_12', FIELDS, inputs.THOUSANDS)
    if field == 'repeat':
        records = [SEED, SEED]
    elif field == 'conflicting repeat':
        records = [SEED, {**SEED, 'ag4a_12': 14}]
    elif field == 'moved':
        records = [{**SEED, 'plotnum': 8}, SEED]
    elif field == 'absent':
        records = [{**SEED, 'zaocode': None}]
    else:
        records = [{**SEED, field: 'other' if field == 'y3_hhid' else 3}]
    with pytest.raises(ValueError, match='reviewed input'):
        _section(monkeypatch, R3, '4A', records, review)


@pytest.mark.parametrize('rule,amount,paid', [
    (inputs.GRAMS, 30, 99), (inputs.MISSING, 30000, None)])
def test_grams_and_99_are_not_thresholds(monkeypatch, rule, amount, paid):
    raw = dict(hhid='fixture', plotnum=7, s3aq43=1, s3aq44=1, s3aq45=30000, s3aq46=99)
    fields = ['hhid', 'plotnum', 's3aq46', 's3aq43', 's3aq44', 's3aq45']
    review = _approval(R1, raw, 's3aq46', fields, rule)
    f, _, _ = _section(monkeypatch, R1, '3A', [raw, {**raw, 'plotnum': 8}], review)
    assert f.Quantity.tolist() == [amount, 30000]
    assert f.Value_purchased.iloc[1] == 99 and pd.isna(f.Derivation.iloc[1])
    assert f.Derivation.iloc[0] == rule
    if paid is None:
        assert pd.isna(f.Value_purchased.iloc[0]) and pd.isna(f.Purchased.iloc[0])
    else:
        assert f.Value_purchased.iloc[0] == paid


def test_the_script_manifest_must_match_the_members():
    seed = [plots.script_path(s, crops.members(s)[code]) for s in plots.SOURCES for code in ('4A', '4B')]
    assert len(seed) == 10 and len(plots.year_manifest()) == 14
    with pytest.raises(ValueError, match='manifest'):
        inputs.build_round_plot_inputs(seed[:-1], plots.COVER.path, plots.year_manifest())
    with pytest.raises(ValueError, match='manifest'):
        inputs.build_round_plot_inputs(seed, 'other.dta', plots.year_manifest())
    with pytest.raises(ValueError, match='manifest'):
        inputs.build_round_plot_inputs(seed, plots.COVER.path, plots.year_manifest()[1:])


def test_missing_skipped_unknown_eligibility_and_explicit_no_are_distinct():
    answers = pd.Series([None, None, None, False, True], dtype='boolean')
    eligible = pd.Series([True, False, None, False, False], dtype='boolean')
    assert inputs._receipt(answers, eligible).tolist() == [
        'missing', 'skipped', 'unknown eligibility', 'no', 'yes']


def test_unreported_payment_and_zero_are_distinct(monkeypatch):
    use = dict(ag3a_47=1, ag3a_48=1, ag3a_49=4)
    frame, _, _ = _section(monkeypatch, R3, '3A', [use, {**use, 'plotnum': 8, 'ag3a_51': 0}])
    assert pd.isna(frame.Purchased.iloc[0]) and pd.isna(frame.Value_purchased.iloc[0])
    assert not frame.Purchased.iloc[1] and frame.Value_purchased.iloc[1] == 0
    assert frame.VoucherReceipt.eq('missing').all()


@pytest.mark.parametrize('left,right,paid,bought', [
    (None, None, None, None), (0, None, 0, None), (0, 0, 0, False),
    (None, 8, 8, True), (7, 8, 15, True),
])
def test_same_product_without_a_purchase_gate(monkeypatch, left, right, paid, bought):
    use = dict(ag3a_47=1, ag3a_48=1, ag3a_50=1, ag3a_51=left,
               ag3a_54=1, ag3a_55=1, ag3a_57=2, ag3a_58=right)
    frame, _, _ = _section(monkeypatch, R3, '3A', [use])
    row, = frame.itertuples(index=False)
    assert row.VoucherReceipt == 'mixed' and pd.isna(row.Quantity)
    assert pd.isna(row.Value_purchased) if paid is None else row.Value_purchased == paid
    assert pd.isna(row.Purchased) if bought is None else row.Purchased == bought


def test_seed_purchase_can_be_free_or_paid_without_a_quantity(monkeypatch):
    seed = dict(zaocode=31, ag4a_10_1=8, ag4a_10_2=1, ag4a_13a=2)
    reports = [{**seed, 'plotnum': number, 'ag4a_10c_1': qty, 'ag4a_12': paid}
               for number, (qty, paid) in enumerate([(7, 0), (None, 15), (0, 0), (None, None)])]
    frame, _, _ = _section(monkeypatch, EXT, '4A', reports)
    assert frame.Purchased.iloc[:3].tolist() == [True, True, False]
    assert pd.isna(frame.Purchased.iloc[3])
    assert frame.VoucherReceipt.eq('no').all()


def test_r1_combined_protection_question_and_unknown_unit(monkeypatch):
    raw = dict(s3bq49=1, s3bq50=3, s3bq51_amount=2, s3bq51_measure=2, s3bq52=18)
    f, _, _ = _section(monkeypatch, R1, '3B', [raw])
    assert f.input.tolist() == ['Fungicide'] and f.u.tolist() == ['litre']
    assert f.Value_purchased.tolist() == [18]
    raw = dict(ag3b_60=1, ag3b_61=4, ag3b_62_1=5, ag3b_62_2=4, ag3b_63=11)
    f, _, _ = _section(monkeypatch, R3, '3B', [raw])
    assert f.input.tolist() == ['Other crop protection'] and f.u.tolist() == ['Unknown']


def test_review_inventory_and_early_scope():
    assert Counter(rule for rule, _ in inputs.REVIEWED.values()) == {
        inputs.GRAMS: 11, inputs.THOUSANDS: 7, inputs.MISSING: 4, inputs.WITHHELD: 2,
    }
    # Keep one decision's answer from being used twice.
    assert len({digest for _, digest in inputs.REVIEWED.values()}) == 24
    for rule in (inputs.GRAMS, inputs.THOUSANDS, inputs.MISSING, inputs.WITHHELD, inputs.UNNAMED):
        with pytest.raises(KeyError, match='no input answers'):
            inputs._original('2019-20', rule)


def test_no_degraded_fingerprint_on_the_early_producer():
    # Country's read gate catches TypeError and issues a warning. Exercise
    # the underlying closure check directly so that warning cannot pass.
    from lsms_library._build_registry import framework_imports_fingerprint

    script = countries_root() / 'Tanzania/2008-15/_/plot_inputs.py'
    assert framework_imports_fingerprint((str(script),))


def test_input_lookup_fingerprint_is_independent_of_checkout():
    # The early producer imports this lookup. A directory in its closure
    # would also invalidate unrelated tables when the package moves.
    from lsms_library._build_registry import _closure_parts
    from lsms_library.countries.Tanzania._ import tanzania_input_payments as payments

    parts = _closure_parts(inputs.fertilizer_products, set())
    assert parts
    directory = str(Path(payments.__file__).resolve().parent)
    assert all(directory not in part for part in parts)


@pytest.fixture(scope='module')
def released():
    country = ll.Country('Tanzania')
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        warnings.filterwarnings('error', message='Framework import fingerprint unavailable.*')
        frame = country.plot_inputs(currency=None)
    assert frame.index.is_unique and len(frame) == 54_823
    return country, frame


# Source census, independently grouped on the reported item, unit, plot,
# crop observation and season. Keep zeroes distinct from missing amounts.
# Each tuple is rows, positive payments, zero payments, TZS, quantities used,
# quantities purchased, purchases, improved seed reports.
TOTALS = {
    ('2008-09', 'long rains'): (7025, 2679, 3, 53127795, 1352, 89, 2682, 524),
    ('2008-09', 'short rains'): (2324, 906, 1, 10915390, 306, 30, 906, 208),
    ('2010-11', 'long rains'): (7787, 2857, 15, 76586902, 1789, 72, 2860, 442),
    ('2010-11', 'short rains'): (2111, 798, 0, 13394300, 320, 27, 798, 138),
    ('2012-13', 'long rains'): (10202, 4018, 5548, 151895249, 10201, 93, 4019, 1900),
    ('2012-13', 'short rains'): (2559, 1052, 1329, 19392075, 2557, 21, 1052, 492),
    ('2014-15', 'long rains'): (9209, 3785, 107, 117534622, 9207, 7196, 3866, 1632),
    ('2014-15', 'short rains'): (2027, 821, 9, 16450174, 2026, 1627, 828, 391),
}


@pytest.mark.requires_s3
class TestOriginalInputs:
    def test_every_season_and_payment_reconciles(self, released):
        _, frame = released
        assert frame.Value_purchased.sum() == 665_068_987
        old = frame[frame.index.get_level_values('t').isin(OLD)]
        assert len(old) == 43_244
        assert old.Value_purchased.sum() == 458_887_345 + 442 * 999 - 4 * 99 - 32_000
        assert old.SourceMember.nunique() == 20
        assert old.index.get_level_values('input_obs').str.contains('/row:', regex=False).sum() == 25
        assert old.Derivation.value_counts().to_dict() == {
            inputs.GRAMS: 11, inputs.THOUSANDS: 7, inputs.MISSING: 4, inputs.HHID: 2, inputs.UNNAMED: 1}
        other = old[old.index.get_level_values('input') == 'Other Fertilizer']
        assert len(other) == 9 and other.Derivation.isna().sum() == 8
        got = {}
        for key, group in old.groupby(level=['t', 'season']):
            paid = group.Value_purchased
            got[key] = (len(group), paid.gt(0).sum(), paid.eq(0).sum(), paid.sum(), group.Quantity.count(),
                        group.Quantity_purchased.count(), group.Purchased.sum(), group.Improved.sum())
        assert got == TOTALS

    def test_early_purchase_answers_and_separate_units(self, released):
        _, frame = released
        data = frame.reset_index()
        seeds = data[data.input.eq('Seed')]
        early = seeds[seeds.t.isin(OLD[:2])]
        assert early.Purchased.value_counts().to_dict() == {True: 4586, False: 10894}
        assert len(early) == 15480 and early.u.eq('Unknown').all()
        assert early[['Quantity', 'Quantity_purchased', 'Unit_purchased']].isna().all().all()
        assert seeds[seeds.t.eq('2012-13')].Quantity_purchased.isna().all()
        r4 = seeds[seeds.t.eq('2014-15')]
        different = r4.u.ne(r4.Unit_purchased).fillna(False)
        assert r4[different].SourceMember.str.split('/').str[0].value_counts().to_dict() == {'2862': 25, '3455': 3}
        missing_unit = r4[r4.Quantity_purchased.gt(0) & r4.Unit_purchased.isna()]
        assert len(missing_unit) == 1 and missing_unit.Value_purchased.isna().all()
        assert missing_unit.SourceMember.str.startswith('2862/').all()
        assert missing_unit.season.eq('long rains').all()
        organic = data[data.input.eq('Organic Fertilizer') & data.Quantity_purchased.notna()]
        unlabelled = organic[organic.Unit_purchased.isna()]
        assert len(unlabelled) == 99 and unlabelled.t.eq('2010-11').all()
        assert organic.Unit_purchased.dropna().eq('Kg').all()

    def test_seed_payments_without_a_matching_plot_season(self, released):
        # #2113. Keep the crop answers even when the plot questions are absent.
        country, frame = released
        data = frame.reset_index()
        keys = ['t', 'i', 'plot_id', 'season']
        plots = country.plot_features().index.to_frame(index=False)
        joined = data.merge(plots[keys], on=keys, how='left', validate='many_to_one', indicator=True)
        missing = joined[joined._merge.eq('left_only')]
        assert missing.input.eq('Seed').all() and missing.season.eq('short rains').all()
        assert missing.SourceMember.str.split('/').str[0].value_counts().to_dict() == {
            '76': 53, '1050': 4, '2862': 1}
        assert len(missing) == 58
        assert (missing.Purchased.eq(False) & missing.Value_purchased.isna()).sum() == 45
        assert missing.Value_purchased.gt(0).sum() == 13
        assert missing.Value_purchased.sum() == 124_300
        # A plot may have its measurement on the other season's roster.
        plot_keys = keys[:-1]
        any_season = pd.MultiIndex.from_frame(plots[plot_keys])
        absent = missing[~pd.MultiIndex.from_frame(missing[plot_keys]).isin(any_season)]
        assert len(absent) == 2 and absent.t.eq('2008-09').all()

    def test_round_two_organic_purchase_is_separate_from_use_and_payment(self, released):
        _, frame = released
        organic = frame.xs(('2010-11', 'Organic Fertilizer'), level=('t', 'input'))
        bought = organic[organic.Quantity_purchased.notna()]
        assert bought.Purchased.eq(True).fillna(False).all()
        assert bought.Unit_purchased.isna().all()
        assert bought.Quantity_purchased.ne(bought.Value_purchased).fillna(False).all()
        for season, same, less, paid in [('long rains', 61, 11, 1_843_700),
                                         ('short rains', 23, 4, 876_300)]:
            rows = bought.xs(season, level='season')
            assert len(rows) == same + less
            assert rows.Quantity_purchased.eq(rows.Quantity).sum() == same
            assert rows.Quantity_purchased.lt(rows.Quantity).sum() == less
            assert rows.Value_purchased.sum() == paid

    def test_refresh_short_rains_keep_payments_for_both_chemicals(self, released):
        _, frame = released
        short = frame.xs(('2014-15', 'short rains'), level=('t', 'season'))
        refresh = short[short.SourceMember.str.startswith('2862/')]
        keys = ['i', 'plot_id']
        herb = refresh.xs('Herbicide', level='input').reset_index()
        pest = refresh.xs('Pesticide', level='input').reset_index()
        assert len(herb) == 20 and len(pest) == 92
        both = herb.merge(pest, on=keys, suffixes=('_herb', '_pest'), validate='one_to_one')
        assert len(both) == 14
        assert both.Value_purchased_herb.sum() == 293_000
        assert both.Value_purchased_pest.sum() == 372_000

    def test_recent_sources_identify_plot_and_crop_members_by_season(self, released):
        _, frame = released
        data = frame.reset_index()
        recent = data[~data.t.isin(OLD)]
        assert recent.SourceMember.notna().all()
        observed = recent.groupby(['t', 'season', recent.input.eq('Seed')]).SourceMember
        assert observed.nunique().eq(1).all()
        assert observed.first().to_dict() == {
            ('2019-20', 'long rains', False): '3885/AG_SEC_3A.dta',
            ('2019-20', 'short rains', False): '3885/AG_SEC_3B.dta',
            ('2019-20', 'long rains', True): '3885/AG_SEC_4A.dta',
            ('2019-20', 'short rains', True): '3885/AG_SEC_4B.dta',
            ('2020-21', 'long rains', False): '5639/ag_sec_3a.dta',
            ('2020-21', 'short rains', False): '5639/ag_sec_3b.dta',
            ('2020-21', 'long rains', True): '5639/ag_sec_4a.dta',
            ('2020-21', 'short rains', True): '5639/ag_sec_4b.dta',
        }

    def test_voucher_answers_include_zero_and_absent_payments(self, released):
        _, frame = released
        data = frame.reset_index()
        old = data[data.t.isin(OLD)]
        later = data[~data.t.isin(OLD)]
        assert later.VoucherReceipt.eq('unasked').all()
        assert later[['VoucherReceipt1', 'VoucherReceipt2']].isna().all().all()
        assert old.VoucherReceipt.value_counts().to_dict() == {
            'unasked': 13723, 'skipped': 5643, 'missing': 8, 'mixed': 2, 'yes': 1077, 'no': 22791}
        assert old.VoucherReceipt1.value_counts().to_dict() == {
            'skipped': 5643, 'missing': 8, 'yes': 855, 'no': 22285}
        assert old.VoucherReceipt2.value_counts().to_dict() == {'yes': 226, 'no': 526}
        first, second = old.VoucherReceipt1.eq('yes').fillna(False), old.VoucherReceipt2.eq('yes').fillna(False)
        assert (first | second).sum() == 1079 and (first & second).sum() == 2
        assert old[first].input.eq('Seed').sum() == 262
        assert (old[first & old.Value_purchased.isna()].input == 'Seed').sum() == 7
        paired = old[old.VoucherReceipt1.notna() & old.VoucherReceipt2.notna()]
        assert paired.VoucherReceipt.value_counts().to_dict() == {'yes': 2, 'no': 18, 'mixed': 2}
        mixed = paired[paired.VoucherReceipt.eq('mixed')]
        assert mixed.VoucherReceipt1.ne(mixed.VoucherReceipt2).all()
        assert mixed.SourceMember.eq('3455/ag_sec_3a.DTA').all()
        skipped = old[old.VoucherReceipt.eq('skipped')]
        assert skipped.t.eq('2010-11').all() and skipped.Purchased.eq(False).all()

    def test_season_year_and_cluster_coverage(self, released):
        country, frame = released
        data = frame.reset_index()
        assert str(data.season_year.dtype) == 'Int64'
        assert data.loc[data.season.ne('short rains') | ~data.t.isin(OLD), 'season_year'].isna().all()
        short = data[data.season.eq('short rains') & data.t.isin(OLD)]
        assert short.groupby(['t', 'i']).season_year.nunique(dropna=False).eq(1).all()
        reports = {}
        for catalog, rows in short.groupby(short.SourceMember.str.split('/').str[0]):
            blank = rows[rows.season_year.isna()]
            reports[catalog] = (rows.season_year.value_counts().to_dict(), len(blank), blank.i.nunique())
        assert reports == {
            '76': ({2007: 809, 2008: 1509}, 6, 4), '1050': ({2009: 2020, 2010: 84}, 7, 4),
            '2252': ({2011: 1958, 2012: 582}, 19, 8), '2862': ({2013: 1060, 2014: 557}, 15, 6),
            '3455': ({2013: 286, 2014: 108}, 1, 1)}
        conflict = country.derivation_inputs(MARK + 'season-year-conflict-withheld')
        keys = conflict.index.unique()
        assert len(keys) == 77
        assert short.set_index(['t', 'i']).index.isin(keys).sum() == 48
        assert (short.set_index(['t', 'i']).index.isin(keys) == short.season_year.isna()).all()
        unplaced = data[data.v.isna()]
        assert len(unplaced) == 226 and unplaced.SourceMember.str.startswith('3455/').all()

    @pytest.mark.parametrize('key,n', [
        (inputs.GRAMS, 11), (inputs.MISSING, 4), (inputs.THOUSANDS, 7),
        (inputs.WITHHELD, 2), (inputs.UNNAMED, 1), (inputs.HHID, 2)])
    def test_marks_join_the_original_answers_on_the_served_keys(self, released, key, n):
        country, frame = released
        raw = country.derivation_inputs(key)
        assert len(raw) == n and raw.index.is_unique
        marked = frame[frame.Derivation.eq(key).fillna(False)].reset_index().set_index(KEYS)
        if key == inputs.WITHHELD:
            assert marked.empty and country.derivations()[key].rows == 0
            assert raw.ag3b_45.isna().all() and raw.ag3a_54.dropna().eq(2).all()
            assert raw[['ag3b_46', 'ag3a_55', 'ag3b_48']].isna().all().all()
            assert raw.ag3a_57.dropna().tolist() == [2]
            assert raw.ag3b_49.sum() + raw.ag3a_58.sum() == 32_000
            return
        assert len(marked) == n and marked.index.is_unique
        if not marked.index.isin(raw.index).all():
            pytest.fail('Marked keys disagree with original interview keys after panel mapping', pytrace=False)
        marked = marked.reindex(raw.index)
        assert marked.SourceMember.eq(raw.SourceMember).all()
        if key == inputs.GRAMS:
            # Quantities used directly precede receipt (where asked) and payment.
            variables = {'s3aq46': 's3aq45', 'ag3a_49': 'ag3a_47', 'ag3a_56': 'ag3a_54',
                         'ag3b_49': 'ag3b_47', 'ag3a_51': 'ag3a_49'}
            amounts = [r[variables[r.question]] for _, r in raw.iterrows()]
            assert sum(amounts) == 550_000 and marked.Quantity.sum() == 550
            assert (marked.Quantity.to_numpy() * 1000 == amounts).all()
        elif key == inputs.THOUSANDS:
            amounts = [r[r.question] for _, r in raw.iterrows()]
            assert sum(amounts) == 442 and marked.Value_purchased.sum() == 442_000
            assert (marked.Value_purchased.to_numpy() / 1000 == amounts).all()
            seed = marked[marked.index.get_level_values('input') == 'Seed']
            assert len(seed) == 3 and seed.Value_purchased.sum() == 8000
            assert seed.Quantity_purchased.isna().all()
        elif key == inputs.MISSING:
            assert all(r[r.question] == 99 for _, r in raw.iterrows())
            assert marked.Value_purchased.isna().all() and marked.Purchased.sum() == 2
            assert marked.Purchased.isna().sum() == 2
        elif key == inputs.UNNAMED:
            assert raw.ag3a_47.eq(1).all() and raw.ag3a_48.isna().all()
            assert marked.index.get_level_values('input').tolist() == ['Other Fertilizer']
        elif key == inputs.HHID:
            assert raw.y3_hhid.isin(plots.Y3_HHID_CORRECTIONS).all()
