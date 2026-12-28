"""Reconcile every reported Malawi wage with the served job (GH #2275)."""
import pandas as pd
import pytest

import lsms_library as ll

# Jobs, positive wages after the inference, explicit zeros, 9999 inferred missing.
EXPECTED = {
    '2004-05': (3965, 3862, 45, 0),
    '2010-11': (3501, 3481, 0, 0),
    '2013-14': (1434, 1399, 0, 0),
    '2016-17': (3812, 3762, 20, 13),
    '2019-20': (3933, 3919, 4, 3),
    '2024-25': (3535, 3492, 20, 0),
}


@pytest.fixture(scope='module')
def tables():
    country = ll.Country('Malawi')
    return country, country.labor()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', EXPECTED)
def test_each_job_against_the_original_payment_and_period(tables, wave):
    country, jobs = tables
    source = country.derivation_inputs('Malawi::labor::wage-job', wave=wave)
    source = source.rename(columns=lambda k: k.removeprefix('hh_'))
    assert source.index.is_unique
    served = jobs.loc[jobs.index.get_level_values('t') == wave]
    assert served.index.is_unique and not served.index.get_level_values('v').isna().any()
    assert (len(served), served.Earnings.gt(0).sum(), served.Earnings.eq(0).sum(),
            source.e25.eq(9999).sum()) == EXPECTED[wave]
    for slot, offset in [('main_12m', 0), ('secondary_12m', 14)]:
        if offset and wave == '2004-05':
            continue
        block = served.xs(slot, level='job').droplevel('v').reorder_levels(source.index.names)
        assert block.index.isin(source.index).all()
        for name, n in [('Earnings', 25 + offset), ('OtherPay', 27 + offset)]:
            for suffix, origin in [('', f'e{n}'), ('Count', f'e{n+1}a'), ('UnitCode', f'e{n+1}b')]:
                raw = pd.to_numeric(source[origin], errors='coerce').astype('Float64')
                if suffix == '':
                    assert raw.dropna().index.isin(block.index).all()
                raw = raw.reindex(block.index)
                if origin == 'e25':
                    raw = raw.mask(raw.eq(9999))
                assert block[name + suffix].astype('Float64').equals(raw)


@pytest.mark.requires_s3
def test_country_and_feature_have_all_jobs_and_only_roster_members(tables):
    country, jobs = tables
    pooled = ll.Feature('labor')(['Malawi']).droplevel('country')
    assert len(jobs) == len(pooled) == 20180
    assert jobs.index.equals(pooled.index)
    assert jobs.Earnings.astype('Float64').equals(pooled.Earnings.astype('Float64'))
    roster = country.household_roster()
    assert jobs.droplevel('job').reorder_levels(roster.index.names).index.isin(roster.index).all()
    assert jobs.Apprentice.sum() == 301
    assert jobs.JobScreenConflict.sum() == 20
    assert jobs.EmploymentStatus.isna().sum() == 7
    assert jobs.OtherPay.eq(9999).sum() == 1
    assert jobs.EarningsResponse.value_counts().to_dict() == {
        'amount': 19915, 'no-answer': 157, 'zero': 89, 'not-asked': 19}
    assert jobs.loc[jobs.index.get_level_values('t') == '2024-25',
                    'SampleComponent'].eq('IHPS').sum() == 592
