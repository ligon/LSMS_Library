"""GH #2095. A current country sibling can claim conversion yet hold raw keys."""

from pathlib import Path
import runpy
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools as lt


SCRIPT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Uganda/_/income.py'
EARLY, LATE = '2018-19', '2019-20'


def _frame(column, rows, flagged=True):
    index = pd.MultiIndex.from_tuples([(t, i) for t, i, _ in rows], names=['t', 'i'])
    frame = pd.DataFrame({column: [value for _, _, value in rows]}, index=index)
    if flagged:
        frame.attrs['id_converted'] = True
    return frame


def _compile(monkeypatch, operands, mapping, writes):
    # The keys and amounts must come from the pre-finalize parquets (#1062).
    country = SimpleNamespace(updated_ids={LATE: mapping},
                              earnings=lambda: None, enterprise_income=lambda: None)
    monkeypatch.setattr(ll, 'Country', lambda name: country)
    monkeypatch.setattr(lt, 'get_dataframe', lambda path: operands[Path(path).stem])
    monkeypatch.setattr(lt, 'to_parquet', lambda frame, path: writes.append((path, frame)))
    runpy.run_path(str(SCRIPT))


@pytest.mark.parametrize('wage_key,firm_key,flagged', [
    ('raw', 'panel', True), ('panel', 'raw', True),
    ('raw', 'raw', True), ('panel', 'panel', True), ('raw', 'panel', False),
])
def test_walk_each_operand_before_the_household_sum(monkeypatch, wage_key, firm_key, flagged):
    wages = _frame('Earnings', [
        (EARLY, 'raw', 11.), (LATE, wage_key, 4.), (LATE, wage_key, 2.),
        (LATE, 'wages-only', 5.), (LATE, 'zero', 1.),
    ], flagged)
    firms = _frame('profits', [
        (LATE, firm_key, 3.), (LATE, firm_key, -1.), (LATE, 'firms-only', 7.),
        (LATE, 'zero', -1.),
    ], flagged)
    inputs = {'earnings': wages, 'enterprise_income': firms}
    original = {name: frame.copy() for name, frame in inputs.items()}
    writes = []
    _compile(monkeypatch, inputs, {'raw': 'panel'}, writes)
    (path, got), = writes
    assert path == '../var/income.parquet'
    expected = _frame('income', [
        (EARLY, 'raw', 11.), (LATE, 'panel', 8.),
        (LATE, 'wages-only', 5.), (LATE, 'firms-only', 7.),
    ], flagged=False)
    pd.testing.assert_frame_equal(got.sort_index(), expected.sort_index(), check_exact=True)
    for name, frame in inputs.items():
        pd.testing.assert_frame_equal(frame, original[name], check_exact=True)
        assert frame.attrs == original[name].attrs


@pytest.mark.parametrize('keys', [('raw', 'panel'), ('middle',)])
def test_unsafe_sibling_refused_before_publication(monkeypatch, keys):
    # A target which itself moves is ambiguous in isolation (#1245).
    wages = _frame('Earnings', [(LATE, key, 1.) for key in keys])
    firms = _frame('profits', [(LATE, 'inert', 2.)])
    writes = []
    with pytest.raises(lt.IdWalkError):
        _compile(monkeypatch, {'earnings': wages, 'enterprise_income': firms},
                 {'raw': 'middle', 'middle': 'panel'}, writes)
    assert not writes


@pytest.mark.parametrize('key', ['t', 'i'])
@pytest.mark.parametrize('missing', ['level', 'label'])
def test_a_key_cannot_be_guessed_from_a_country_sibling(monkeypatch, missing, key):
    wages = _frame('Earnings', [(LATE, 'raw', 1.)])
    firms = _frame('profits', [(None, 'raw', 2.)] if key == 't' else [(LATE, None, 2.)])
    if missing == 'level':
        firms = firms.droplevel(key)
    writes = []
    with pytest.raises(lt.IdWalkError, match='enterprise_income'):
        _compile(monkeypatch, {'earnings': wages, 'enterprise_income': firms},
                 {'raw': 'panel'}, writes)
    assert not writes


def test_a_walked_target_is_not_moved_again(monkeypatch):
    wages = _frame('Earnings', [(LATE, 'middle', 4.), (LATE, 'panel', 5.)])
    firms = _frame('profits', [(LATE, 'middle', 1.), (LATE, 'panel', 3.)])
    writes = []
    _compile(monkeypatch, {'earnings': wages, 'enterprise_income': firms},
             {'raw': 'middle', 'middle': 'panel'}, writes)
    (_, got), = writes
    expected = _frame('income', [(LATE, 'middle', 5.), (LATE, 'panel', 8.)], flagged=False)
    pd.testing.assert_frame_equal(got, expected, check_exact=True)
