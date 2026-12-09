"""The two stock livestock leaves must run the configured helper they hash."""

import ast
import hashlib
from pathlib import Path

import pytest
from pandas.testing import assert_frame_equal

from lsms_library.paths import data_root
from lsms_library.yaml_utils import load_yaml
from tests.test_gh1831_tanzania_livestock_publication import ROWS, _trace, stock


COUNTRY = Path(__file__).resolve().parents[1] / "lsms_library/countries/Tanzania"


@pytest.mark.parametrize("wave", ("2019-20", "2020-21"))
def test_livestock_uses_the_configured_country_helper(wave):
    script = COUNTRY / wave / "_/livestock.py"
    tree = ast.parse(script.read_text(encoding="utf-8"))
    bindings = {
        node.targets[0].id: node.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    assert not any(
        isinstance(node, ast.ImportFrom) and node.module == "tanzania"
        for node in tree.body
    ), f"{wave} still imports the livestock helper by module name"
    expected_path = ast.parse(
        "Path(__file__).absolute().parents[2] / '_' / 'tanzania.py'", mode="eval"
    ).body
    assert ast.dump(bindings["_COUNTRY_SOURCE"]) == ast.dump(expected_path)
    selected = bindings["livestock_for_wave"]
    assert isinstance(selected, ast.Subscript)
    assert ast.literal_eval(selected.slice) == "livestock_for_wave"
    assert ast.unparse(selected.value.func) == "get_formatting_functions"
    assert ast.unparse(selected.value.args[0]) == "_COUNTRY_SOURCE"

    registry = load_yaml(COUNTRY / "_/data_scheme.yml")
    assert registry["Independent Wave Leaves"]["livestock"]["scripts"][wave] == (
        hashlib.sha256(script.read_bytes()).hexdigest()
    )


@pytest.mark.parametrize(
    ("wave", "raw_id"), (("2019-20", "fixture-sdd"), ("2020-21", "fixture-y5"))
)
def test_configured_livestock_helper_runs_in_standalone_wave(stock, monkeypatch, wave, raw_id):
    with stock.managed(f"direct-{wave}") as country_output:
        calls = _trace(country_output, monkeypatch)
        result = stock.fresh()[wave].livestock()
        assert list(result.index.names) == ["t", "i", "animal"]
        assert list(result.index) == [(wave, raw_id, "Goats")]
        assert list(result.columns) == ["HeadCount", "HeadAcquired", "HeadSold"]
        assert list(result.itertuples(index=False, name=None)) == [ROWS[wave][1]]
        assert calls["commands"] == [f"../{wave}/_/livestock.parquet"]
        assert calls["owned"] == []
        path = data_root() / "Tanzania" / wave / "_/livestock.parquet"
        receipt = path.stat().st_ino, path.read_bytes()
        assert_frame_equal(stock.fresh()[wave].livestock(), result)
        assert (path.stat().st_ino, path.read_bytes()) == receipt
        assert calls["commands"] == [f"../{wave}/_/livestock.parquet"]
        assert not country_output.exists()
