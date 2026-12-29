"""GH #2220: importing the package and discovering formatters need no CFE."""
import inspect
import os
from pathlib import Path
import pickle
import subprocess
import sys


def test_cfe_waits_for_first_use_in_a_fresh_process():
    # Other tests can already have imported cfe (e.g. lsms_library.demands).
    root = Path(__file__).resolve().parents[1]
    subprocess.run(
        [sys.executable, "-m", "tests.test_gh2220_lazy_use_indices"],
        cwd=root, env={**os.environ, "PYTHONPATH": str(root), "LSMS_SKIP_AUTH": "1"},
        check=True, timeout=90,
    )


def _check_fresh_import():
    from unittest.mock import patch

    import lsms_library as ll
    from lsms_library.transformations import dummies, use_indices

    assert "cfe" not in sys.modules

    import pandas as pd
    from lsms_library.countries.Ethiopia._ import ethiopia
    from lsms_library.countries.Uganda._ import uganda

    for name, module in [("Uganda", uganda), ("Ethiopia", ethiopia)]:
        country = ll.Country(name, preload_panel_ids=False)
        assert module.use_indices is use_indices
        assert country.formatting_functions["use_indices"] is use_indices
        assert country[country.waves[0]].formatting_functions["use_indices"] is use_indices
        # The framework fingerprint also resolves imports inside functions.
        assert country._table_cache_hash("household_roster", country.waves)

    # The legacy script reads and writes at module scope.
    frame = pd.DataFrame({"i": [1], "t": [2], "m": [3]}).set_index(["i", "t", "m"])
    with patch.object(ll.tools, "get_dataframe", return_value=frame), patch.object(ll.tools, "to_parquet"):
        from lsms_library.countries.Uganda._ import regions_are_markets
    assert regions_are_markets.use_indices is use_indices
    assert pickle.loads(pickle.dumps(use_indices)) is use_indices
    assert "cfe" not in sys.modules

    result = dummies(frame.assign(kind="a"), ["m", "kind"], suffix=True)
    assert "cfe.df_utils" in sys.modules
    assert result.columns.names == ["m", "kind"]
    assert result.columns.tolist() == [("3_d", "a_d")]
    assert result.iat[0, 0] == 1


def test_use_indices_retains_the_cfe_call_contract():
    import pandas as pd
    import pytest
    from cfe.df_utils import use_indices as native
    from lsms_library.transformations import use_indices

    assert use_indices.__name__ == native.__name__
    assert inspect.signature(use_indices) == inspect.signature(native)
    frame = pd.DataFrame({"a": [1, 1], "b": [2, 3]}).set_index(["a", "b"])
    restored = pickle.loads(pickle.dumps(use_indices))
    for levels in ([], ["a"], ["b", "a"]):
        expected = native(frame, levels)
        pd.testing.assert_frame_equal(restored(frame, levels), expected)
        pd.testing.assert_frame_equal(use_indices(df=frame, idxnames=levels), expected)
    with pytest.raises(KeyError):
        use_indices(frame, ["missing"])


if __name__ == "__main__":
    _check_fresh_import()
