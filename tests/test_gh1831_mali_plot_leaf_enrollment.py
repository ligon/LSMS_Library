"""Only actual independent EHCVM plot makers enroll, never older EAC-I."""
import hashlib
from pathlib import Path

from lsms_library import country
from lsms_library.yaml_utils import load_yaml


def test_mali_plot_publication_names_only_the_stock_ehcvm_leaves():
    config = Path(country.__file__).parent / "countries/Mali"
    protocol = load_yaml(config / "_/data_scheme.yml")["Independent Wave Leaves"]["plot_features"]
    assert set(protocol) == {"make", "scripts"}
    assert protocol["make"] == country._wave_leaf_make_digest(config / "_/Makefile")
    assert set(protocol["scripts"]) == {"2018-19", "2021-22"}
    for wave, digest in protocol["scripts"].items():
        script = config / wave / "_/plot_features.py"
        assert not script.is_symlink()
        assert hashlib.sha256(script.read_bytes()).hexdigest() == digest
    for wave in ("2014-15", "2017-18"):
        assert not (config / wave / "_/plot_features.py").exists()
        assert "plot_features" not in load_yaml(config / wave / "_/data_info.yml")
