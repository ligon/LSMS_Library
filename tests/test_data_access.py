"""Tests for the data_access module (issue #101).

Tests cover:
- DVC config parsing
- Credential probing and access level determination
- WB API key validation (mocked)
- Auto-unlock of S3 credentials via obfuscated passphrase
- permissions() caching and reset
- can_read() / can_write() convenience functions
- get_data_file() fallback chain (mocked network)
"""

from __future__ import annotations

import base64
import textwrap
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture()
def dvc_dir(tmp_path):
    """Create a realistic .dvc directory with config and encrypted creds."""
    dvc = tmp_path / ".dvc"
    dvc.mkdir()

    # DVC config with two remotes
    config_text = textwrap.dedent("""\
        [core]
            remote = ligonresearch_s3
            autostage = true
        ['remote "ligonresearch"']
            url = gdrive://1oVOdo2-oeM_LYBSe1lKSr-pm08syczdu/LSMS
            gdrive_use_service_account = true
            gdrive_service_account_json_file_path = gdrive_creds.json
        ['remote "ligonresearch_s3"']
            url = s3://dvcbucket0/LSMS
            credentialpath = s3_creds
            configpath = s3_config
    """)
    (dvc / "config").write_text(config_text)

    return dvc


@pytest.fixture(autouse=True)
def _reset_caches():
    """Reset module-level caches before each test."""
    from lsms_library.data_access import reset_permissions_cache
    reset_permissions_cache()
    yield
    reset_permissions_cache()


# ---------------------------------------------------------------------------
# _parse_dvc_remotes
# ---------------------------------------------------------------------------

class TestParseDvcRemotes:
    def test_parses_both_remotes(self, dvc_dir):
        from lsms_library.data_access import _parse_dvc_remotes

        remotes = _parse_dvc_remotes(dvc_dir)

        assert "ligonresearch" in remotes
        assert "ligonresearch_s3" in remotes
        assert remotes["ligonresearch_s3"]["url"] == "s3://dvcbucket0/LSMS"
        assert remotes["ligonresearch"]["url"].startswith("gdrive://")

    def test_returns_empty_when_no_config(self, tmp_path):
        from lsms_library.data_access import _parse_dvc_remotes

        assert _parse_dvc_remotes(tmp_path / "nonexistent") == {}

    def test_returns_credentialpath(self, dvc_dir):
        from lsms_library.data_access import _parse_dvc_remotes

        remotes = _parse_dvc_remotes(dvc_dir)
        assert remotes["ligonresearch_s3"]["credentialpath"] == "s3_creds"

    def test_returns_gdrive_cred_key(self, dvc_dir):
        from lsms_library.data_access import _parse_dvc_remotes

        remotes = _parse_dvc_remotes(dvc_dir)
        key = "gdrive_service_account_json_file_path"
        assert remotes["ligonresearch"][key] == "gdrive_creds.json"


# ---------------------------------------------------------------------------
# _check_remote_access
# ---------------------------------------------------------------------------

class TestCheckRemoteAccess:
    @pytest.fixture(autouse=True)
    def _patch_creds_path(self, dvc_dir, monkeypatch):
        """Redirect s3_creds_path() and s3_write_creds_path() into the
        temp dvc_dir so the real ~/.config/lsms_library/{s3_creds,
        s3_write_creds} don't leak into tests.  The write path uses a
        distinct filename so the user-config vs legacy-.dvc fallback
        tests stay independent."""
        import lsms_library.config as _cfg
        monkeypatch.setattr(_cfg, "s3_creds_path",
                            lambda: dvc_dir / "s3_creds")
        monkeypatch.setattr(_cfg, "s3_write_creds_path",
                            lambda: dvc_dir / "user_s3_write_creds")

    def test_s3_read_when_creds_exist(self, dvc_dir):
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "s3_creds").write_text("[default]\naws_key=foo\n")
        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) == "read"

    def test_s3_write_when_env_set(self, dvc_dir, monkeypatch):
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "s3_creds").write_text("[default]\naws_key=foo\n")
        monkeypatch.setenv("LSMS_S3_WRITE_KEY", "secret")
        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) == "write"

    def test_s3_none_when_no_creds(self, dvc_dir):
        from lsms_library.data_access import _check_remote_access

        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) is None

    def test_s3_none_when_creds_empty(self, dvc_dir):
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "s3_creds").write_text("")
        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) is None

    def test_gdrive_read_when_creds_exist(self, dvc_dir):
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "gdrive_creds.json").write_text('{"type": "service"}')
        cfg = {
            "url": "gdrive://xxx/LSMS",
            "gdrive_service_account_json_file_path": "gdrive_creds.json",
        }
        assert _check_remote_access("test_gd", cfg, dvc_dir) == "read"

    def test_gdrive_none_when_no_creds(self, dvc_dir):
        from lsms_library.data_access import _check_remote_access

        cfg = {
            "url": "gdrive://xxx/LSMS",
            "gdrive_service_account_json_file_path": "gdrive_creds.json",
        }
        assert _check_remote_access("test_gd", cfg, dvc_dir) is None

    def test_s3_write_via_aws_env_vars(self, dvc_dir, monkeypatch):
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "s3_creds").write_text("[default]\naws_key=foo\n")
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIA...")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) == "write"

    def test_s3_write_via_legacy_dvc_write_creds_file(self, dvc_dir):
        """Legacy in-tree <dvc_dir>/s3_write_creds still grants write."""
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "s3_creds").write_text("[default]\naws_key=foo\n")
        (dvc_dir / "s3_write_creds").write_text("[default]\nkey=bar\n")
        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) == "write"

    def test_s3_write_via_user_config_write_creds(self, dvc_dir):
        """Preferred user-config s3_write_creds_path() grants write,
        with no legacy <dvc_dir>/s3_write_creds present."""
        from lsms_library.data_access import _check_remote_access

        (dvc_dir / "s3_creds").write_text("[default]\naws_key=foo\n")
        # Fixture patches s3_write_creds_path() -> dvc_dir/user_s3_write_creds
        (dvc_dir / "user_s3_write_creds").write_text("[default]\nkey=bar\n")
        assert not (dvc_dir / "s3_write_creds").exists()
        cfg = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}
        assert _check_remote_access("test_s3", cfg, dvc_dir) == "write"

    def test_unknown_url_scheme_returns_none(self, dvc_dir):
        from lsms_library.data_access import _check_remote_access

        cfg = {"url": "gcs://bucket/path"}
        assert _check_remote_access("test_gcs", cfg, dvc_dir) is None


# ---------------------------------------------------------------------------
# _validate_wb_api_key (mocked network)
# ---------------------------------------------------------------------------

class TestValidateWbApiKey:
    def test_valid_key(self):
        from lsms_library.data_access import (
            _validate_wb_api_key, reset_permissions_cache,
        )
        reset_permissions_cache()

        mock_resp = MagicMock()
        mock_resp.read.return_value = b'{"result": {"found": 42}}'
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp):
            assert _validate_wb_api_key("good-key") is True

    def test_invalid_key_zero_results(self):
        from lsms_library.data_access import (
            _validate_wb_api_key, reset_permissions_cache,
        )
        reset_permissions_cache()

        mock_resp = MagicMock()
        mock_resp.read.return_value = b'{"result": {"found": 0}}'
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp):
            assert _validate_wb_api_key("bad-key") is False

    def test_network_error_returns_false(self):
        from lsms_library.data_access import (
            _validate_wb_api_key, reset_permissions_cache,
        )
        reset_permissions_cache()

        with patch("urllib.request.urlopen", side_effect=OSError("timeout")):
            assert _validate_wb_api_key("any-key") is False

    def test_caches_result(self):
        from lsms_library.data_access import (
            _validate_wb_api_key, reset_permissions_cache,
        )
        reset_permissions_cache()

        mock_resp = MagicMock()
        mock_resp.read.return_value = b'{"result": {"found": 1}}'
        mock_resp.__enter__ = lambda s: s
        mock_resp.__exit__ = MagicMock(return_value=False)

        with patch("urllib.request.urlopen", return_value=mock_resp) as m:
            assert _validate_wb_api_key("key") is True
            assert _validate_wb_api_key("key") is True
            # Only one network call despite two invocations
            assert m.call_count == 1


# ---------------------------------------------------------------------------
# _auto_unlock_s3
# ---------------------------------------------------------------------------

class TestAutoUnlockS3:
    @pytest.fixture(autouse=True)
    def _patch_creds_path(self, dvc_dir, monkeypatch):
        """Redirect s3_creds_path() to the temp dvc_dir so tests stay
        self-contained and don't touch ~/.config/lsms_library/."""
        import lsms_library.config as _cfg
        monkeypatch.setattr(_cfg, "s3_creds_path",
                            lambda: dvc_dir / "s3_creds")

    def test_returns_true_when_creds_already_exist(self, dvc_dir):
        from lsms_library.data_access import _auto_unlock_s3

        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        assert _auto_unlock_s3(dvc_dir) is True

    def test_returns_false_when_no_gpg_file(self, dvc_dir):
        from lsms_library.data_access import _auto_unlock_s3

        assert _auto_unlock_s3(dvc_dir) is False

    def test_decrypts_and_writes_creds(self, dvc_dir):
        """Use the real gpg binary to create an encrypted fixture,
        then verify _auto_unlock_s3 decrypts it."""
        import subprocess

        passphrase = base64.b64decode("QnVubnkgbXVmZmlu").decode()
        plaintext = "[default]\naws_access_key_id = TESTKEY\n"

        # Encrypt with gpg
        result = subprocess.run(
            ["gpg", "--batch", "--yes", "--passphrase-fd", "0",
             "--symmetric", "--cipher-algo", "AES256",
             "--output", str(dvc_dir / "s3_reader_creds.gpg")],
            input=(passphrase + "\n").encode() + plaintext.encode(),
            capture_output=True,
        )
        if result.returncode != 0:
            pytest.skip(f"gpg encryption failed: {result.stderr.decode()}")

        from lsms_library.data_access import _auto_unlock_s3

        assert _auto_unlock_s3(dvc_dir) is True
        creds = (dvc_dir / "s3_creds").read_text()
        assert "TESTKEY" in creds

    def test_returns_false_on_bad_gpg_file(self, dvc_dir):
        from lsms_library.data_access import _auto_unlock_s3

        (dvc_dir / "s3_reader_creds.gpg").write_bytes(b"not a gpg file")
        assert _auto_unlock_s3(dvc_dir) is False


# ---------------------------------------------------------------------------
# permissions / can_read / can_write
# ---------------------------------------------------------------------------

class TestPermissions:
    @pytest.fixture(autouse=True)
    def _patch_creds_path(self, dvc_dir, monkeypatch):
        """Redirect s3_creds_path() and s3_write_creds_path() into the
        temp dvc_dir so the real ~/.config/lsms_library/{s3_creds,
        s3_write_creds} don't leak into tests.  The write path uses a
        distinct filename so the user-config vs legacy-.dvc fallback
        tests stay independent."""
        import lsms_library.config as _cfg
        monkeypatch.setattr(_cfg, "s3_creds_path",
                            lambda: dvc_dir / "s3_creds")
        monkeypatch.setattr(_cfg, "s3_write_creds_path",
                            lambda: dvc_dir / "user_s3_write_creds")

    def test_s3_read_without_wb_key(self, dvc_dir, monkeypatch):
        """RA scenario: S3 creds exist but no WB API key."""
        from lsms_library import data_access

        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        perms = data_access.permissions()
        assert "ligonresearch_s3" in perms
        assert perms["ligonresearch_s3"] == "read"
        assert "wb_api" not in perms

    def test_wb_api_without_s3(self, dvc_dir, monkeypatch):
        """User has WB key but no S3 creds and auto-unlock is blocked."""
        from lsms_library import data_access

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: "test-key")
        # Mock validation to succeed
        monkeypatch.setattr(data_access, "_validate_wb_api_key",
                            lambda k: True)
        # auto_unlock will fail (no gpg file), that's fine
        monkeypatch.setattr(data_access, "_auto_unlock_s3",
                            lambda dvc_dir=None: False)

        perms = data_access.permissions()
        assert perms.get("wb_api") == "read"
        # S3 not accessible because auto-unlock failed and no creds on disk
        assert "ligonresearch_s3" not in perms

    def test_wb_key_triggers_auto_unlock(self, dvc_dir, monkeypatch):
        """Valid WB key auto-unlocks S3 so both appear in permissions."""
        from lsms_library import data_access

        (dvc_dir / "s3_creds").write_text("")  # empty = not yet unlocked
        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: "test-key")
        monkeypatch.setattr(data_access, "_validate_wb_api_key",
                            lambda k: True)

        # Simulate successful auto-unlock writing the creds file
        def fake_unlock(d=None):
            (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
            return True
        monkeypatch.setattr(data_access, "_auto_unlock_s3", fake_unlock)

        perms = data_access.permissions()
        assert perms.get("wb_api") == "read"
        assert perms.get("ligonresearch_s3") == "read"

    def test_cache_is_used(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        p1 = data_access.permissions()
        # Mutate the returned copy -- should not affect cache
        p1["hacked"] = "yes"
        p2 = data_access.permissions()
        assert "hacked" not in p2

    def test_reset_clears_cache(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        p1 = data_access.permissions()

        # Now add creds and reset
        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        data_access.reset_permissions_cache()

        p2 = data_access.permissions()
        assert "ligonresearch_s3" in p2


class TestCanReadWrite:
    @pytest.fixture(autouse=True)
    def _patch_creds_path(self, dvc_dir, monkeypatch):
        """Hermetic creds paths: without this, the real
        ~/.config/lsms_library/s3_write_creds (populated on dev
        machines) leaks in and flips can_write() to True."""
        import lsms_library.config as _cfg
        monkeypatch.setattr(_cfg, "s3_creds_path",
                            lambda: dvc_dir / "s3_creds")
        monkeypatch.setattr(_cfg, "s3_write_creds_path",
                            lambda: dvc_dir / "user_s3_write_creds")

    def test_can_read_true(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        assert data_access.can_read("ligonresearch_s3") is True
        assert data_access.can_write("ligonresearch_s3") is False

    def test_can_write_true(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        monkeypatch.setenv("LSMS_S3_WRITE_KEY", "secret")
        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        assert data_access.can_read("ligonresearch_s3") is True
        assert data_access.can_write("ligonresearch_s3") is True

    def test_absent_resource(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        assert data_access.can_read("nonexistent") is False
        assert data_access.can_write("nonexistent") is False


# ---------------------------------------------------------------------------
# push_to_cache
# ---------------------------------------------------------------------------

class TestPushToCache:
    @pytest.fixture(autouse=True)
    def _patch_creds_path(self, dvc_dir, monkeypatch):
        """Hermetic creds paths, as in TestCanReadWrite.  Since GH #1064 the
        in-tree ``<dvc_dir>/s3_creds`` is not read access; only
        ``config.s3_creds_path()`` is.  Without this redirect these tests
        passed only where a real ``~/.config/lsms_library/s3_creds`` exists,
        and failed on CI's fresh runner (``LSMS_SKIP_AUTH=1``, no
        credentials).  The writer path keeps its ``$LSMS_S3_WRITE_CREDS``
        precedence, which one test sets; the writer env rungs are cleared so
        a developer's own keys cannot pass a test that sets none."""
        import os
        import lsms_library.config as _cfg
        monkeypatch.setattr(_cfg, "s3_creds_path",
                            lambda: dvc_dir / "s3_creds")
        monkeypatch.setattr(
            _cfg, "s3_write_creds_path",
            lambda: Path(os.environ["LSMS_S3_WRITE_CREDS"])
            if os.environ.get("LSMS_S3_WRITE_CREDS")
            else dvc_dir / "user_s3_write_creds")
        for var in ("LSMS_S3_WRITE_KEY", "LSMS_S3_WRITE_KEY_ID",
                    "LSMS_S3_WRITE_CREDS",
                    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            monkeypatch.delenv(var, raising=False)

    def test_rejects_nonexistent_file(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR",
                            dvc_dir.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        assert data_access.push_to_cache("Foo/2020/Data/bar.dta") is False

    def test_rejects_without_write_perms(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        # Create the file but only grant read access
        countries = dvc_dir.parent
        data_dir = countries / "Foo" / "2020" / "Data"
        data_dir.mkdir(parents=True)
        (data_dir / "bar.dta").write_bytes(b"fake data")
        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR", countries)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        assert data_access.push_to_cache("Foo/2020/Data/bar.dta") is False

    def test_calls_dvc_add_and_push(self, dvc_dir, monkeypatch):
        from lsms_library import data_access
        from unittest.mock import call

        countries = dvc_dir.parent
        data_dir = countries / "Foo" / "2020" / "Data"
        data_dir.mkdir(parents=True)
        target = data_dir / "bar.dta"
        target.write_bytes(b"fake data")
        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        monkeypatch.setenv("LSMS_S3_WRITE_KEY", "secret")

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR", countries)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        # Mock the dvc runner to simulate success.  NOT subprocess.run:
        # `_run_dvc` uses Popen so a timeout can terminate the child
        # gracefully and clean up the lock it would otherwise orphan.
        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stderr = ""
        # Isolate from S3 writer-cred injection (covered separately); this
        # test exercises the dvc add -> push sequence.
        import contextlib
        monkeypatch.setattr(data_access, "_s3_writer_credentialpath",
                            lambda *a, **k: contextlib.nullcontext())

        with patch.object(data_access, "_run_dvc",
                          return_value=mock_result) as mock_run:
            assert data_access.push_to_cache("Foo/2020/Data/bar.dta") is True

            # Should have called dvc add then dvc push
            assert mock_run.call_count == 2
            add_call = mock_run.call_args_list[0]
            push_call = mock_run.call_args_list[1]
            assert "add" in add_call[0][0]
            assert "push" in push_call[0][0]

    def test_skips_dvc_add_when_disabled(self, dvc_dir, monkeypatch):
        from lsms_library import data_access

        countries = dvc_dir.parent
        data_dir = countries / "Foo" / "2020" / "Data"
        data_dir.mkdir(parents=True)
        (data_dir / "bar.dta").write_bytes(b"fake data")
        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")
        monkeypatch.setenv("LSMS_S3_WRITE_KEY", "secret")

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR", countries)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        # Isolate from S3 writer-cred injection (covered separately).
        import contextlib
        monkeypatch.setattr(data_access, "_s3_writer_credentialpath",
                            lambda *a, **k: contextlib.nullcontext())

        mock_result = MagicMock()
        mock_result.returncode = 0
        with patch.object(data_access, "_run_dvc",
                          return_value=mock_result) as mock_run:
            assert data_access.push_to_cache(
                "Foo/2020/Data/bar.dta", dvc_add=False) is True
            # Only push, no add
            assert mock_run.call_count == 1
            assert "push" in mock_run.call_args_list[0][0][0]

    def test_push_injects_s3_writer_credentialpath(
            self, dvc_dir, tmp_path, monkeypatch):
        """push_to_cache temporarily points credentialpath at the writer
        creds for an S3 remote, then restores .dvc/config.local."""
        from lsms_library import data_access

        countries = dvc_dir.parent
        data_dir = countries / "Foo" / "2020" / "Data"
        data_dir.mkdir(parents=True)
        (data_dir / "bar.dta").write_bytes(b"fake data")
        (dvc_dir / "s3_creds").write_text("[default]\nkey=val\n")

        writer = tmp_path / "s3_write_creds"
        writer.write_text("[default]\naws_access_key_id = AK\n"
                          "aws_secret_access_key = SK\n")
        monkeypatch.setenv("LSMS_S3_WRITE_CREDS", str(writer))
        monkeypatch.setenv("LSMS_S3_WRITE_KEY", "secret")  # _check_write_access

        monkeypatch.setattr(data_access, "_COUNTRIES_DIR", countries)
        monkeypatch.setattr("lsms_library.config.microdata_api_key",
                            lambda: None)

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stderr = ""
        with patch.object(data_access, "_run_dvc",
                          return_value=mock_result) as mock_run:
            assert data_access.push_to_cache(
                "Foo/2020/Data/bar.dta",
                remote="ligonresearch_s3", dvc_add=False) is True

        cmds = [c[0][0] for c in mock_run.call_args_list]
        modify = [c for c in cmds if "remote" in c and "modify" in c]
        assert modify, f"expected a `dvc remote modify` call, got {cmds}"
        assert "credentialpath" in modify[0]
        assert str(writer) in modify[0]
        # config.local was absent before and must be restored to absent.
        assert not (dvc_dir / "config.local").exists()


class TestUnpushedBlobs:
    def test_parses_cloud_status_json(self, monkeypatch):
        from lsms_library import data_access

        result = MagicMock()
        result.stdout = ('{"Uganda/2013-14/Data/x.dta.dvc": [{"new": "x"}], '
                         '"Uganda/2015-16/Data/y.dta.dvc": [{"new": "y"}]}')
        result.stderr = ""
        monkeypatch.setattr(data_access, "_run_dvc_with_lock_retry",
                            lambda *a, **k: result)
        out = data_access.unpushed_blobs()
        assert out == ["Uganda/2013-14/Data/x.dta.dvc",
                       "Uganda/2015-16/Data/y.dta.dvc"]

    def test_empty_when_in_sync(self, monkeypatch):
        from lsms_library import data_access

        result = MagicMock()
        result.stdout = ""  # dvc prints nothing when the remote is in sync
        result.stderr = ""
        monkeypatch.setattr(data_access, "_run_dvc_with_lock_retry",
                            lambda *a, **k: result)
        assert data_access.unpushed_blobs() == []


# ---------------------------------------------------------------------------
# config.py
# ---------------------------------------------------------------------------

class TestConfig:
    def test_env_var_takes_precedence(self, monkeypatch):
        from lsms_library import config as cfg

        monkeypatch.setenv("MICRODATA_API_KEY", "from-env")
        assert cfg.microdata_api_key() == "from-env"

    def test_config_file_fallback(self, tmp_path, monkeypatch):
        from lsms_library import config as cfg

        # Clear env
        monkeypatch.delenv("MICRODATA_API_KEY", raising=False)

        # Write a config file
        config_file = tmp_path / "config.yml"
        config_file.write_text("microdata_api_key: from-file\n")

        # Patch config file location and clear the lru_cache
        monkeypatch.setattr(cfg, "_config_file", lambda: config_file)
        cfg._load_config.cache_clear()

        assert cfg.microdata_api_key() == "from-file"

        # Clean up cache
        cfg._load_config.cache_clear()

    def test_returns_none_when_absent(self, tmp_path, monkeypatch):
        from lsms_library import config as cfg

        monkeypatch.delenv("MICRODATA_API_KEY", raising=False)
        monkeypatch.setattr(cfg, "_config_file",
                            lambda: tmp_path / "nope.yml")
        cfg._load_config.cache_clear()

        assert cfg.microdata_api_key() is None

        cfg._load_config.cache_clear()

    def test_data_dir_env_var(self, monkeypatch):
        from lsms_library import config as cfg

        monkeypatch.setenv("LSMS_DATA_DIR", "/custom/path")
        assert cfg.data_dir() == "/custom/path"


# ---------------------------------------------------------------------------
# GH #1064 (ruling 2026-12-21): the in-tree reader rung is gone; the in-tree
# writer rungs stay, as the acquisition exception.
# ---------------------------------------------------------------------------

class TestGH1064CredentialMatrix:
    """Every combination of reader and writer credential locations.

    ``user`` is ``config.s3_creds_path()``, the file ``DVCFileSystem`` is
    handed; ``intree`` is ``<dvc_dir>/s3_creds``, named by the remote's own
    ``credentialpath``, which no read opens.  Write is reported only beside
    read (``"write"`` also answers ``can_read``)."""

    CFG = {"url": "s3://dvcbucket0/LSMS", "credentialpath": "s3_creds"}

    @pytest.fixture(autouse=True)
    def _paths(self, dvc_dir, tmp_path, monkeypatch):
        import lsms_library.config as _cfg
        user = tmp_path / "user_config"
        user.mkdir()
        monkeypatch.setattr(_cfg, "s3_creds_path", lambda: user / "s3_creds")
        monkeypatch.setattr(_cfg, "s3_write_creds_path", lambda: user / "s3_write_creds")
        for var in ("LSMS_S3_WRITE_KEY", "LSMS_S3_WRITE_KEY_ID",
                    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            monkeypatch.delenv(var, raising=False)
        self.user, self.dvc = user, dvc_dir

    def _write(self, reader, writer, env=False, monkeypatch=None):
        creds = "[default]\naws_access_key_id = k\naws_secret_access_key = s\n"
        if reader:
            (self.user if reader == "user" else self.dvc).joinpath("s3_creds").write_text(creds)
        if writer:
            (self.user if writer == "user" else self.dvc).joinpath("s3_write_creds").write_text(creds)
        if env:
            monkeypatch.setenv("LSMS_S3_WRITE_KEY", "secret")

    @pytest.mark.parametrize("reader,writer,env,expected", [
        (None, None, False, None),
        ("intree", None, False, None),        # was "read" before #1064
        ("user", None, False, "read"),
        ("user", "user", False, "write"),
        ("user", "intree", False, "write"),   # the in-tree writer rung, kept
        ("user", None, True, "write"),
        ("intree", "intree", False, None),    # a writer alone reports nothing
        ("intree", None, True, None),
        (None, "user", True, None),
    ])
    def test_access_level(self, reader, writer, env, expected, monkeypatch):
        from lsms_library.data_access import _check_remote_access
        self._write(reader, writer, env, monkeypatch)
        assert _check_remote_access("ligonresearch_s3", self.CFG, self.dvc) == expected

    def test_permissions_agree_with_the_reader(self, monkeypatch):
        """permissions() / can_read() report no S3 access on in-tree creds alone."""
        from lsms_library import data_access
        self._write("intree", None)
        monkeypatch.setattr(data_access, "_COUNTRIES_DIR", self.dvc.parent)
        monkeypatch.setattr("lsms_library.config.microdata_api_key", lambda: None)
        assert "ligonresearch_s3" not in data_access.permissions()
        assert not data_access.can_read("ligonresearch_s3")
        data_access.reset_permissions_cache()
        self._write("user", None)
        assert data_access.permissions()["ligonresearch_s3"] == "read"

    def test_the_intree_writer_rung_still_resolves_a_push_credential(self):
        from lsms_library.data_access import _resolve_write_credentialpath
        self._write(None, "intree")
        path, is_temp = _resolve_write_credentialpath(self.dvc)
        assert path == self.dvc / "s3_write_creds" and is_temp is False
        self._write(None, "user")
        path, _ = _resolve_write_credentialpath(self.dvc)
        assert path == self.user / "s3_write_creds"      # the user file wins
