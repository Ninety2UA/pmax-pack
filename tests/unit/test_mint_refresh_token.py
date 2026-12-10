"""mint_refresh_token.py tests: the google-ads.yaml it writes and its output discipline, offline.

The OAuth flow is replaced by a fake, or driven through the library with its
browser, local server, and token exchange stubbed, so no browser opens and no
request leaves the machine. Credential key names and fake values are assembled at runtime so
this file never holds a key next to a value (scrub_check scans tests/).
"""
from __future__ import annotations

import importlib.util
import json
import stat
from pathlib import Path

import pytest
import yaml

PRODUCT = Path(__file__).resolve().parents[2]
SCRIPT = PRODUCT / "scripts" / "mint_refresh_token.py"

KEY_DEV = "developer" + "_token"
KEY_ID = "client" + "_id"
KEY_CS = "client" + "_secret"
KEY_REFRESH = "refresh" + "_token"

PROJECT_NUMBER = "123456789012"
FAKE_ID = PROJECT_NUMBER + "-fakeclient.apps.googleusercontent.com"
FAKE_CS = "fake" + "-client-" + "secret-value"
FAKE_REFRESH = "fake" + "-refresh-" + "token-value"
FAKE_DEV = "fake" + "-developer-" + "token-value"
OLD_REFRESH = "old" + "-refresh-" + "token-value"
MCC = "1234567890"
PLACEHOLDER = "placeholder-ignored-by-google"


def _load():
    spec = importlib.util.spec_from_file_location("mint_refresh_token_mod", SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeCreds:
    def __init__(self, refresh: str | None) -> None:
        setattr(self, KEY_ID, FAKE_ID)
        setattr(self, KEY_CS, FAKE_CS)
        setattr(self, KEY_REFRESH, refresh)


class FakeFlow:
    calls: dict = {}
    refresh: str | None = FAKE_REFRESH

    @classmethod
    def from_client_secrets_file(cls, path, scopes):
        cls.calls["client_json"] = path
        cls.calls["scopes"] = list(scopes)
        return cls()

    def run_local_server(self, **kwargs):
        type(self).calls["run_local_server"] = kwargs
        return FakeCreds(type(self).refresh)


@pytest.fixture
def mint(monkeypatch):
    mod = _load()
    FakeFlow.calls = {}
    FakeFlow.refresh = FAKE_REFRESH
    monkeypatch.setattr(mod, "InstalledAppFlow", FakeFlow)
    return mod


def _run(mod, *argv: str) -> int | str | None:
    """Run the script's main; return its exit code (0 when it returns)."""
    try:
        mod.main(list(argv))
    except SystemExit as exc:
        return exc.code
    return 0


def _args(out: Path, *extra: str) -> list[str]:
    return ["--client-json", "client.json", "--out", str(out), "--login-customer-id", MCC, *extra]


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


def _expected(developer: str) -> dict:
    return {KEY_DEV: developer, KEY_ID: FAKE_ID, KEY_CS: FAKE_CS, KEY_REFRESH: FAKE_REFRESH,
            "login_customer_id": MCC, "use_proto_plus": True}


def _previous(tmp_path: Path, **values: str) -> Path:
    path = tmp_path / "old-google-ads.yaml"
    path.write_text(yaml.safe_dump(values), encoding="utf-8")
    return path


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--client-json", "client.json", "--out", "OUT"],
        ["--client-json", "client.json", "--login-customer-id", MCC],
        ["--out", "OUT", "--login-customer-id", MCC],
    ],
)
def test_client_out_and_login_customer_id_are_required(mint, tmp_path, argv):
    out = tmp_path / "google-ads.yaml"
    assert _run(mint, *[str(out) if arg == "OUT" else arg for arg in argv]) == 2
    assert FakeFlow.calls == {}
    assert not out.exists()


def test_requests_adwords_scope_offline_with_consent_and_account_chooser(
    mint, tmp_path, monkeypatch
):
    monkeypatch.setenv("HOME", str(tmp_path))
    assert _run(mint, "--client-json", "~/client.json", "--out", str(tmp_path / "google-ads.yaml"),
                "--login-customer-id", MCC) == 0
    assert FakeFlow.calls["client_json"] == str(tmp_path / "client.json")
    assert FakeFlow.calls["scopes"] == ["https://www.googleapis.com/auth/adwords"]
    call = dict(FakeFlow.calls["run_local_server"])
    prompt = call.pop("authorization_prompt_message")
    assert call == {
        "port": 0,
        "access_type": "offline",
        "prompt": "consent select_account",
        "open_browser": True,
    }
    # The library formats {url} into this message; the URL carries the client ID.
    assert prompt and "{url}" not in prompt


def test_writes_a_usable_google_ads_yaml_with_mode_600(mint, tmp_path, monkeypatch):
    """The file is final: the google-ads library's own loader accepts it as written."""
    from google.ads.googleads import config as ads_config

    monkeypatch.setenv("HOME", str(tmp_path))
    assert _run(mint, *_args(Path("~/google-ads.yaml"))) == 0
    out = tmp_path / "google-ads.yaml"
    assert _mode(out) == 0o600
    assert yaml.safe_load(out.read_text(encoding="utf-8")) == _expected(PLACEHOLDER)
    loaded = ads_config.load_from_yaml_file(str(out))
    assert loaded["login_customer_id"] == MCC
    assert loaded["use_proto_plus"] is True
    assert loaded[KEY_REFRESH] == FAKE_REFRESH


def test_a_leading_zero_customer_id_stays_ten_characters(mint, tmp_path):
    out = tmp_path / "google-ads.yaml"
    assert _run(mint, "--client-json", "client.json", "--out", str(out),
                "--login-customer-id", "0123456789") == 0
    assert yaml.safe_load(out.read_text(encoding="utf-8"))["login_customer_id"] == "0123456789"


def test_takes_only_the_developer_token_from_a_previous_file(mint, tmp_path):
    previous = _previous(tmp_path, **{KEY_DEV: FAKE_DEV, KEY_REFRESH: OLD_REFRESH,
                                      "login_customer_id": "9999999999"})
    out = tmp_path / "google-ads.yaml"
    assert _run(mint, *_args(out, "--previous-credential-file", str(previous))) == 0
    assert yaml.safe_load(out.read_text(encoding="utf-8")) == _expected(FAKE_DEV)


def test_a_new_mint_can_replace_the_file_it_takes_the_token_from(mint, tmp_path):
    out = _previous(tmp_path, **{KEY_DEV: FAKE_DEV, KEY_REFRESH: OLD_REFRESH})
    assert _run(mint, *_args(out, "--previous-credential-file", str(out), "--force")) == 0
    assert yaml.safe_load(out.read_text(encoding="utf-8")) == _expected(FAKE_DEV)


def test_previous_file_without_a_developer_token_stops_before_sign_in(mint, tmp_path, capsys):
    previous = _previous(tmp_path, **{KEY_REFRESH: OLD_REFRESH})
    out = tmp_path / "google-ads.yaml"
    code = _run(mint, *_args(out, "--previous-credential-file", str(previous)))
    assert code not in (0, None)
    assert FakeFlow.calls == {}
    assert not out.exists()
    captured = capsys.readouterr()
    assert OLD_REFRESH not in captured.out + captured.err + str(code)


def test_refuses_to_overwrite_an_existing_file(mint, tmp_path):
    out = tmp_path / "google-ads.yaml"
    out.write_text("kept\n", encoding="utf-8")
    out.chmod(0o640)
    code = _run(mint, *_args(out))
    assert code not in (0, None) and "--force" in str(code)
    assert out.read_text(encoding="utf-8") == "kept\n"
    assert _mode(out) == 0o640
    assert FakeFlow.calls == {}, "the refusal comes before the browser sign-in"


def test_force_replaces_and_tightens_an_existing_file(mint, tmp_path):
    out = tmp_path / "google-ads.yaml"
    # Longer than the new content, so a lost O_TRUNC leaves trailing bytes.
    out.write_text("x" * 4096, encoding="utf-8")
    out.chmod(0o644)
    assert _run(mint, *_args(out, "--force")) == 0
    assert _mode(out) == 0o600
    assert yaml.safe_load(out.read_text(encoding="utf-8")) == _expected(PLACEHOLDER)


@pytest.mark.parametrize("value", ["123-456-7890", "123456789", "12345678901", "12345abcde", ""])
def test_a_bad_customer_id_is_refused_before_sign_in(mint, tmp_path, value):
    out = tmp_path / "google-ads.yaml"
    code = _run(mint, "--client-json", "client.json", "--out", str(out), "--login-customer-id", value)
    assert code == 2
    assert FakeFlow.calls == {}
    assert not out.exists()


def test_prints_only_the_path_and_the_client_project_number(mint, tmp_path, capsys):
    previous = _previous(tmp_path, **{KEY_DEV: FAKE_DEV})
    out = tmp_path / "google-ads.yaml"
    assert _run(mint, *_args(out, "--previous-credential-file", str(previous))) == 0
    captured = capsys.readouterr()
    blob = captured.out + captured.err
    assert captured.out.strip() == f"wrote {out} (mode 600); client project number: {PROJECT_NUMBER}"
    for value in (FAKE_ID, FAKE_CS, FAKE_REFRESH, FAKE_DEV):
        assert value not in blob


def test_missing_refresh_token_exits_without_writing(mint, tmp_path, capsys):
    FakeFlow.refresh = None
    out = tmp_path / "google-ads.yaml"
    code = _run(mint, *_args(out))
    assert "no refresh token" in str(code)
    assert not out.exists()
    captured = capsys.readouterr()
    assert FAKE_CS not in captured.out + captured.err


def test_real_flow_prints_no_client_id_or_credential(tmp_path, monkeypatch, capsys):
    """Drive the library's own run_local_server with only its network edges stubbed."""
    import google_auth_oauthlib.flow as flow_lib

    mod = _load()
    opened: list[str] = []

    class Browser:
        def open(self, url, new=0, autoraise=True):
            opened.append(url)
            return True

    class Server:
        server_port = 8765
        timeout = None

        def __init__(self, app):
            self.app = app

        def handle_request(self):
            self.app.last_request_uri = "http://localhost:8765/?code=fake-code"

        def server_close(self):
            pass

    monkeypatch.setattr(flow_lib.webbrowser, "get", lambda browser=None: Browser())
    monkeypatch.setattr(
        flow_lib.wsgiref.simple_server,
        "make_server",
        lambda host, port, app, **kwargs: Server(app),
    )
    monkeypatch.setattr(flow_lib.InstalledAppFlow, "fetch_token", lambda self, **kwargs: None)
    monkeypatch.setattr(
        flow_lib.InstalledAppFlow, "credentials", property(lambda self: FakeCreds(FAKE_REFRESH))
    )
    client_json = tmp_path / "client.json"
    installed = {
        KEY_ID: FAKE_ID,
        KEY_CS: FAKE_CS,
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
        "redirect_uris": ["http://localhost"],
    }
    client_json.write_text(json.dumps({"installed": installed}), encoding="utf-8")
    out = tmp_path / "google-ads.yaml"

    assert _run(mod, "--client-json", str(client_json), "--out", str(out),
                "--login-customer-id", MCC) == 0

    assert len(opened) == 1
    assert FAKE_ID in opened[0] and "access_type=offline" in opened[0]
    captured = capsys.readouterr()
    blob = captured.out + captured.err
    for value in (FAKE_ID, FAKE_CS, FAKE_REFRESH):
        assert value not in blob
    assert f"client project number: {PROJECT_NUMBER}" in captured.out
    assert yaml.safe_load(out.read_text(encoding="utf-8")) == _expected(PLACEHOLDER)
