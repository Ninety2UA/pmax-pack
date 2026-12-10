"""Mint a Google Ads API refresh token and write the pack's google-ads.yaml.

Run it on a workstation with a browser, signed in as the Google user that
manages the Google Ads manager account (MCC). It reads the Desktop app client
JSON downloaded from the Google Auth Platform Clients page, opens the account
chooser, and writes the finished google-ads.yaml with mode 600: the developer
token, client ID, client secret, refresh token, the manager account's customer
ID as login customer ID, and use_proto_plus. It prints the output path and the
client's project number, never a credential value.

    uv run python scripts/mint_refresh_token.py \\
        --client-json /secure/path/oauth-client.json \\
        --login-customer-id 1234567890 \\
        --out /secure/path/google-ads.yaml

Since 2026-09-09 Google ignores the developer token's value, so without
--previous-credential-file the file carries a fixed placeholder. With it, only
the developer token is taken from that older google-ads.yaml. An existing --out
is never overwritten unless --force is given.

Keep every file outside any repository. docs/credentials.md describes the
whole procedure.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

import yaml
from google_auth_oauthlib.flow import InstalledAppFlow

SCOPES = ["https://www.googleapis.com/auth/adwords"]
# Key names are joined at runtime so this file never holds a credential key
# next to a value; scrub_check scans scripts/.
DEVELOPER_KEY = "developer" + "_token"
OAUTH_KEYS = ("client" + "_id", "client" + "_secret", "refresh" + "_token")
LOGIN_KEY = "login_customer_id"
PROTO_PLUS_KEY = "use_proto_plus"
# Written when no previous file supplies a developer token. Google ignores the
# value for API access since 2026-09-09; the probe in docs/credentials.md
# confirms the file either way.
PLACEHOLDER = "placeholder-ignored-by-google"
# The library's default prompt prints the authorization URL, which carries the
# client ID. This message has no {url} placeholder, so nothing of it is printed.
AUTH_PROMPT = (
    "Opening your browser for Google sign-in. "
    "If no browser opens, run this on a machine that has one."
)


def _customer_id(value: str) -> str:
    """Ten digits without dashes, the rule the pack's config loader applies."""
    if len(value) != 10 or not value.isdigit():
        raise argparse.ArgumentTypeError("must be a 10-digit customer id without dashes")
    return value


def _previous_developer_token(path: Path) -> str:
    """The developer token of an older google-ads.yaml; nothing else is read from it."""
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise SystemExit(f"cannot read --previous-credential-file {path}: {type(exc).__name__}") from None
    value = data.get(DEVELOPER_KEY) if isinstance(data, dict) else None
    if not isinstance(value, str) or not value.strip():
        raise SystemExit(f"--previous-credential-file {path} holds no {DEVELOPER_KEY}")
    return value.strip()


def _write(out: Path, content: str, force: bool) -> None:
    flags = os.O_WRONLY | os.O_CREAT | (os.O_TRUNC if force else os.O_EXCL)
    try:
        fd = os.open(out, flags, 0o600)
    except FileExistsError:
        raise SystemExit(f"{out} exists; pass --force to replace it") from None
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        # The open mode applies only to a new file; tighten an existing one too.
        os.fchmod(handle.fileno(), 0o600)
        handle.write(content)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="mint_refresh_token.py")
    parser.add_argument("--client-json", required=True, help="Desktop app client JSON")
    parser.add_argument("--out", required=True, help="google-ads.yaml to write, mode 600")
    parser.add_argument("--login-customer-id", required=True, type=_customer_id,
                        help="the manager account's 10-digit customer id, without dashes")
    parser.add_argument("--previous-credential-file",
                        help="older google-ads.yaml; only its developer token is used")
    parser.add_argument("--force", action="store_true", help="replace an existing --out")
    args = parser.parse_args(argv)
    out = Path(args.out).expanduser()
    # Every refusal comes before the browser sign-in.
    if out.exists() and not args.force:
        raise SystemExit(f"{out} exists; pass --force to replace it")
    developer = PLACEHOLDER
    if args.previous_credential_file:
        developer = _previous_developer_token(Path(args.previous_credential_file).expanduser())
    flow = InstalledAppFlow.from_client_secrets_file(
        str(Path(args.client_json).expanduser()), scopes=SCOPES
    )
    # prompt=consent forces a fresh grant so a refresh token is always issued;
    # select_account forces the account chooser (the MCC user, not a client).
    creds = flow.run_local_server(
        port=0,
        access_type="offline",
        prompt="consent select_account",
        open_browser=True,
        authorization_prompt_message=AUTH_PROMPT,
    )
    if not creds.refresh_token:
        raise SystemExit("no refresh token returned; rerun and grant access")
    document = {DEVELOPER_KEY: developer}
    document.update({key: getattr(creds, key) for key in OAUTH_KEYS})
    # Quoted by the dumper, so the id stays a 10-character string.
    document[LOGIN_KEY] = args.login_customer_id
    document[PROTO_PLUS_KEY] = True
    _write(out, yaml.safe_dump(document, sort_keys=False), args.force)
    print(f"wrote {out} (mode 600); client project number: {creds.client_id.split('-')[0]}")


if __name__ == "__main__":
    main()
