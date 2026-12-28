# Develop and verify

Every check runs on your machine, without Google Ads or Google Cloud
credentials.

## Local verification

```bash
uv sync --locked
make -j4 gates
```

`make gates` is the one gate list; pull-request CI and the release export run
the same target. Its parts also run alone:

| Command | Checks |
|---|---|
| `make test` | Unit tests and the SQL fixture suite, on several workers. `PMAX_TEST_WORKERS=1` runs them in one process, as `uv run pytest -q` does. |
| `make deploy-test` | The rollback rehearsal, deploy plan, live-ladder, first-run, and review harnesses on fake `gcloud` and `bq` that answer as the installed CLIs do. Each has its own target, such as `make deploy-test-rehearsal`. These targets and `make gates` refuse a variable that narrows a run, such as `U11_CASE`; run the harness file itself for that. The plan harness checks every command the ladder prints against the installed Cloud SDK. |
| `make lint` | Dataset references, the GAQL of every query against the pinned API version, and a render and parse of every manifest step, which refuses an outer join without a plain equality of its two sides, as BigQuery does. |
| `make scrub` | No deployment identifier or secret pattern in a tracked file. |

Pull-request CI uses sanitized fixtures and read-only repository permissions,
without Google Ads or GCP credentials. Before the gates it runs `make audit`,
which checks the locked packages against published advisories and needs the
network. SQL checks render and parse the manifest,
audit dependencies, and pin known partition-filter warnings. The partition
lint is advisory for documented warnings; an undocumented warning fails the
pin. The lint covers the rendered manifest SQL and the SQL the Python modules
build.

## Diagrams

Each diagram and icon is one HTML file in
[docs/diagrams/src/](diagrams/src/), exported as a PNG at twice its size. The
pictures bring their own dark ground, so the same file serves GitHub's light
and dark pages. The `<desc>` of a diagram is also its alt text in every guide.
`docs/diagrams/src/exports.sha256` records the source each PNG was exported
from. `tests/unit/test_doc_diagrams.py` fails when a source changes without a
new export, when an alt text differs from its source, or when a page links an
image that does not exist. This command writes the PNG and the record. Without a
name it exports every picture:

```bash
uv run --with playwright python docs/diagrams/src/export.py daily-run
```

It needs Chromium once: `uv run --with playwright playwright install chromium-headless-shell`.
The animated banner of the README has its own source and script in
[docs/diagrams/hero-src/](diagrams/hero-src/README.md). Diagram exports and
visual QA are part of the release review.
