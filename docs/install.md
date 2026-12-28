# Install the pack

<img src="diagrams/section-release.png" width="72" height="72" alt="">

A first install is one launch and one approval. You prepare a Google Ads
credential and a settings file, start one command, read what it proved, and
approve. Then the pack runs every night by itself.

Run every command on this page from the product root of a checkout of this
release. `deploy/deploy.sh` is the deployment ladder: it runs its phases 00 to
95 on every invocation, in number order up to 80 and then 90, 88, 85, 89 and
95, so that every proof comes before the stop in phase 85. It also stops at the
first phase that needs you.
Phases 70 and 75 start new runs of the Job on every invocation, so plan for
each invocation to last at least as long as those runs.

The single launch has not run against a live Google Cloud project yet. Its tests
run on stand-ins for `gcloud` and `bq`.

To move a running deployment to a newer release, use the
[upgrade guide](upgrade.md). It builds on the inputs and rules of this page.

## Before you start

You need:

- Python 3.12 through `uv`, the Google Cloud CLI with `bq`, and the Docker CLI
  with buildx. Phase 00 stops if `gcloud`, `bq`, `uv` or `docker` is missing.
  By default, phase 50 builds the image in Cloud Build, and the Docker CLI only
  inspects the published image. The opt-in `PMAX_BUILD_MODE=local` builds
  locally and needs a local Docker engine.
- An existing Google Cloud project with billing enabled, the label `app=pmax`,
  an organization above it (directly or through folders), and the
  organization policy `iam.disableServiceAccountKeyCreation` enforced. Phase
  00 also reads the policy `iam.allowedPolicyMemberDomains` and refuses when
  it cannot read it or when it denies every member. No phase creates a project
  or links billing.
- The Cloud Run region `europe-west1`. The ladder refuses any other region.
- A Google Ads credential file, kept outside the repository (next section).
  Phase 00 probes every account with it before phase 10 enables any API, so the
  Google Ads API and the project's access level must be in place first.
- A Cloud Monitoring notification channel that already exists and sends email you
  can read during the launch, because you confirm an alert email before you
  approve. No phase creates a channel; every alert goes to it.
- The measured per-user daily query quota, in MiB, from
  [Measure and prove the query quota](../deploy/iam.md#measure-and-prove-the-query-quota).
  Phase 45 sets it and refuses to guess one.

## Google Ads credential prerequisites

The pack calls the Google Ads API with a `google-ads.yaml` file. Three pieces
make it work:

<p align="center">
<img src="diagrams/credential-pieces.png" width="960" alt="The pack's own Cloud project holds the access level and the Desktop OAuth client, which works at that level. The client, the refresh token of the person who manages the ads accounts and the manager ID go into google-ads.yaml. The install stores it as one Secret Manager version, and the Cloud Run Job reads that version.">
</p>

- **An access level**, held by the pack's own Cloud project. Since 2026-09-09
  Google grants it to the project that owns the OAuth client, not to a developer
  token. Enabling the Google Ads API starts the project at Test, which reaches
  test accounts only. Reporting on your own accounts needs Explorer, which
  allows 2,880 operations a day and is reviewed automatically; with the
  default 90-day window the pack uses 47 operations per account per night.
- **An OAuth client** of type Desktop app, created in that same project. A client
  borrowed from another project brings that project's access level along, and
  it stops working when that project is shut down.
- **A refresh token**: the consent of the Google user who manages your manager
  account (MCC), minted through that client with `scripts/mint_refresh_token.py`.
  The script writes the finished `google-ads.yaml`.

The consent screen is either Internal, for users in your own organization with
no publishing or verification step, or External with publishing status In
production. Set `PMAX_OAUTH_PUBLISHING_STATUS` to `internal` or `production` to
match. Basic access, for more than 2,880 operations a day, needs an External app
with a verified brand.

The [credential guide](credentials.md) explains the access levels with
three worked cases and walks through every console and terminal step.

## Configure and preview

Start with [config/example.yaml](../config/example.yaml). Configuration uses
string dataset identifiers and explicit principals:

```yaml
storage: window
reporting_window_days: 90
cohort_days: [0, 1, 3, 5, 7, 14, 30]
restatement_margin_days: 7
env: prod
datasets:
  reporting: "pmax_reporting"
  reporting_verify: "pmax_reporting_verify"
editors:
  - "user:editor@example.com"
looker_service_agents: [] # Populate with the service agent from each editor organization.
```

The excerpt is not a complete deployable config. The [Looker guide](looker.md)
explains how to obtain the organization-specific agent principals and grant
editor access before editing a data source. The pack has no personal-credentials
mode. Phase 00 refuses the config unless:

- `deployment.project` is the project you deploy to, and `deployment.region`
  is `europe-west1`;
- `buckets.config_bucket` is the bucket named in the config URI below, and
  `buckets.report_bucket` is set;
- `accounts` lists every account explicitly, with `bulk_expansion: false`;
- `timezone_override` names the deployment timezone;
- `storage` is set, on an upgrade (a first install defaults to `window`).

Phase 40 also needs at least one entry in `editors`, each starting with
`user:`, and at least one in `looker_service_agents`, each starting with
`serviceAccount:`.

Set the inputs once per shell. The two members and the publishing status are
described under [Bootstrap inputs](../deploy/iam.md#bootstrap-inputs); the
operator member must start with `user:` or `serviceAccount:`, never `group:`.
The notification channel is the full resource name of the channel the alerts
go to; `gcloud beta monitoring channels list` prints it. The query quota is
the measured value from [Before you start](#before-you-start): `--plan` passes without it, and a live
phase 45 refuses without it. The probe expiry is a UTC time in the future, late
enough to cover the launch and its wait for your approval. Keep the same expiry when you launch again:

```bash
export PROJECT="your-gcp-project-id"
export REGION="europe-west1"
export CONFIG_URI="gs://your-config-bucket/deployment.yaml"
export CONFIG_FILE="/secure/path/deployment.yaml"
export CREDENTIAL_FILE="/secure/path/google-ads.yaml"
export PMAX_DEPLOYER_MEMBER='user:deployer@example.invalid'
export PMAX_OPERATOR_MEMBER='user:operator@example.invalid'
export PMAX_OAUTH_PUBLISHING_STATUS='production'
export PMAX_NOTIFICATION_CHANNEL='projects/your-gcp-project-id/notificationChannels/CHANNEL_ID'
export PMAX_CI_DAILY_QUERY_QUOTA_MIB='MEASURED_MIB_PER_DAY'
export PMAX_LOOKER_PROBE_EXPIRES_AT='YYYY-MM-DDTHH:MM:SSZ'
```

Sign in fresh right before each invocation, with the same operator account
for the CLI and for Application Default Credentials. A launch must not stop halfway at
a sign-in prompt:

```bash
unset CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT GOOGLE_APPLICATION_CREDENTIALS
gcloud config unset auth/impersonate_service_account --quiet
gcloud auth login --force
gcloud auth application-default login \
  --scopes=https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/userinfo.email
```

Preview the ladder. A first install passes the local config file; an upgrade
reads the config object, passes `--upgrade` instead and names the anchor
checkout (see the [upgrade guide](upgrade.md)), without which phase 00 stops:

```bash
# First install
bash deploy/deploy.sh \
  --project "$PROJECT" \
  --region "$REGION" \
  --config-uri "$CONFIG_URI" \
  --config-file "$CONFIG_FILE" \
  --credential-file "$CREDENTIAL_FILE" \
  --plan

# Upgrade
PMAX_ANCHOR_CHECKOUT=/path/to/anchor-checkout/product-root \
bash deploy/deploy.sh \
  --project "$PROJECT" \
  --region "$REGION" \
  --config-uri "$CONFIG_URI" \
  --credential-file "$CREDENTIAL_FILE" \
  --upgrade --plan
```

`--plan` runs read-only target checks and resolves the ladder generation
without writing it. Its output lists configured principals, including editor
addresses, so keep it private and never commit it.
A live phase creates a resource only when a read proved it absent, and a
refused or failed read stops it. The exceptions are phase 10, which enables
every API when it cannot list the enabled ones, and phase 45, which writes the
quota override when it cannot read the current value. A first deployment
stopped halfway can be resumed.

## Rules for every live invocation

These rules hold for a first install and for an upgrade. The picture shows an
upgrade. A first install takes the same steps, with nothing to migrate and no
earlier release to go back to.

<p align="center">
<img src="diagrams/upgrade-sequence.png" width="960" alt="You start one launch. It pauses the nights, migrates, rebuilds and publishes, then proves the numbers, the alert and the way back, and stops at phase 85. You approve with one signed review and one note that the alert email came. The same launch then applies the retention and switches the nights back on. Without an approval in time it ends by itself and the nights stay paused.">
</p>

### Phases you confirm

The human-run phases are 10, 40, 45, 55, 68, 85, 89 and 95. On a terminal
the ladder asks you to type `yes` before each one except 85, unless
`PMAX_CONFIRMED_PHASES` already lists it. Without a terminal, it runs one
(again except 85) only when the operator's own `PMAX_CONFIRMED_PHASES` lists
it by name, for example `10-apis,40-iam,45-wif,55-invoker,68-migration`;
otherwise it stops there. The variable applies to one command, so write the
whole list on every invocation. On a terminal, leave `95-resume` out of it:
phase 95 asks about the alert email at its own prompt, and phase 00 refuses
the entry there.

### The stop

Phase 85 is the one stop. By then the launch has made every proof, and it has
not yet done anything that needs your yes. It prints which run is live, what was proved, which
tables get or lose an expiry and what that deletes, the two executions of the
alert drill, and the time the launch ends. On a terminal it asks for the path of your
signed review. Without a terminal it waits for two files in
`deployments/<project>/operator/`, a folder it makes at the stop. It waits
four hours, or `PMAX_OPERATOR_WAIT_MINUTES`, and never past 23:55 UTC of the
day the launch started.

### Who approves

Only the operator signs, after reading the stop. The ladder writes neither
file. A launch accepts only files that name its own run and its own drill, so
a repeated launch needs new ones. `PMAX_SIGNED_REVIEW`,
`PMAX_ALERT_CONFIRMED` and `PMAX_SKIPPED_ALERT_SILENT` in the environment are
refused. Never list `85-review`, and never use `--yes`; the ladder refuses
both.

The wait counts only when both `89-retention` and `95-resume` are listed.
With one of them missing, a launch without a terminal makes every proof, shows
its stop and ends there. Use that to see the stop: neither the retention
change nor the resume runs.

### While a launch runs

A launch stays inside one UTC day, holds a lock on the records folder, and
reads the Job, the config object, the Scheduler, both alert policies and the
product folder again before the stop, before the retention change and before
the resume. A difference ends it. So until the launch has ended, start no
second launch, change none of these by hand, commit nothing under the product
folder and change no file of it outside `deployments/<project>/`.

### The delete rule of the build bucket

Phase 20 switches on the build bucket's 30-day delete rule for `source/` only
when the operator's `PMAX_CONFIRMED_PHASES` holds `20-build-lifecycle`, even on
a terminal; otherwise it prints what it left out and goes on.

### The retention value

Every launch needs `PMAX_NOTIFICATION_CHANNEL` and
`PMAX_RETENTION_CONFIRMED`. Only the operator sets the second, to the exact
value phase 00 prints in its line
`Storage mode: <mode>; PMAX_RETENTION_CONFIRMED=<value>`: the reporting
window plus one day in `window` mode, or `never` in `incremental` mode. The
preview prints that line too.

### A second launch and its image

Without `PMAX_IMAGE_REF`, a later invocation of an unfinished ladder reuses
the image an earlier one built, as long as the product folder's committed
tree at `HEAD` is the one the unfinished generation started with, and that
generation started at most seven days ago. Otherwise it refuses and names
`PMAX_FORCE_BUILD=1`. On an upgrade the same
age and tree check holds for an image `PMAX_IMAGE_REF` names. An upgrade also
builds and deploys only from committed build inputs: the Dockerfile and its ignore files, `pyproject.toml`, `uv.lock`,
`README.md`, `LICENSE`, `NOTICE`, `src/`, `deploy/` and the two checkers in
`scripts/`. A changed, staged, untracked or ignored file among them stops
the launch before phase 25 pauses the Scheduler, and again in phase 50; the
records folder, the docs and the tests are not read. When an upgrade stopped
after phase 25 and before phase 50 bound an image, the next launch may name
one in `PMAX_IMAGE_REF`: it passes the same checks and phase 50 binds it to
that generation once.

## First install

1. Work through the [credential guide](credentials.md) in its order:
   enable the Google Ads API in the pack's project and get Explorer access,
   create the OAuth client, then write the credential file with
   `scripts/mint_refresh_token.py`. Create the notification channel and
   measure the query quota.
2. Write the config, set the inputs, sign in fresh, and read the first-install
   preview above.
3. Launch early in the UTC day, with stdin closed and detached, so that neither
   a prompt nor a closed window ends it:

   ```bash
   PMAX_RETENTION_CONFIRMED='<value phase 00 prints>' \
   PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration,89-retention,95-resume \
   nohup bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --config-file "$CONFIG_FILE" \
     --credential-file "$CREDENTIAL_FILE" </dev/null >"$HOME/pmax-launch.log" 2>&1 &
   ```

   First it enables the APIs and creates the datasets, buckets, secret version
   and IAM. It builds and deploys the image, creates the Scheduler job and pauses
   it. Then, in this order:

   - Phase 65 uploads the config to `$CONFIG_URI`.
   - Phase 68 has nothing to migrate on a first install, but it is a human-run
     phase and still needs its entry.
   - Phase 70 runs the first `run`. On an `incremental` deployment it repeats the
     `run` until the backfill has nothing pending (at most
     `PMAX_FIRST_RUN_MAX_EXECUTIONS` executions, 3 by default) and then rebuilds
     the history.
   - Phase 75 is the lease drill.
   - Phase 80 runs live parity on this machine for the first configured account
     and the run day; `PMAX_PARITY_ACCOUNT` and `PMAX_PARITY_DATE` name others.
   - Phase 90 creates the failed-job and missed-run alert policies and starts one
     execution that fails on purpose.
   - Phase 88 rehearses the candidate and its retention on the verification
     datasets. A first install has no earlier release to roll back to.

   When this launch stops before phase 85, fix the cause and launch again. Leave
   out `--config-file` once phase 65 has uploaded the config, because phase 00
   refuses the flag when the object exists. The same holds when the launch
   stopped in phase 65 after the upload. Phase 30 then takes the secret version
   phase 65 saved in `deployment-pending.json`, but only when the config object
   has the sha256 saved with it, and phase 65 writes the deployment record.
4. Read the stop. Follow the log with `tail -f "$HOME/pmax-launch.log"` until it
   prints `STOP`; the same text is in
   `deployments/<project>/launches/<start>/stop.txt`. Open both reports it
   names and check the parity result and the list of expiry changes. Then look
   for the email of the `pMax pack failed job` policy about the execution that
   failed on purpose. No failed-job email may come for the skipped execution of
   the lease drill. The missed-run alert may email you around the same time; see
   [Alerts](run-and-monitor.md#alerts).
5. Approve by writing the two files into `deployments/<project>/operator/`.
   The stop prints both with the values filled in:

   - `signed-review.yaml`: seven fields, as in `deploy/review-template.yaml`.
     Set `reviewed_at` to the current UTC time, and write `decision: GO` only
     when the stop and the reports are what you expect.
   - `alert-confirmation.txt`: three lines, as in
     `deploy/alert-confirmation-template.txt`. Write it only when the email has
     arrived.

   The launch takes the two files once both are complete and your Google logins
   still work; when a login has expired, it says which command to run and goes
   on after it. It refuses a field that differs from the stop, a `reviewed_at`
   before the stop or more than five minutes in the future, any decision other
   than `GO`, and a confirmation of another execution. A refused file ends the
   launch before the retention change and the resume.

   To decline, write nothing. The launch ends at the time the stop names,
   neither the retention change nor the resume runs, and the Scheduler stays paused. The next launch
   makes its proofs again and shows a new stop.
6. Read the end of the log. Phase 89 applies the retention, and phase 95 gives
   the Scheduler its retries, resumes it, and prints two lines for
   `rollback-anchor.txt`. Keep them for the next upgrade.

   On a terminal you can run the same ladder without `nohup` and without
   `PMAX_CONFIRMED_PHASES`. Type `yes` at each human-run phase, enter the path of
   the signed review when phase 85 asks for it, and answer phase 95's question
   about the alert email with `yes`.
7. Run the missed-night alert drill in the
   [migration guide](migrations/v2.2.0.md#missed-night-alert). It needs
   25 hours without a success line, which means one day without any run,
   scheduled or manual. That day's observation is lost for good. Pause
   the Scheduler for the drill day and resume it afterwards. Until the drill
   has passed, check every morning yourself that the night's run succeeded.
