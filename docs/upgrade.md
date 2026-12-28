# Upgrade and roll back

<img src="diagrams/section-migration.png" width="72" height="72" alt="">

An upgrade is one launch with one approval, and it rehearses the way back
before it asks you. Read the [install guide](install.md) first: the inputs, the
sign-in and the [rules for every live invocation](install.md#rules-for-every-live-invocation)
are the same.

Run every command from the product root of a checkout of the new release. The
clean checkout of the release you are leaving, the anchor, stays separate:
`PMAX_ANCHOR_CHECKOUT` points to its product root. Only the rollback steps tell
you to work in another checkout.

<p align="center">
<img src="diagrams/upgrade-sequence.png" width="960" alt="You start one launch. It pauses the nights, migrates, rebuilds and publishes, then proves the numbers, the alert and the way back, and stops at phase 85. You approve with one signed review and one note that the alert email came. The same launch then applies the retention and switches the nights back on. Without an approval in time it ends by itself and the nights stay paused.">
</p>

## Upgrade from v2.2.x to v2.3.0

Read
[the v2.3.0 migration page](migrations/v2.3.0.md), its Rollback section
included, before step 1. It says what each phase proves, what to read before you
sign, and what to do when a phase stops.
The page describes the ladder of the v2.3.0 release, which took five launches
and two signed reviews. The ladder here makes the same proofs in one launch:
phase 80 runs parity itself, the alert drill and the rehearsal come before the
stop, and the signed review names the run that published the live tables. It has
not run against a live Google Cloud project yet.

A deployment on v2.3.0 has nothing to upgrade. Do not start this ladder with
v2.3.0 as the anchor: its rehearsal of the way back is declared and tested for
v2.2.x only.

The upgrade from v2.1.x to v2.2.0 is on
[the v2.2.0 migration page](migrations/v2.2.0.md).

Before step 1, set the inputs from [Configure and preview](install.md#configure-and-preview)
in your shell. Put the live deployment's `deployments/<project>/` records into
this checkout's product root. On an upgrade, phase 30 reads the pinned secret
version from `deployments/<project>/deployment.yaml` there and refuses without
it. Every launch publishes before the checks from outside the run, and
readers see each publish at once, so run the upgrade at a time when a wrong
figure for some hours does no harm.

1. Write the rollback anchor. Phase 95 of the v2.2.0 upgrade printed two lines
   for it. Check that the image is the one the Job runs now:

   ```bash
   gcloud run jobs describe pmax-pack-daily --project="$PROJECT" --region="$REGION" \
     --format='value(spec.template.spec.template.spec.containers[0].image)' --quiet
   ```

   Then write `deployments/<project>/rollback-anchor.txt` under the product
   root:

   ```text
   anchor_digest=<image printed above>
   anchor_source_commit=<full 40-character commit that built it>
   ```

   The ladder never writes this file. Clone a fresh checkout at that commit and
   keep it clean. Every invocation of the upgrade, the preview included, sets
   `PMAX_ANCHOR_CHECKOUT` to its product root: phase 00 verifies it before
   anything is deployed.
2. Write `deployments/<project>/source-characterization-rows.json`, the rows
   the source characterization counted per breakdown table, account and day,
   in the form the migration page shows. Phase 00 stops without it, the preview
   included. Give the operator `bigquery.jobs.listAll` on the project as well.
   Phase 00 of every invocation reads one row of the job history as the
   operator, under a 10 GiB cap, and stops before anything changes when the
   read is refused. The preview prints that read without running it.
3. Sign in fresh and read the upgrade preview. An upgrade reads its config from
   `$CONFIG_URI` and refuses `--config-file`. The config must name `storage`.
   On an `incremental` deployment the preview stops when `start_date` is later
   than the run day less `reporting_window_days`: the anchor's history rebuild,
   which a rollback runs, would refuse it. Launch on or after the day it names.
4. Launch early in the UTC day, with stdin closed and detached. Set
   `PMAX_MIGRATION_REVIEWED=1` only after reading the migration page; the flag
   stands for your review of phase 68's schema change and phase 89's retention.
   Leave `PMAX_RUN_DAY` unset.

   ```bash
   PMAX_MIGRATION_REVIEWED=1 \
   PMAX_RETENTION_CONFIRMED='<value phase 00 prints>' \
   PMAX_CONFIRMED_PHASES=10-apis,40-iam,45-wif,55-invoker,68-migration,89-retention,95-resume \
   PMAX_ANCHOR_CHECKOUT=/path/to/anchor-checkout/product-root \
   nohup bash deploy/deploy.sh \
     --project "$PROJECT" --region "$REGION" \
     --config-uri "$CONFIG_URI" --credential-file "$CREDENTIAL_FILE" \
     --upgrade </dev/null >"$HOME/pmax-launch.log" 2>&1 &
   ```

   The launch then goes through its phases in this order:

   - Phase 25 pauses the Scheduler.
   - Phase 68 proves the rollback's load on a scratch copy before it migrates.
   - Phase 70 rebuilds and publishes. On an `incremental` deployment it follows
     the rebuild with one to `PMAX_FIRST_RUN_MAX_EXECUTIONS` executions of `run`
     (3 at most by default) and then rebuilds the history.
   - Phase 75 runs a full `run` with the new reports and checks it.
   - Phase 80 runs live parity.
   - Phase 90 starts one execution that fails on purpose.
   - Phase 88 rehearses the candidate and the rollback to the anchor on the
     verification datasets, which these pages call the twin, and checks them.

   From the start of the launch to the resume, start no `run`, `rebuild`,
   `backfill` or checkpoint reset by hand.
5. Read the stop as in step 4 of the [first install](install.md#first-install), and the `PROOF` lines of
   phases 75 and 88 above it in the log. The signed review names the run of
   phase 75, which published the tables the reports read now.
6. Approve as in step 5 of the [first install](install.md#first-install). Right before phase 89 changes the
   retention and before phase 95 resumes the Scheduler, the launch reads the
   live tables and the run ledger once more. It ends when another run has
   published in between.
7. Read the end of the log and keep the two anchor lines phase 95 prints. Read
   the first scheduled night's report.

A launch that ends without the resume leaves the Scheduler paused. The next one
repeats the proofs, reuses the image and needs a new approval. Until the resume,
every UTC day needs a launch that reaches phase 75: its run takes the day's
observation, and a day without any run loses it for good. When a launch crosses
UTC midnight before its approval is applied, start it again on the new day.
When a cap falls outside its band, or a finding needs a change in the code, you
need a new image: start again at step 4 with `PMAX_FORCE_BUILD=1` and without `PMAX_IMAGE_REF`. The migration page
covers each case.

## Roll back to the anchor

A rollback returns to the anchor: the release that was live before the
upgrade, named in `rollback-anchor.txt` by its image and source commit. Phase
88 of every upgrade rehearses that rollback on the twins with the anchor's own
code and locked dependencies, and the launch stops if the rehearsal fails. Each
release's migration page lists what its rollback undoes before the anchor's
own ladder runs.

To roll back from v2.3.0 to v2.2.x, follow the
[Rollback](migrations/v2.3.0.md#rollback) steps on the migration page in
order. In short:

1. Settle any deploy or resume mark the upgrade left, as the page's first
   step says; the inventory's plan read stops when it cannot read the ladder
   continuation. Then pause the Scheduler, read it back as paused, and wait
   until every execution has a completion time and both leases, the live one
   and the twin's, are free. A read that fails proves nothing: read again.
2. Run the read-only inventory, `deploy/lib/rollback_inventory.py`. It prints
   what the upgrade left and writes the statements of the next two steps. It
   stops when the copy of step 4 and its check would not fit the runner's
   10 GiB cap. Its `launch-day` read then prints the day of step 5's launch.
   It stops when the rollback clone lacks this release's deployment record, or
   when the anchor's history rebuild would refuse that day. Once the anchor's
   phase 65 has run, the clone holds that record as the anchor rewrote it, with
   the same pin.
3. Clear the partition expiry of the tables v2.3.0 added, from the statements
   the inventory wrote, then check that the anchor's own retention preview
   prints no change for the live tables. For the twin it can print a line for a
   table that does not exist. Leave those tables alone, and never run a line the
   preview prints. The previews run even when there is nothing to clear. When
   an interrupted phase 88 left a twin cohort table without its expiry, the same
   statements give it the anchor's.
4. Copy the stored policy state, then, with the owner's word on the day, drop
   the four columns v2.3.0 added to `entities_asset_group_asset` in one
   statement. The v2.2.0 loader fails while they exist.
5. Run the anchor's ladder unsigned from a fresh clone at the anchor's commit.
   Set `PMAX_IMAGE_REF` to the anchor's image and `PMAX_RUN_DAY` to the launch
   day: the published date on a `window` deployment, the current UTC date on
   `incremental`. The ladder must stop at phase 80. The launch clears the
   signature, parity and alert flags a launch of v2.3.0 leaves in the shell.
   Before every launch, the first and each retry, read the launch day again,
   and launch every retry from the same clone.
6. Run the inventory's `drill` read. It checks the anchor's winning run,
   downloads its report and checks that the tables the anchor publishes carry
   that run and its day.
7. Make by hand the checks the anchor's phase 95 would have made, give the
   Scheduler its retries and resume it.
8. Record the rollback in v2.3.0's records folder: one launch of v2.3.0's
   ladder with `PMAX_ROLLED_BACK_TO` naming the anchor's image, no phase
   confirmed and standard input closed. It checks that the Job runs that image
   and the Scheduler is enabled, and marks an unfinished generation abandoned
   (a completed one needs no record), so the next upgrade starts a new one.
   Then run the plan read again and check its `GENERATION` line, as the
   page's step 8 says.

The six reporting tables v2.3.0 added, and the raw and mart tables that feed
them, stay in place and stop updating. To roll back from v2.2.0
to v2.1.x, follow [the v2.2.0 migration page](migrations/v2.2.0.md#rollback).

The migration page also lists what a rollback loses for good, and what of
this route has never run against a live deployment.
