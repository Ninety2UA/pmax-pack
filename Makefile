PYTHON ?= python3.12
UV ?= uv
IMAGE ?= pmax-pack
TERMS ?= deployments/scrub-terms.txt
TARGET ?= /tmp/pmax-pack-publish.git

# Workers follow the machine's cores. -j4 starts pytest beside the deploy
# harnesses, so the rehearsal takes half the cores (at least 4), and pytest,
# each suite in shards and the live ladder a third of the rest (at least 2). A
# value from the environment or the command line wins. PMAX_TEST_WORKERS=1 runs
# those in one process; the rehearsal has its own count.
CORES := $(shell getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)

# $(call check_workers,NAME) stops make unless NAME holds digits only, the first
# not 0. Make does the check itself: a shell would have to quote the value.
no_digits = $(subst 0,,$(subst 1,,$(subst 2,,$(subst 3,,$(subst 4,,$(subst 5,,$(subst 6,,$(subst 7,,$(subst 8,,$(subst 9,,$(1)))))))))))
is_count = $(if $(call no_digits,$(value $(1))),,$(filter-out 0%,$(value $(1))))
check_workers = $(if $(call is_count,$(1)),,$(error $(1) must be a positive integer, not '$(value $(1))'))

ifeq ($(origin PMAX_TEST_REHEARSAL_WORKERS),undefined)
PMAX_TEST_REHEARSAL_WORKERS := $(shell n=$$(( $(CORES) / 2 )); [ $$n -ge 4 ] || n=4; echo $$n)
endif
$(call check_workers,PMAX_TEST_REHEARSAL_WORKERS)
ifeq ($(origin PMAX_TEST_WORKERS),undefined)
PMAX_TEST_WORKERS := $(shell n=$$(( ($(CORES) - $(PMAX_TEST_REHEARSAL_WORKERS)) / 3 )); [ $$n -ge 2 ] || n=2; echo $$n)
endif
$(call check_workers,PMAX_TEST_WORKERS)
export PMAX_TEST_WORKERS PMAX_TEST_REHEARSAL_WORKERS

# Variables that make a harness or pytest run only some of its cases, or test
# other sources than this tree. They are for a run by hand: a gate that took
# one would pass without having run every check.
NARROWING := U11_CASE U18_CASE PMAX_TEST_BASELINE_CASES U11_PHASE70_CASE \
	U11_TESTS_ONLY U18_TESTS_ONLY PMAX_TEST_BASELINE_DIGEST_ONLY \
	PHASES U18_SOURCE_ROOT REHEARSAL_SOURCE_ROOT PYTEST_ADDOPTS
ifneq ($(filter gates deploy-test%,$(MAKECMDGOALS)),)
$(foreach name,$(NARROWING),$(if $(value $(name)),$(error $(name) is set, and this target runs every case of this tree. Unset it, or run the harness file (deploy/tests/test_deploy_*.sh) or pytest directly for a narrowed run)))
endif

.PHONY: sync test deploy-test deploy-test-rehearsal deploy-test-plan deploy-test-review deploy-test-first-run deploy-test-live history-cases lint gates audit image scrub publish-dry-run

sync:
	$(UV) sync --locked --python $(PYTHON)

test:
ifeq ($(PMAX_TEST_WORKERS),1)
	$(UV) run pytest -q
else
	$(UV) run pytest -q -n $(PMAX_TEST_WORKERS) --dist worksteal
endif

# One target per harness file, so `make -j4 gates` runs them side by side.
# Each harness works in its own mktemp directory. The rehearsal comes first,
# as the longest part; the plan harness leaves it to its own target.
deploy-test: deploy-test-rehearsal deploy-test-plan deploy-test-live deploy-test-first-run deploy-test-review

deploy-test-rehearsal:
	bash deploy/tests/test_deploy_rehearsal.sh </dev/null

deploy-test-plan:
	bash deploy/tests/test_deploy_plan.sh --skip-rehearsal </dev/null

deploy-test-review:
	bash deploy/tests/test_deploy_review.sh </dev/null

deploy-test-first-run:
	bash deploy/tests/test_deploy_first_run.sh </dev/null

# The real ladder, live, per route, on the stateful gcloud and bq fakes.
deploy-test-live:
	bash deploy/tests/test_deploy_live_ladder.sh </dev/null

# Every case that checks out an earlier release's source by its commit (the
# plan and rehearsal harness cases and five unit test files), run in this source
# tree: a skip or a failure fails the target. The export has no history, so they
# skip in its gates, and scripts/publish.sh runs this first.
history-cases:
	$(UV) run --no-env-file python deploy/tests/history_commits.py run .

lint:
	$(UV) run python scripts/lint_dataset_refs.py
	$(UV) run python scripts/validate_gaql.py --api-version v25
	$(UV) run python scripts/parse_sql_templates.py

# The one gate list: CI (.github/workflows/pr.yml) and scripts/publish.sh run
# this target, so a local run, a pull request and a release push check the same
# things. Gitleaks stays a CI step because it is a downloaded binary.
gates: test deploy-test lint scrub

# The locked versions against the PyPI advisory feed. It needs the network, so it
# is no part of the gates: CI and scripts/publish.sh run it before them.
audit:
	bash scripts/dependency_audit.sh

image:
	docker buildx build --platform linux/amd64 -t $(IMAGE) --load .

scrub:
	$(UV) run python scripts/scrub_check.py .

# The release export and its scrub, listed and never pushed: a dry run stops
# before the gates and the target, so the version only labels the run.
publish-dry-run:
	bash scripts/publish.sh --target "$(TARGET)" --mode release --version v0.0.0-dry-run --terms "$(TERMS)" --dry-run
