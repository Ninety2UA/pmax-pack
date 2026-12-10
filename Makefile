PYTHON ?= python3.12
UV ?= uv
IMAGE ?= pmax-pack
TERMS ?= deployments/scrub-terms.txt
TARGET ?= /tmp/pmax-pack-publish.git

.PHONY: sync test deploy-test deploy-test-plan deploy-test-review deploy-test-first-run deploy-test-live lint gates image scrub publish-dry-run

sync:
	$(UV) sync --locked --python $(PYTHON)

test:
	$(UV) run pytest -q

# One target per harness file, so `make -j4 gates` runs them side by side.
# Each harness works in its own mktemp directory.
deploy-test: deploy-test-plan deploy-test-review deploy-test-first-run deploy-test-live

deploy-test-plan:
	bash deploy/tests/test_deploy_plan.sh </dev/null

deploy-test-review:
	bash deploy/tests/test_deploy_review.sh </dev/null

deploy-test-first-run:
	bash deploy/tests/test_deploy_first_run.sh </dev/null

# The real ladder, live, per route, on the stateful gcloud and bq fakes.
deploy-test-live:
	bash deploy/tests/test_deploy_live_ladder.sh </dev/null

lint:
	$(UV) run python scripts/lint_dataset_refs.py
	$(UV) run python scripts/validate_gaql.py --api-version v25
	$(UV) run python scripts/parse_sql_templates.py

# The one gate list: CI (.github/workflows/pr.yml) and scripts/publish.sh run
# this target, so a local run, a pull request and a release push check the same
# things. Gitleaks stays a CI step because it is a downloaded binary.
gates: test deploy-test lint scrub

image:
	docker buildx build --platform linux/amd64 -t $(IMAGE) --load .

scrub:
	$(UV) run python scripts/scrub_check.py .

# The release export and its scrub, listed and never pushed: a dry run stops
# before the gates and the target, so the version only labels the run.
publish-dry-run:
	bash scripts/publish.sh --target "$(TARGET)" --mode release --version v0.0.0-dry-run --terms "$(TERMS)" --dry-run
