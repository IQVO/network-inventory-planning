# Makefile — the local quality gate template (warehouse-harness-template v2).
#
# Every target below mirrors a sensor in .github/workflows/ci.yml, so the
# same feedback CI gives you post-push is available locally, pre-commit.
# This is the "keep quality left" idea from harness engineering: shift the
# sensors left so an agent (or a human) can self-correct before code leaves
# the machine.
#
# INSTANTIATING THIS TEMPLATE: replace every network-inventory-planning, network-inventory-planning
# and transfer placeholder -- `scripts/new-service.sh` does
# this substitution for you. See HARNESS.md.

GO                 ?= go
GOLANGCI_LINT      ?= golangci-lint
GOLANGCI_VERSION   := v2.14.0
GREMLINS           ?= gremlins
GREMLINS_VERSION   := v0.6.0
GOVULNCHECK        ?= govulncheck

COVERAGE_OUT       := coverage.out
COVERAGE_PKGS      := ./internal/domain/...,./internal/application/...,./internal/analytics/...
COVERAGE_THRESHOLD := 90

# The PR mutation gate — kept in sync with the `mutation-fast` CI job, which
# runs `make mutation`. Every package under internal/domain/ (the class-A
# transfer saga included, PBT.md "Model-based coverage"; a new domain package
# is gated automatically), one gremlins run per package so a weak package
# cannot hide behind a strong one. Thresholds/workers/timeout live in
# .gremlins.yaml; per-package numbers are in MUTATION.md.
MUTATION_PKGS      := $(sort $(wildcard ./internal/domain/*/))
# The pure analytics read-model region (ADR 0009): range rules, percentile,
# rates. gremlins takes one path per run, so the loop runs it after the
# domain packages.
MUTATION_ANALYTICS_PKG := ./internal/analytics/report/
# The exhaustive scheduled run — kept in sync with the `mutation` CI job.
MUTATION_FULL_PKG  := ./internal/domain

.DEFAULT_GOAL := help

.PHONY: help build vet fmt fmt-check lint test coverage integration bdd arch-test mutation mutation-full vuln check check-all

help:
	@echo "network-inventory-planning — local quality gate (targets mirror .github/workflows/ci.yml)"
	@echo ""
	@echo "  help           Print this list of targets (default target)"
	@echo "  build          go build ./..."
	@echo "  vet            go vet ./..."
	@echo "  fmt            gofmt -w . — format the tree in place"
	@echo "  fmt-check      Fail if gofmt -l . is non-empty (the CI-style check)"
	@echo "  lint           golangci-lint run ./... (pinned $(GOLANGCI_VERSION) in CI)"
	@echo "  test           go test ./... -race — unit + httptest + bdd, no DB needed"
	@echo "  coverage       CI coverage command + the $(COVERAGE_THRESHOLD)% gate"
	@echo "  integration    go test -tags=integration ./... -race -count=1"
	@echo "                 (needs a running Postgres; not in check)"
	@echo "  bdd            go test ./... -run TestFeatures -v — godog/Gherkin acceptance"
	@echo "  arch-test      go test ./internal/architecture/... -v — hexagonal fitness"
	@echo "  mutation       gremlins per package on internal/domain/* + analytics/report — the PR gate"
	@echo "  mutation-full  gremlins on $(MUTATION_FULL_PKG) — the exhaustive scheduled run"
	@echo "  vuln           govulncheck ./... — supply-chain / stdlib CVE sensor"
	@echo "  prop           property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke     every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo ""
	@echo "  check          FAST pre-commit bundle: fmt-check vet build lint test"
	@echo "  check-all      check + coverage arch-test bdd — run this before pushing"

build:
	$(GO) build ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w .

fmt-check:
	@files=$$(gofmt -l .); \
	if [ -n "$$files" ]; then \
		echo "gofmt: the following files are not formatted:"; \
		echo "$$files" | sed 's/^/  /'; \
		echo "run 'make fmt' to fix them"; \
		exit 1; \
	fi; \
	echo "gofmt: clean"

lint:
	@if ! command -v $(GOLANGCI_LINT) >/dev/null 2>&1; then \
		echo "golangci-lint is not installed (or not on PATH)."; \
		echo "Install the exact version CI pins:"; \
		echo "  go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION)"; \
		exit 1; \
	fi
	$(GOLANGCI_LINT) run ./...

test:
	$(GO) test ./... -race

# The ONLY definition of the coverage scope and gate: the CI `test` job runs
# `make coverage` (gap 16d). Harness repo_lint rule R11 (coverage-scope)
# forbids a workflow running `go test -coverpkg=...` itself, so the package
# set cannot drift again. Change the scope or threshold here only.
coverage:
	$(GO) test ./... -race -coverprofile=$(COVERAGE_OUT) -coverpkg=$(COVERAGE_PKGS)
	@COVERAGE=$$($(GO) tool cover -func=$(COVERAGE_OUT) | awk '/^total:/ {print $$3}' | tr -d '%'); \
	echo "Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: $(COVERAGE_PKGS))"; \
	if [ -n "$$GITHUB_STEP_SUMMARY" ]; then \
		echo "### Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: \`$(COVERAGE_PKGS)\`)" >> "$$GITHUB_STEP_SUMMARY"; \
	fi; \
	if awk -v c="$$COVERAGE" -v t="$(COVERAGE_THRESHOLD)" 'BEGIN { exit !(c < t) }'; then \
		echo "::error::coverage $${COVERAGE}% is below the $(COVERAGE_THRESHOLD)% gate"; \
		exit 1; \
	fi

# Needs a running Postgres and DATABASE_URL, e.g.
#   docker compose up -d postgres
#   DATABASE_URL='postgres://network-inventory-planning@localhost:5432/network-inventory-planning?sslmode=disable' PGPASSWORD='network-inventory-planning' make integration
# Deliberately NOT part of `check` / `check-all`.
# NOTE: never embed a real password in a postgres://user:pass@host URL in
# committed files -- some environments' own tooling treats that shape as a
# credential leak and will silently strip it. Use a separate PGPASSWORD (or
# your driver's password-injection API) instead. See HARNESS.md.
integration:
	$(GO) test -tags=integration ./... -race -count=1

bdd:
	$(GO) test ./... -run TestFeatures -v

arch-test:
	$(GO) test ./internal/architecture/... -v

mutation:
	@if ! command -v $(GREMLINS) >/dev/null 2>&1; then \
		echo "gremlins is not installed (or not on PATH)."; \
		echo "Install the exact version CI pins:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)"; \
		exit 1; \
	fi
	@set -e; for p in $(MUTATION_PKGS) $(MUTATION_ANALYTICS_PKG); do echo "== gremlins unleash $$p"; $(GREMLINS) unleash "$$p" || exit 1; done

mutation-full:
	@if ! command -v $(GREMLINS) >/dev/null 2>&1; then \
		echo "gremlins is not installed (or not on PATH)."; \
		echo "Install the exact version CI pins:"; \
		echo "  go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)"; \
		exit 1; \
	fi
	$(GREMLINS) unleash $(MUTATION_FULL_PKG) --workers 1 --timeout-coefficient 30

vuln:
	@if ! command -v $(GOVULNCHECK) >/dev/null 2>&1; then \
		echo "govulncheck is not installed (or not on PATH)."; \
		echo "Install it with:"; \
		echo "  go install golang.org/x/vuln/cmd/govulncheck@v1.10.0"; \
		exit 1; \
	fi
	$(GOVULNCHECK) ./...

# The fast self-correction loop: run this after every change, before committing.
# --- property-based and fuzz tests (harness-template v4, fleet rule property-and-fuzz-testing) ---------
# Property tests use pgregory.net/rapid (`rapid.Check`, `rapid.T.Repeat`); fuzz tests are native Go `Fuzz*`.
# Both already run under `make test` (rapid at its default 100 checks, fuzz targets on their committed seed
# corpus), so these two targets only turn the volume up.
FUZZTIME ?= 10s
prop: ## property tests at 1000 checks per property (only the packages that import rapid)
	GO=$(GO) ./scripts/prop.sh 1000

fuzz-smoke: ## every Fuzz* target for $(FUZZTIME) each (the CI prop-fuzz job and the nightly run this)
	GO=$(GO) ./scripts/fuzz-smoke.sh $(FUZZTIME)

check: fmt-check vet build lint test

# The fuller gate a human runs before pushing. Still excludes `integration`
# (needs a DB) and `mutation` (slow).
check-all: check coverage arch-test bdd

# --- packaging (mirrors the helm-lint / trivy-scan CI jobs) -----------------
.PHONY: image helm-lint helm-template
IMAGE_REPO ?= claudioed/network-inventory-planning
IMAGE_TAG  ?= dev

## image: build the container image locally (same Dockerfile trivy-scan builds)
image:
	docker build -t $(IMAGE_REPO):$(IMAGE_TAG) .

## helm-lint: chart-testing lint of charts/network-inventory-planning,
## the exact command the CI helm-lint job runs
helm-lint:
	ct lint --charts charts/network-inventory-planning --validate-maintainers=false --check-version-increment=false

## helm-template: render the chart with default values (smoke check)
helm-template:
	helm template charts/network-inventory-planning >/dev/null
	@echo "helm template: clean"

# --- agent harness (harness-template v3) -----------------------------------
.PHONY: check-fast guide-lint harness-test
# Fast local gate used by the agent Stop hook: format, vet, fitness tests, and the tests of
# the packages changed vs HEAD. The full gate stays `make check` / `make check-all`.
check-fast: fmt-check vet arch-test
	@pkgs="$$(python3 scripts/harness/hook.py changed-pkgs)"; \
	if [ -n "$$pkgs" ]; then go test $$pkgs; else echo "check-fast: no changed Go packages"; fi

guide-lint: ## lint agent guides: skills load, references resolve, context budget
	python3 scripts/harness/guide_lint.py

harness-test: ## unit-test the agent hooks (pre/post/stop)
	python3 scripts/harness/test_hook.py
	python3 scripts/harness/test_red_issue.py
