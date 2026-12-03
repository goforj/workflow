.DEFAULT_GOAL := help
export GOWORK := off

MODULES := $(shell awk 'NF == 2 && $$1 !~ /^\#/ { print $$2 }' scripts/module-manifest.txt)
PUBLISHED := $(shell awk '$$1 == "published" { print $$2 }' scripts/module-manifest.txt)

.PHONY: help test test-race test-integration test-coverage vet tidy modules-check generate check-generated release-plan

help: ## Show available commands.
	@awk 'BEGIN {FS = ":.*## "} /^[a-z-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

test: ## Test the library, adapters, and executable examples.
	@set -e; for module in $(MODULES); do go -C "$$module" test ./...; done

test-race: ## Run all tests and examples with the race detector.
	@set -e; for module in $(MODULES); do go -C "$$module" test -race ./...; done

test-integration: ## Run the SQLite process-recovery and real Queue worker tests.
	go -C driver/sqlite test -count=1 -run TestSQLiteRecoversProcessExit ./...
	go -C adapter/queue test -count=1 -run TestAdapterAdvancesAndResumes ./...

test-coverage: ## Collect unit statement coverage for each published module.
	@mkdir -p coverage
	@set -e; for module in $(PUBLISHED); do \
	  name=$$(printf '%s' "$$module" | tr '/.' '__'); \
	  go -C "$$module" test -covermode=atomic -coverprofile="$(CURDIR)/coverage/$$name.out" -skip TestSQLiteRecoversProcessExit ./...; \
	done
	@head -1 coverage/_.out > coverage/combined.out
	@awk 'FNR > 1 { print }' $(foreach module,$(PUBLISHED),coverage/$(subst /,_,$(subst .,_,$(module))).out) >> coverage/combined.out
	@awk 'NR > 1 { total += $$2; if ($$3 > 0) covered += $$2 } END { if (!total) exit 1; printf "Combined unit statement coverage: %.2f%% (%d/%d)\n", 100 * covered / total, covered, total }' coverage/combined.out

vet: ## Vet every module.
	@set -e; for module in $(MODULES); do go -C "$$module" vet ./...; done

tidy: ## Tidy requirements for every module.
	@set -e; for module in $(MODULES); do go -C "$$module" mod tidy; done

modules-check: ## Verify that every module appears in the manifest.
	@scripts/check-modules.sh

generate: ## Generate the README from the approval example.
	go -C docs run ./readme

check-generated: ## Check that the README matches the template and example.
	go -C docs run ./readme -check

release-plan: ## Print root and nested module tags for VERSION=v0.1.0.
	@scripts/release-plan.sh "$(VERSION)"
