.DEFAULT_GOAL := help
export GOWORK := off

MODULES := $(shell awk '$$1 == "published" || $$1 == "tooling" { print $$2 }' scripts/module-manifest.txt)
PUBLISHED := $(shell awk '$$1 == "published" { print $$2 }' scripts/module-manifest.txt)

.PHONY: help test test-race test-integration test-sql test-pilot test-soak test-redis test-temporal test-upgrade test-coverage vet tidy check-tidy check-format modules-check generate check-generated release-plan release-check release-check-candidate

help: ## Show available commands.
	@awk 'BEGIN {FS = ":.*## "} /^[a-z-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

test: ## Test the library, adapters, and executable examples.
	@set -e; for module in $(MODULES); do go -C "$$module" test ./...; done

test-race: ## Run all tests and examples with the race detector.
	@set -e; for module in $(MODULES); do go -C "$$module" test -race ./...; done

test-integration: ## Run SQLite recovery, retention, and Queue worker tests.
	go -C driver/sqlite test -count=1 -run '^TestSQLite(RecoversProcessExit|RetryAcrossReopen|InboxSurvivesReopen|PruneAfterReopen|DueScanAcrossConnections|SharedStoreContract|SharedRetentionContract|ClockBoundaries|ResumesPreviousStateVersions|IndexedDiscovery)$$' ./...
	go -C adapter/queue test -count=1 -run '^Test(Adapter(AdvancesAndResumes|WakesInbox)|DispatchDuePassesUnreadableRun)$$' ./...
	go -C examples test -count=1 -run '^TestQueue(RecoversSQLiteWorkflow|ReservationsAcrossSQLiteSchedulers)$$' .
	go -C examples test -count=1 -run '^TestDatabase(WorkerReplacement|QueueRecovery|QueueClaimRace|QueueRoutesDefinitions|OperatorHistory|ReplayReads|PrunePagePassesUnreadableRuns|CancelBeforeCallback|RetryPreservesHandledFailure|CheckReplayBufferedMessages)$$/^sqlite$$' ./database

test-sql: ## Run the shared store contract against PostgreSQL and MySQL containers.
	@sh scripts/test-sql.sh

test-pilot: ## Rehearse a worker crash, PostgreSQL failover, and workflow rollout.
	@sh scripts/test-pilot.sh

test-soak: ## Run a local sustained workload with PostgreSQL and Redis.
	@sh scripts/test-soak.sh

test-redis: ## Exercise Queue recovery against a disposable Redis broker.
	@sh scripts/test-redis.sh

test-temporal: ## Run the native approval example and worker recovery against real Temporal.
	@scripts/test-temporal.sh

test-upgrade: ## Rehearse upgrading and rolling back a waiting run with VERSION set to the prior tag.
	@sh scripts/test-upgrade.sh "$(VERSION)" "$(REVISION)"

test-coverage: ## Require exact unit coverage across all runtime modules.
	@mkdir -p coverage
	@set -e; for module in $(PUBLISHED); do \
	  name=$$(printf '%s' "$$module" | tr '/.' '__'); \
	  go -C "$$module" test -covermode=atomic -coverprofile="$(CURDIR)/coverage/$$name.out" -skip '^TestSQLite(RecoversProcessExit|RetryAcrossReopen)$$' ./...; \
	done
	@head -1 coverage/_.out > coverage/combined.out
	@awk 'FNR > 1 { print }' $(foreach module,$(PUBLISHED),coverage/$(subst /,_,$(subst .,_,$(module))).out) >> coverage/combined.out
	@awk 'NR > 1 { total += $$2; if ($$3 > 0) covered += $$2 } END { if (!total) exit 1; printf "Unit statement coverage: %.2f%% (%d/%d)\n", 100 * covered / total, covered, total; if (covered != total) exit 1 }' coverage/combined.out

vet: ## Vet every module.
	@set -e; for module in $(MODULES); do go -C "$$module" vet ./...; done

tidy: ## Tidy requirements for every module.
	@set -e; for module in $(MODULES); do go -C "$$module" mod tidy; done

check-tidy: ## Verify that every module's requirements and sums are tidy.
	@set -e; for module in $(MODULES); do go -C "$$module" mod tidy -diff; done

check-format: ## Check Go formatting across all modules.
	@unformatted=$$(gofmt -l .); if [ -n "$$unformatted" ]; then printf '%s\n' "$$unformatted"; exit 1; fi

modules-check: ## Verify that every module appears in the manifest.
	@scripts/check-modules.sh

generate: ## Generate the README from its source template.
	go -C docs run ./readme

check-generated: ## Check that the README matches its source template.
	go -C docs run ./readme -check

release-plan: ## Print root and nested module tags for VERSION=v0.1.0.
	@scripts/release-plan.sh "$(VERSION)"

release-check: ## Verify independent and combined installations with VERSION=v0.1.0.
	@scripts/check-release.sh "$(VERSION)"

release-check-candidate: ## Verify a commit with VERSION=v0.1.0 and optional REVISION.
	@sh scripts/check-candidate.sh "$(VERSION)" "$(REVISION)"
