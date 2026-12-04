# Develop and release Workflow

Run the checks from the repository root.

```sh
make modules-check check-format check-tidy check-generated
make test-race vet test-integration test-coverage
make test-sql
make test-temporal
```

`test-coverage` measures unit statements across all six runtime modules and requires 100%. `test-integration` exercises SQLite subprocess recovery, inbox and retention recovery after reopening, and Queue delivery. `test-sql` starts pinned PostgreSQL 16 and MySQL 8.4 containers. It runs the driver contracts and the same database worker, Queue recovery, and operator scenarios across all three SQL stores. The Temporal target starts one pinned Docker service for the approval example, process recovery, and the Queue worker interoperability test. The Queue interoperability module requires Go 1.27 because it tests Queue v0.3.2. The example runner executes each program and compares its output with the program's `Output` comment.

Call `workflowtest.CheckStore(t.Context(), store)` with an empty disposable instance for the base contract. Use `workflowtest.CheckSharedStore` and `workflowtest.CheckSharedRetention` with independent connections to one disposable store for concurrency, key ordering, and stale retention candidates.

## Release modules

`scripts/module-manifest.txt` lists the root, SQLite, PostgreSQL, MySQL, Queue adapter, and Temporal driver as independently versioned modules. Documentation, examples, and interoperability tests are repository tooling.

Plan the tags for a reviewed release. Check that the driver and adapter require the proposed root version before tagging. Publish the root tag and verify it resolves before publishing the nested tags.

```sh
make release-plan VERSION=v0.1.0
```

After the tags resolve through the public module proxy, verify fresh consumers. The check starts with a fresh module cache and uses the Go checksum database.

```sh
GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
  make release-check VERSION=v0.1.0
```

The release check runs the core alone, each optional module independently, and all optional modules together. It verifies selected Workflow versions and rejects replacements. The clean consumers compile the Temporal approval program, and the real-service check runs it.

Run the same consumer check on a commit before publishing. The candidate target archives the committed module contents into a temporary Go module proxy and checks them in a fresh module cache. Workflow module checksums for the candidate come from that archive, and public dependencies still use the public proxy and checksum database.

```sh
make release-check-candidate VERSION=v0.1.0 REVISION=HEAD
```

The CI workflow checks the minimum and current Go lines. A push to the GoForj repository uses Codecov OIDC to upload the current unit profile. Verify the upload and GitHub checks for the release commit before publishing release notes.
