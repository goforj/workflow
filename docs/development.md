# Develop and release Workflow

Run the checks from the repository root.

```sh
make modules-check check-format check-tidy check-generated
make test-race vet test-integration test-coverage
```

`test-coverage` measures unit statements across the three runtime modules and requires 100%. The SQLite subprocess recovery and reopen tests run separately through `make test-integration`. The example runner executes each program and compares its output with the program's `Output` comment.

## Release modules

`scripts/module-manifest.txt` lists the root, SQLite store, and Queue adapter as independently versioned modules. The documentation and examples modules are repository tooling.

Plan the tags for a reviewed release. Check that the driver and adapter require the proposed root version before tagging. Publish the root tag and verify it resolves before publishing the nested tags.

```sh
make release-plan VERSION=v0.1.0
```

After the tags resolve through the public module proxy, verify fresh consumers. The check starts with a fresh module cache and uses the Go checksum database.

```sh
GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
  make release-check VERSION=v0.1.0
```

The release check runs the core alone, each optional module independently, and both optional modules together. It verifies selected Workflow versions and rejects replacements. A local candidate proxy can exercise the same consumer check before publication when its results are reported as candidate evidence.

The CI workflow checks the minimum and current Go lines. A push to the GoForj repository uses Codecov OIDC to upload the current unit profile. Verify the upload and GitHub checks for the release commit before publishing release notes.
