# Working on go-socket.io

The repository contains two independent Go modules: v1 at the root and v2 in
`v2/`. Neither imports or requires the other; there is no `go.work`. Both target
`master`. The `v1.x` branch receives no new work.

## Layout

The v1 package graph, responsibilities and runtime model are documented in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Public tests exercise consumers;
internal tests live beside the implementation they verify.

| Path | Purpose |
| --- | --- |
| `_examples/` | Runnable v1 applications; each has its own module except `_examples/client` |
| `engineio/_examples/` | Engine.IO echo application in the root module |
| `internal/conformance/` | Tagged interoperability tests and pinned Node fixtures |
| `internal/browsertest/` | js/wasm client tests run in headless Chrome; their native fixture server in `server/` (tag `browsertest`) |
| `internal/parity/` | Consumer compilation, role boundaries and library lifecycle policy |
| `.github/architecture/` | Runtime dependency and package-privacy checks |
| `.github/changes/` | CI and benchmark change classification |
| `.github/coverage/` | Cross-package coverage attribution |
| `.github/benchmarks/` | Benchmark comparison and reporting |
| `.github/stress/` | Summary of the `go test -json` stream of the stress runs under load |
| `v2/` | Independent API and runtime work; contracts in `docs/API.md` |
| `v2/contrib/otel/` | OpenTelemetry traces and metrics of a v2 server; its own module |
| `v2/contrib/admin/` | The Socket.IO Admin UI on a v2 server; its own module. `testdata/` has the recorded packets and pins the npm packages, `browsertest/` the tests with the UI in headless Chrome (tag `browsertest`) |
| `v2/cmd/socketio-migrate/` | Tool that rewrites a project on the v1 module into v2 code; its own module with a Go 1.22 floor. `internal/migrate/testdata/` has the subjects and goldens (`go test ./internal/migrate -update` writes them), and `corpus/` in it a part of socketio-live-lab |
| `v2/_examples/` | Applications on the v2 API, each a module of its own, listed in its `README.md`; the two Redis examples are written against the v1 API and do not build |
| `v2/engineio/_examples/` | Engine.IO echo application in the v2 module |
| `v2/_examples/admin/` | A server and the pinned Admin UI in Docker Compose; its own module |
| `v2/_examples/observability/` | Chat on the v2 API with a collector, Jaeger and `/metrics`; its own module |

## Commands

Go 1.22+ is required for v1 and Go 1.26+ for v2. Linting uses golangci-lint v2.15.0; vulnerability checks use
`govulncheck` v1.9.0; browser tests use `wasmbrowsertest` v0.11.0
(`make install-wasmbrowsertest`, version `WASMBROWSERTEST_VERSION` in the Makefile) and
Google Chrome. Build those tools with a current Go toolchain.

```sh
make test               # root module tests, no external services
make test-race          # tests with the race detector
make apidiff            # compare with the latest published fork v1 API
make test-jsonv2        # parser and Socket.IO roles with GOEXPERIMENT=jsonv2
make test-stress        # concurrent packages, shuffled and repeated
make test-stress-load   # the stress packages repeated under CPU load; writes stress.json and stress-summary.md
make lint               # formatting, vet and golangci-lint, example modules and quick-start fixture included
make vet                # Linux/macOS/Windows, js/wasm, conformance, browsertest and example packages
make gates              # architecture, lifecycle and public consumer fixtures
make cover-check        # statement coverage floor and uncovered public functions
make sync-check         # compare the explicit pairs in .github/sync-manifest
make test-browser       # js/wasm tests in headless Chrome against the fixture server
make bench-browser      # BenchmarkBrowserConnect in headless Chrome against the fixture server
make examples           # build/vet applications, test shared chat/lifecycle code and the wasm example server, build its js/wasm client
make wasm-size          # raw and gzip byte sizes of the WebAssembly example client
make bench              # benchmarks with allocation counts
make vuln               # scan the root and example modules
```

`PKGS=<patterns>` narrows `test`, `test-race`, `test-stress` and `bench`.
`test-stress-load` runs `STRESS_PKGS` with `go test -race -json -shuffle=on` while POSIX
`sh` busy loops load the CPUs, then summarizes the stream with `.github/stress`; its
variables are `STRESS_COUNT` (20), `STRESS_CPU` (`1,4`), `STRESS_TIMEOUT` (`90m`),
`STRESS_LOAD` (busy loops; twice the CPU count from `nproc` or `sysctl -n hw.ncpu`),
`STRESS_JSON` and `STRESS_SUMMARY` (the output files). The exit status is that of
`go test`; the loops stop when the target exits, fails or is interrupted.
`COVER_PROFILE=<path>` makes `cover-check` keep its statement profile there; the lint job of
`ci.yaml` does so and uploads it to Codecov (`CODECOV_TOKEN`; a failed upload does not fail
the job, the floor does). `codecov.yml` sets fixed Codecov project and patch targets;
those statuses are not required checks.
`test-browser` starts `go run -tags browsertest ./internal/browsertest/server`, runs
`internal/browsertest`, `engineio/transport/browser` and the `TestPlatformTransport` tests
of `client` with `GOOS=js GOARCH=wasm go test -exec wasmbrowsertest`, and stops the server
when it exits, fails or is interrupted. It fails on a test failure or a JavaScript error
in the output; `BROWSER_COUNT` (1) sets `-count`, and `BROWSER_COVER` (`browser-cover.out`)
receives the statement profile of `engineio/transport/browser`, which `cover-check` does
not see. `SOCKETIO_BROWSER_LEAK=1` makes a test leak a client to show that the goroutine
gate fails under wasm. `bench-browser` runs `BenchmarkBrowserConnect` of
`internal/browsertest` (`-run '^$' -bench BrowserConnect -count 10`) with the same server
and failure checks. Both targets also fail when `--- FAIL` appears anywhere in the output,
because `go test` exits 0 when a benchmark fails in a repetition after the first.
For v2, use `make -C v2 <target>`; `graph`, `freeze` and `fixtures` check its API
contract, and `experiments`, `contrib` and `migrate` lint and test its standalone modules. `migrate` also
builds the rewritten subjects of `v2/cmd/socketio-migrate` with the v2 module, starts the one in
`testdata/program` and compares its packets with those of v1, does the same without the comparison for the
v1 example `_examples/gin-gonic` and the part of socketio-live-lab, looks up the anchors of the diagnostics in
`docs/MIGRATION.md`, and fails with a Go older than these modules require. `conformance` runs the
official Engine.IO v4 and Socket.IO v5 test suites and cases of `socket.io-client` 4 against the
v2 server under Node, compares the handshake of a socket with that of `socket.io` 4, and runs the
v2 Go client against `socket.io` 4, after
`conformance-deps` has installed the pinned npm packages. `examples`
lints and tests the v2 examples except the two for Redis, which do not build, and compares their shared
files. `TestFrameworkSmoke` of `v2/_examples/smoke` starts the chat on each HTTP framework and uses it with
the Go client, and `v2/_examples/chat-test.mjs` does so for each chat example with `socket.io-client` 4
under Node, after `examples-deps` has installed the pinned npm packages. `admin-browser` runs
`v2/contrib/admin/browsertest`: the official Admin UI in a headless Chrome against a server of the test,
after `admin-browser-deps` has installed the npm packages that `v2/contrib/admin/testdata/package-lock.json`
pins. It needs no network then. `CHROME` is the path of the browser when it is not on `PATH`;
`ADMIN_BROWSER_COUNT` (1) sets `-count`, and `ADMIN_BROWSER_SHOTS=<directory>`, an absolute path, keeps
pictures of the pages, whose icons need a network.

### Interoperability

`make conformance` runs the tagged suite with `-race`, then the `adapter/redis`
codec oracle test against the reference server's modules. Node, npm and a Redis
server are required. Install the client separately from the reference server
so the server's dependency cannot shadow the selected client:

```sh
npm install --no-save --prefix internal/conformance/testdata/node socket.io-client@1.7.4
npm install --no-save --prefix internal/conformance/testdata/node/server socket.io@2.5.0 socket.io-redis@5.4.0
export CONFORMANCE_NODE_MODULES="$PWD/internal/conformance/testdata/node/node_modules"
export CONFORMANCE_REDIS_ADDR=127.0.0.1:6379
make conformance
```

Repeat with `socket.io-client@2.5.0`. The module directory must be absolute.
Missing dependencies fail these tests. `make examples-node` also needs a Redis
Unix socket; see [_examples/README.md](_examples/README.md).

## CI

`.github/workflows/ci.yaml` tests the change classifier before selecting jobs.
Pull requests select affected packages and their reverse dependencies on Linux
and run the conformance build tag when selected. The classifier also lists the
packages for `GOOS=js GOARCH=wasm` and with the `browsertest` tag; those listings
never add a package to the native test jobs. `contrib_v2` selects the `contrib-v2` job
(`make -C v2 contrib` on Linux, part of `ci-ok`) on a full run, for every change under
`v2/contrib/` except Markdown and for a change of the code of a v2 package, against which these modules
build. The same changes, those of `v2/_examples/` and a change of the code of a v1 package, which
`v2/_examples/gradual-migration` requires too, set `examples_v2` for the `examples-v2` job
(`make -C v2 examples`). `migrate_v2` selects the `migrate-v2` job (part of `ci-ok`: `make -C v2 migrate`
with the stable Go, and the tests of `v2/cmd/socketio-migrate` with Go 1.22, which skip the build with v2) on a
full run, for every change under `v2/cmd/socketio-migrate/` except Markdown, for a change of the code
of a v1 or v2 package, against which its goldens are type-checked, and for a change of `docs/MIGRATION.md` or
of `_examples/gin-gonic`, which its tests read. `browser_v2` selects the `test-v2-browser` job (`make -C v2 admin-browser` on
Linux, part of `ci-ok`) on a full run, for every change under `v2/contrib/admin/` except Markdown and for a
change of the code of a v2 package. `conformance_v2` selects the `conformance-v2`
job (`make -C v2 conformance` on Linux, part of `ci-ok`) on a full run and when a change
reaches `v2/internal/conformance`, which imports the v2 root package, `v2/client` and `v2/engineio`. `browser_v1` selects the `test-v1-browser`
job (`make test-browser BROWSER_COUNT=3` on Linux, Go stable, part of `ci-ok`, then
`make bench-browser`, whose result goes to the job summary with no threshold; a failed
benchmark step does not fail the job) on a
full run, when the selected tests include `internal/browsertest`, its fixture server or
`engineio/transport/browser`, which a change of the client, the root package or
`engineio` reaches, and when the code of a Go file that only js/wasm compiles changes. Source changes run tests;
ordinary comment/formatting changes run lint. Example changes select their
build and interoperability jobs; the example build job writes `go version` and
`make wasm-size` to its job summary. Module, workflow and unclassified changes
select all jobs. Pushes to `master`, scheduled runs and manual runs test both
modules fully. Pull requests and pushes use Linux; scheduled and manual runs
also test on macOS and Windows.

Markdown files consumed by checks select their gate jobs: the v1 architecture
contract and README quick start, the v2 API inventory and observability reference, and
`docs/MIGRATION.md`.
Other Markdown does not select runtime tests.
Gate tests run in their own job when selected package tests do not already cover
them. The architecture check runs both in the gate job and alongside selected
v1 package tests; `make architecture-check` also checks the js/wasm package graph.
The `ci-ok` job aggregates all checks and fails if any selected job failed or was
cancelled. Validate result handling with
`bash .github/ci/aggregate_test.sh` and selection with `go test ./.github/changes`.

The v1 matrix includes stable/oldstable Go on Linux for every event, and on
macOS and Windows for scheduled and manual runs. It also includes race
tests, Go 1.22, repeated concurrency tests on every event, JSONv2 on stable,
oldstable and Go 1.25, coverage, examples and Node clients
1.7.4/2.5.0. Vulnerability checks use the newest Go release available to CI.
Every job that uses Node takes the major version `NODE_VERSION` of `ci.yaml`.
`.github/sync-manifest` is the complete list of files deliberately shared across
modules; other implementations evolve independently.

`make apidiff` runs pinned `gorelease` in the root module against the newest stable v1
tag whose go.mod declares the fork module path; inherited upstream tags are excluded. It
fails on an incompatible API change and when no such tag is reachable. The `lint-v1` job
runs it with complete Git history. Set `API_BASE` to compare with a specific version.
The pinned `gorelease` needs Go 1.26 or newer (the `go` command switches toolchains
unless `GOTOOLCHAIN=local`) and a working tree with no uncommitted or untracked files.
It checks the default build of the host platform only: exported names declared only in
files with other GOOS or build tags (such as `conformance`) are not compared.

`.github/workflows/stress.yml` runs `make test-stress-load` on `ubuntu-latest` and
`macos-latest` with a 120-minute job timeout: nightly, on `workflow_dispatch`, and on
pull requests that change the workflow file, `.github/stress/` or the Makefile. It is
not a required check and not part of `ci-ok`, which is why it may use a paths filter.
A failing test fails its job; known flaky tests are not skipped. The summary is written
to the job summary, and the JSON stream and the summary are uploaded as artifacts. The
classifier selects no CI job for the workflow file and the v1 lint job for
`.github/stress/`; the `changes` job tests `.github/stress` on every run.

Benchmarks compare the PR base and head on the same runner and Go toolchain,
with ten samples per side. The pinned `sshaplygin/benchmark-report/report` action
validates the manifests and generates the report and offline replay bundle using
`.github/benchmarks/benchmark-report.json`. The report shows time, bytes and
allocations, grouped by metric. Custom metrics require `SOCKETIO_BENCH_METRICS=1`
and are not reported by CI. Results go to the job summary and an artifact;
same-repository PRs also receive an updated comment. Benchmark changes
do not fail CI based on timing thresholds. A side whose raw output has a line
starting with `--- FAIL` fails the comparison, because `go test` still exits 0
when a later repetition's `b.N=1` probe fails and the sample is lost. The
workflow exercises the report action with the collected benchmark samples.

## Conventions

- Use `gofmt -s`, wrap errors with `%w`, and return errors to callers. Library code,
  examples and README snippets never terminate the process: no `log.Fatal*`,
  `log.Panic*` or `os.Exit`; a failing example `main` panics with the error
  (`panic(err)`). golangci-lint (forbidigo) enforces this in the default-build files of
  the packages that `make lint`, `make -C v2 lint` and `make -C v2 examples` lint; the two
  Redis examples of v2 and the other gaps listed in W73 of
  [docs/V1_RELEASE_REVIEW.md](docs/V1_RELEASE_REVIEW.md#w73-forbid-fatal-exits-by-lint)
  are not covered. The exceptions are the `.github` CI tools, which report through
  their exit status, and `os.Exit` in the `TestMain` functions that set a test binary's
  exit status, whose files the configuration names.
- The test packages of the packages that start goroutines (root, `client`,
  `adapter/redis`, `engineio`, `engineio/client`, `engineio/internal/session` and the
  polling, websocket and browser transports) and `internal/browsertest` fail when
  library goroutines remain after cleanup, as do the root and `client` test packages of v2; fixtures
  must close clients and unblock callbacks.
- Reproduce a bug with a behavioral test; verify concurrency changes with `-race`.
  Test observable contracts, failure paths and boundaries. Avoid tests that only
  repeat implementation details or count documentation markers.
- Every exported identifier of the root module's non-internal packages has godoc
  that states its contract: behavior, errors, concurrency and ownership of
  arguments. golangci-lint (revive `exported`) enforces a doc comment on exported
  functions, methods, types, constants and variables there; struct fields and
  interface methods are not checked by the linter.
- Public API changes update the owning reference and consumer fixtures. Client
  APIs contain client operations; server-only operations belong to server types.
- Repository text is English. Commit and PR descriptions state the problem,
  resulting behavior and validation without generated footers or trailers.
- V1 documentation describes its current contract, defaults and limitations.
  Keep implementation chronology, completed stages and change logs in Git history.

## Documentation

Each fact has one owner; other documents link to it.

| File | Owns |
| --- | --- |
| `README.md` | V1 purpose, install, version compatibility, the server quick start and links to examples |
| `docs/V1.md` | V1 usage, lifecycle, adapters and typed events |
| `docs/PROTOCOL.md` | V1 wire behavior and interoperability limits |
| `docs/PARITY.md` | Reference implementations and behavioral test coverage |
| `docs/ARCHITECTURE.md` | V1 package boundaries and runtime model |
| `docs/V1_RELEASE_REVIEW.md` | Findings of the v1.5.0 release-readiness review, its work plan and progress |
| Godoc | Public signatures and detailed method contracts |
| `_examples/README.md` | Running and testing v1 examples |
| `CONTRIBUTING.md` | Contribution and release procedure |
| `SECURITY.md` | Supported versions and vulnerability reporting |
| `CLAUDE.md` | Development commands and repository conventions |
| `v2/README.md`, `docs/V2_PROTOCOL.md` | V2 status and protocol behavior |
| `docs/MIGRATION.md` | Migration from v1 to v2: the v2 form of each v1 declaration with its `socketio-migrate` category, wire and client upgrade, changed behavior, gradual migration. The tool links to its headings |
| `docs/API.md` | V2 API inventory and compile fixtures |
| `docs/OBSERVABILITY.md` | V2 hooks: contract, results and reasons, record keys, payload previews, OpenTelemetry spans and instruments |
| `docs/ADMIN_UI.md` | V2 contract with the Socket.IO Admin UI: events, features, modes, security, buffering, API of stage 5L-B |
| `docs/ROADMAP.md` | Future v2 work and its acceptance criteria |
| `v2/CHANGELOG.md` | V2 changes |
