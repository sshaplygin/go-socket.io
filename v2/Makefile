# The example applications, _examples/smoke, which tests them, and engineio/_examples, which is in the
# v2 module, where ./... leaves it out. The Redis examples are written against the v1 API and do not
# build: they wait for the Redis adapter (stage 4b of docs/ROADMAP.md).
EXAMPLES := $(filter-out _examples/redis-adapter%,$(patsubst %/go.mod,%,$(wildcard _examples/*/go.mod))) engineio/_examples
# Those with a copy of chat.go and of lifecycle.go.
CHAT_EXAMPLES := $(filter $(EXAMPLES),$(patsubst %/chat.go,%,$(wildcard _examples/*/chat.go)))
LIFECYCLE_EXAMPLES := $(patsubst %/lifecycle.go,%,$(wildcard _examples/*/lifecycle.go))
EXPERIMENTS := $(patsubst %/go.mod,%,$(wildcard _experiments/*/go.mod))
CONTRIB := $(patsubst %/go.mod,%,$(wildcard contrib/*/go.mod))

# Packages of test, test-race and bench; CI passes the affected packages chosen by
# .github/changes.
PKGS ?= ./...

.PHONY: all
all:
	go install ./...

.PHONY: test
test:
	go test -count=1 $(PKGS)

.PHONY: test-race
test-race:
	go test -race -count=1 $(PKGS)

.PHONY: bench
bench:
	go test -run '^$$' -bench . -benchmem $(PKGS)

.PHONY: lint
lint: vet
	gofmt -s -l . | tee /dev/stderr | test -z "$$(cat)"
	golangci-lint run ./...

# The official test suites of Engine.IO v4 and Socket.IO v5, the cases of socket.io-client and the
# comparison of the handshake with that of socket.io, against the Go server, and the cases of the
# Go client against socket.io (internal/conformance/testdata/*/README.md). Needs Node and
# conformance-deps.
.PHONY: conformance
conformance:
	go test -race -count=1 -v -tags conformance ./internal/conformance

.PHONY: conformance-deps
conformance-deps:
	npm ci --ignore-scripts --no-audit --no-fund --prefix internal/conformance/testdata/engine.io
	npm ci --ignore-scripts --no-audit --no-fund --prefix internal/conformance/testdata/socket.io

# go vet under each GOOS of the test matrix, so that a change of comments alone, which
# runs only the lint job, cannot fail a test job: a file excluded on linux, the GOOS of
# the lint job, is checked only by its own GOOS.
.PHONY: vet
vet:
	@set -e; for os in linux darwin windows; do echo "==> GOOS=$$os"; GOOS=$$os go vet ./...; done
	go vet -tags conformance ./internal/conformance

.PHONY: vuln
vuln:
	set -e; \
	govulncheck ./...; \
	for d in $(EXPERIMENTS) $(CONTRIB) $(EXAMPLES) cmd/socketio-migrate; do \
		(cd "$$d" && govulncheck ./...); \
	done

.PHONY: cover
cover:
	go test -count=1 -coverprofile=c.out ./... && go tool cover -html=c.out

# Vet, format, lint and race tests of every example. Each but engineio/_examples is a module of its own
# that replaces the v2 module, and what else of the repository it uses, with this tree. The race tests of _examples/smoke
# start the chat of each HTTP framework and use it with the Go client. The examples with the chat then
# run with socket.io-client 4 (_examples/chat-test.mjs). Needs Node and examples-deps.
.PHONY: examples
examples:
	@set -e; for d in $(CHAT_EXAMPLES); do cmp $$d/chat.go _examples/default-http/chat.go; done
	@set -e; for d in $(LIFECYCLE_EXAMPLES); do cmp $$d/lifecycle.go _examples/default-http/lifecycle.go; done
	@set -e; for d in $(EXAMPLES); do \
		echo "==> $$d"; \
		(cd $$d && go vet ./... && test -z "$$(gofmt -s -l . | tee /dev/stderr)" \
			&& golangci-lint run --config "$(CURDIR)/.golangci.yml" ./... \
			&& go test -race -count=1 ./...); \
	done
	node _examples/chat-test.mjs $(CHAT_EXAMPLES)

.PHONY: examples-deps
examples-deps:
	npm ci --ignore-scripts --no-audit --no-fund --prefix _examples

# The package graph check of docs/API.md: no import cycle and the layering of the
# roadmap (the root never imports adapter/, adaptertest/, client/, contrib/ or
# internal/fixtures/; engineio, parser and logger never import the root).
.PHONY: graph
graph:
	go test -count=1 -run '^(TestPackageGraph|TestForbiddenEdge)$$' .

# The G2 check of docs/API.md (Frozen contract): no unresolved marker in docs/API.md or in
# the comments of the frozen declarations, and no bare any in an exported frozen signature, func type or struct field.
.PHONY: freeze
freeze:
	go test -count=1 -run '^(TestFrozenContract|TestAnyUsesDetects)$$' .

# The gate evidence of ROADMAP wave 2A: the compile fixtures, the package graph and the
# frozen-contract check. The inventory check keeps docs/API.md complete.
.PHONY: g2
g2: graph freeze fixtures

# The compile fixtures and the inventory check of g2, and the hook and record lists of
# docs/OBSERVABILITY.md.
.PHONY: fixtures
fixtures:
	go test -count=1 -run '^(TestCompileContracts|TestInventory.*|TestObservabilityDocLists)$$' .

# First the isolation check (the Stage 1b DoD line "_experiments stays standalone", see
# docs/ROADMAP.md): no root-module import of an _experiments package, no go.work, every
# Go file under a go.mod of its own. Then vet, gofmt, golangci-lint (root config) and race
# tests in every standalone _experiments module; stops at the first failure, prints
# nothing when there are none.
.PHONY: experiments
experiments:
	@deps="$$(go list -deps -test -f '{{.Dir}}' ./...)" || { echo "_experiments check: go list failed (an unresolvable import in the root module also fails here)" >&2; exit 1; }; \
	bad="$$(echo "$$deps" | grep '/_experiments/')$$(git ls-files go.work)$$(git ls-files '_experiments/*.go' | while read f; do d=$$(dirname $$f); until [ -e $$d/go.mod ] || [ $$d = _experiments ]; do d=$$(dirname $$d); done; [ -e $$d/go.mod ] || echo $$f; done)"; \
	test -z "$$bad" || { echo "_experiments must stay standalone: root import, go.work or Go file outside a module:" >&2; echo "$$bad" >&2; exit 1; }
	@set -e; for d in $(EXPERIMENTS); do \
		echo "==> $$d"; \
		(cd $$d && go vet ./... && test -z "$$(gofmt -s -l . | tee /dev/stderr)" \
			&& golangci-lint run --config "$(CURDIR)/.golangci.yml" ./... \
			&& go test -race -count=1 ./...); \
	done

# Vet, format, lint and race tests of every contrib module: each has its own go.mod, which
# replaces the v2 module with this tree, so `./...` of the v2 module does not reach it. The
# tests also run without the race detector: contrib/admin recognizes its adapter factory by its
# code address, which depends on what the compiler inlines.
.PHONY: contrib
contrib:
	@set -e; for d in $(CONTRIB); do \
		echo "==> $$d"; \
		(cd $$d && go vet ./... && test -z "$$(gofmt -s -l . | tee /dev/stderr)" \
			&& golangci-lint run --config "$(CURDIR)/.golangci.yml" ./... \
			&& go test -race -count=1 ./... && go test -count=1 ./...); \
	done
	cd contrib/admin && go vet -tags browsertest ./browsertest \
		&& golangci-lint run --config "$(CURDIR)/.golangci.yml" --build-tags browsertest ./browsertest

# Vet, format, lint and race tests of the migration tool, a module of its own. Its tests rewrite the
# subjects of its testdata and build the result with the v2 module of this tree, for which the go
# command has to be at least as new as the go directive of v2: the variable makes an older one fail
# the tests instead of skipping that part.
.PHONY: migrate
migrate:
	cd cmd/socketio-migrate && go vet ./... && test -z "$$(gofmt -s -l . | tee /dev/stderr)" \
		&& golangci-lint run --config "$(CURDIR)/.golangci.yml" ./... \
		&& SOCKETIO_MIGRATE_REQUIRE_BUILD=1 go test -race -count=1 ./...

# The tests of contrib/admin with the official Admin UI in a headless Chrome: $CHROME, or the
# google-chrome, chromium or chrome of PATH. Needs admin-browser-deps, which needs Node.
# ADMIN_BROWSER_COUNT repeats the tests; ADMIN_BROWSER_SHOTS=<directory> keeps pictures of the pages.
ADMIN_BROWSER_COUNT ?= 1

.PHONY: admin-browser
admin-browser:
	cd contrib/admin && go test -race -tags browsertest -count=$(ADMIN_BROWSER_COUNT) -timeout 30m -v ./browsertest

.PHONY: admin-browser-deps
admin-browser-deps:
	npm ci --ignore-scripts --no-audit --no-fund --prefix contrib/admin/testdata
