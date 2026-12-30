# Understudy build and gate targets.
#
# Every gate prints what it ran, and the counts, so a gate that silently checked
# nothing cannot pass for green.

SHELL := bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := test

GO        ?= go
PKGS      ?= ./...
VERSION   ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# -trimpath keeps local paths out of the binary, so builds of the same commit are
# comparable; the version string still carries the VCS revision via build info.
BUILDFLAGS := -trimpath -ldflags "-s -w -X main.version=$(VERSION)"

# Cross targets: the observer must be the same code on all three placements.
TARGETS := linux/s390x linux/amd64 linux/arm64 darwin/arm64 darwin/amd64
# sha256sum on Linux, shasum on macOS; both read and write the same SHA256SUMS format.
SHA256 := $(shell command -v sha256sum >/dev/null && echo sha256sum || echo shasum -a 256)

# s390x is big-endian. Tests run under qemu in an s390x container so byte-order bugs
# show up on the laptop, not on the customer's LPAR. Named volumes cache modules/builds.
GO_IMAGE ?= golang:1.26
S390X_RUN := docker run --rm --platform linux/s390x \
	-v "$(CURDIR)":/src -w /src \
	-v understudy-gomod-s390x:/go/pkg/mod \
	-v understudy-gocache-s390x:/root/.cache/go-build \
	$(GO_IMAGE)

# Integration tests against the lab (`docker compose -f lab/compose.yaml up -d` first).
# Native runs reach the brokers on their EXTERNAL listeners; the s390x container joins
# the lab network and uses INTERNAL ones.
IT_PREFIX  ?= understudy-it-java
IT_HOST    := localhost:9092,localhost:9093,localhost:9094
IT_NETWORK := broker-1:29092,broker-2:29092,broker-3:29092

# Static s390x test binaries + runner for a real s390x host (see scripts/s390x-kit-run.sh).
KIT := dist/s390x-tests

.PHONY: build cross release release-check test test-s390x test-darwin-amd64 it it-s390x it-aio it-lab3 it-seed s390x-kit html-smoke vet fmt-check mutation-targets check clean

build:
	CGO_ENABLED=0 $(GO) build $(BUILDFLAGS) -o bin/understudy ./cmd/understudy
	./bin/understudy version

cross:
	@for t in $(TARGETS); do \
	  os=$${t%/*}; arch=$${t#*/}; out=dist/understudy-$$os-$$arch; \
	  echo "+ GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 go build -o $$out"; \
	  GOOS=$$os GOARCH=$$arch CGO_ENABLED=0 $(GO) build $(BUILDFLAGS) -o $$out ./cmd/understudy; \
	  file $$out; \
	done

# Release assets for the git tag TAG (vX.Y.Z): the five binaries the README quick start
# downloads, built with TAG as their version, and SHA256SUMS over them. Stale binaries are
# removed first, so SHA256SUMS lists exactly this build. .github/workflows/release.yml
# publishes them; CI runs this on every pull request with a test tag.
release:
	@[[ "$(TAG)" == v* ]] || { echo "FAIL: usage: make release TAG=vX.Y.Z" >&2; exit 1; }
	rm -f dist/understudy-* dist/SHA256SUMS
	$(MAKE) cross VERSION=$(TAG)
	cd dist && $(SHA256) understudy-* > SHA256SUMS
	$(MAKE) release-check TAG=$(TAG)

# Fails unless dist/ holds one binary per target, SHA256SUMS lists each once and matches,
# and the binary for this machine says it is TAG.
release-check:
	@[[ "$(TAG)" == v* ]] || { echo "FAIL: usage: make release-check TAG=vX.Y.Z" >&2; exit 1; }
	@want=$(words $(TARGETS)); n=$$(ls dist/understudy-* | wc -l | tr -d ' '); \
	  sums=$$(wc -l < dist/SHA256SUMS | tr -d ' '); \
	  [[ $$n == $$want && $$sums == $$want ]] || { echo "FAIL: $$n binaries in dist/ and $$sums in SHA256SUMS, want $$want" >&2; exit 1; }; \
	  echo "ok: $$n binaries, $$sums checksums"
	cd dist && $(SHA256) -c SHA256SUMS
	@bin=dist/understudy-$$($(GO) env GOOS)-$$($(GO) env GOARCH); out=$$($$bin version); echo "$$bin version: $$out"; \
	  [[ "$$out" == "understudy $(TAG) "* ]] || { echo "FAIL: $$bin doesn't say it is $(TAG)" >&2; exit 1; }

test:
	bash scripts/gotest-count.sh $(PKGS)

test-s390x:
	$(S390X_RUN) bash scripts/gotest-count.sh $(PKGS)

# Intel Macs: the tests are built as darwin/amd64, cgo off like the shipped binary. On
# Apple silicon they run under Rosetta, which must be installed.
test-darwin-amd64:
	GOOS=darwin GOARCH=amd64 CGO_ENABLED=0 bash scripts/gotest-count.sh $(PKGS)

it-seed:
	bash lab/seed-java-batches.sh $(IT_PREFIX)

# The 3-broker lab runs the codec tests; TestLive* need the M1 all-in-one lab (it-aio).
it: it-seed
	UNDERSTUDY_IT_BOOTSTRAP=$(IT_HOST) UNDERSTUDY_IT_JAVA_PREFIX=$(IT_PREFIX) \
	  bash scripts/gotest-count.sh -tags integration -skip TestLive ./internal/...

it-s390x: it-seed
	docker run --rm --platform linux/s390x --network understudy-lab \
	  -e UNDERSTUDY_IT_BOOTSTRAP=$(IT_NETWORK) -e UNDERSTUDY_IT_JAVA_PREFIX=$(IT_PREFIX) \
	  -v "$(CURDIR)":/src -w /src \
	  -v understudy-gomod-s390x:/go/pkg/mod -v understudy-gocache-s390x:/root/.cache/go-build \
	  $(GO_IMAGE) bash scripts/gotest-count.sh -tags integration -skip TestLive ./internal/...

# M1 lab (bash lab/aio/up.sh): metadata, configs, RTT and the known-offset E2E test, and
# (M3) the SASL_SSL listener on 9095 with the lab's CA and password (lab/aio/certs.sh).
# The password is read from its file at run time; make prints the command, not the value.
# internal/run's live tests take about 15 minutes with catch-up's; go test's default 10 min
# timeout panics, which skips t.Cleanup and leaves a test's quota set on the lab.
# -p 1 runs one package at a time: a live test that sets a quota on the lab's replay
# client (shadow's, in internal/run) must not throttle another package's timing tests.
it-aio:
	UNDERSTUDY_IT_BOOTSTRAP=localhost:9092 \
	  UNDERSTUDY_IT_SASL_BOOTSTRAP=localhost:9095 UNDERSTUDY_IT_SASL_CA=$(CURDIR)/lab/aio/secrets/ca.pem \
	  UNDERSTUDY_IT_SASL_PASSWORD="$$(cat lab/aio/secrets/sasl.password)" \
	  bash scripts/gotest-count.sh -p 1 -tags integration -run TestLive -timeout 30m ./internal/...

# The 3-broker lab (docker compose -f lab/compose.yaml up -d first; this brings nothing up):
# broker-loss's live tests, which restart broker-2, shadow's rack tests (the rack check and K5,
# the tail reading from its rack's follower), and the seven runs on record sizes, about 5 of the
# 15 minutes. Only TestLab3* run, with the count printed.
# -p 1 runs one package at a time: K5 in ./internal/replay/ must not run beside run's
# broker-loss tests, which restart and stop broker-2.
it-lab3:
	UNDERSTUDY_IT_LAB3=1 UNDERSTUDY_IT_BOOTSTRAP=$(IT_HOST) \
	  bash scripts/gotest-count.sh -p 1 -tags integration -run TestLab3 -timeout 30m ./internal/run/ ./internal/replay/

s390x-kit:
	mkdir -p $(KIT)
	GOOS=linux GOARCH=s390x CGO_ENABLED=0 $(GO) build $(BUILDFLAGS) -o $(KIT)/understudy ./cmd/understudy
	GOOS=linux GOARCH=s390x CGO_ENABLED=0 $(GO) test -c -o $(KIT)/understudy-cmd.test ./cmd/understudy
	GOOS=linux GOARCH=s390x CGO_ENABLED=0 $(GO) test -c -tags integration -o $(KIT)/consume-integration.test ./internal/consume
	GOOS=linux GOARCH=s390x CGO_ENABLED=0 $(GO) test -c -o $(KIT)/franz-kbin.test github.com/twmb/franz-go/pkg/kbin
	GOOS=linux GOARCH=s390x CGO_ENABLED=0 $(GO) test -c -o $(KIT)/franz-kmsg.test github.com/twmb/franz-go/pkg/kmsg
	cp scripts/s390x-kit-run.sh $(KIT)/run.sh
	@echo "kit ready: scp -r $(KIT) <host>:/tmp/understudy-kit && ssh <host> bash /tmp/understudy-kit/run.sh"

# The HTML report in a real browser: first one bad page for each check, then the good ones (offline,
# downloads, layout on a phone and a computer, light and dark, paper). It needs Google Chrome or
# Chromium, or CHROME_BIN with its path, and fails without one. With HTML_SMOKE_PICTURES=<absolute
# folder outside the repo> it saves a picture of each good page there.
html-smoke:
	bash scripts/gotest-count.sh -tags chrome -run '^TestSmoke' ./internal/report/

# -tags: otherwise vet never compiles the integration tests and the browser's.
vet:
	$(GO) vet -tags integration,chrome $(PKGS)

# gofmt -l prints files that need formatting; any output is a failure.
fmt-check:
	@files=$$(gofmt -l $$(git ls-files '*.go'; git ls-files --others --exclude-standard '*.go')); \
	if [ -n "$$files" ]; then echo "gofmt needed:"; echo "$$files"; exit 1; fi; \
	echo "gofmt: $$( (git ls-files '*.go'; git ls-files --others --exclude-standard '*.go') | wc -l | tr -d ' ') files clean"

# Every mutation row's target must occur exactly once, or mutate.sh can't apply it and the
# row tests nothing. The self-test proves the check rejects planted bad rows first.
mutation-targets:
	python3 -I scripts/mutation-targets.py --self-test
	python3 -I scripts/mutation-targets.py . testdata/mutations/*.tsv

check: vet fmt-check mutation-targets test

clean:
	rm -rf bin dist
