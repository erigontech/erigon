ifeq ($(OS),Windows_NT)
  SHELL := bash
else
  SHELL := /bin/bash
endif

GO ?= go # if using docker, should not need to be installed/linked
GOAMD64_VERSION ?= v2 # See https://go.dev/wiki/MinimumRequirements#microarchitecture-support
GOBINREL := build/bin
export GOBIN := $(CURDIR)/$(GOBINREL)
export GOEXPERIMENT ?= jsonv2
GOARCH ?= $(shell go env GOHOSTARCH)
GOEXE := $(shell $(GO) env GOEXE 2>/dev/null)
UNAME := $(shell uname) # Supported: Darwin, Linux
DOCKER := $(shell command -v docker 2> /dev/null)
DOCKER_BINARIES ?= "erigon"

GIT_COMMIT ?= $(shell git rev-list -1 HEAD)
SHORT_COMMIT := $(shell echo $(GIT_COMMIT) | cut -c 1-8)
GIT_BRANCH ?= $(shell git rev-parse --abbrev-ref HEAD)

# GIT_TAG is the exact release tag at HEAD (e.g. v3.5.0) when building from a
# tagged release, and empty otherwise. It is build provenance only; the
# advertised version comes from db/version (see NodeVersion). Earlier this used
# `git describe`, which on an untagged branch anchored to an unrelated older
# tag and produced a misleading value. The grep allowlist keeps untrusted tag
# names (git refs permit shell metacharacters) out of the -ldflags shell line.
# Override via the environment.
GIT_TAG    ?= $(shell git tag --points-at HEAD --list 'v*' 2>/dev/null | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$$' | head -n 1)

ERIGON_USER ?= erigon
# if using volume-mounting data dir, then must exist on host OS
DOCKER_UID ?= $(shell id -u)
DOCKER_GID ?= $(shell id -g)
DOCKER_TAG ?= erigontech/erigon:latest

# check_tools: parse-time guard for tools used in $(shell ...) := variables;
# fails with a clear message instead of a raw "command not found".
# $(1) = space-separated tool names, $(2) = feature name shown in the error.
check_tools = $(foreach t,$(1),$(if $(shell command -v $(t) 2>/dev/null),,$(error $(2): required tool '$(t)' not found in PATH)))

# Variables below for building on host OS, and are ignored for docker
#
# Pipe error below to /dev/null since Makefile structure kind of expects
# Go to be available, but with docker it's not strictly necessary
CGO_CFLAGS := $(shell $(GO) env CGO_CFLAGS 2>/dev/null) # don't lose default
#CGO_CFLAGS += -DMDBX_FORCE_ASSERTIONS=0 # Enable MDBX's asserts by default in 'main' branch and disable in releases
#CGO_CFLAGS += -DMDBX_DISABLE_VALIDATION=0 # Can disable it on CI by separated PR which will measure perf impact.
#CGO_CFLAGS += -DMDBX_ENABLE_PROFGC=1 # Disabled by default; enable for MDBX GC profiling
#CGO_CFLAGS += -DMDBX_ENABLE_PGOP_STAT=0 # Disabled by default, but may be useful for performance debugging
#CGO_CFLAGS += -DMDBX_ENV_CHECKPID=0 # Erigon doesn't do fork() syscall


CGO_CFLAGS += -D__BLST_PORTABLE__

# Configure GOAMD64 env.variable for AMD64 architecture:
ifeq ($(GOARCH),amd64)
	CPU_ARCH= GOAMD64=${GOAMD64_VERSION}
	# gcc and clang spell the v1 baseline "x86-64"; "x86-64-v1" is not a valid -march.
	CGO_MARCH := -march=$(strip $(if $(filter v1,$(GOAMD64_VERSION)),x86-64,x86-64-$(GOAMD64_VERSION)))
endif

CGO_CFLAGS += -Wno-enum-int-mismatch -Wno-strict-prototypes -Wno-unused-but-set-variable -O3 -DNDEBUG $(CGO_MARCH)
# Lets clang skip the gcc-only flag above. gcc does not know it and reports it next to any other warning, so leave it
# out only for gcc; other or unknown compilers keep it. make < 4.4 does not pass a command-line CC to $(shell).
CGO_CC := $(shell $(if $(filter command line,$(origin CC)),CC='$(CC)') $(GO) env CC 2>/dev/null)
ifeq (,$(findstring Free Software Foundation,$(if $(CGO_CC),$(shell $(CGO_CC) --version 2>/dev/null))))
	CGO_CFLAGS += -Wno-unknown-warning-option
endif

CGO_LDFLAGS := $(shell $(GO) env CGO_LDFLAGS 2> /dev/null)
CGO_LDFLAGS += -O3 -g

ifeq ($(shell uname -s), Darwin)
	ifeq ($(filter-out 13.%,$(shell sw_vers --productVersion)),)
		CGO_LDFLAGS += -mmacosx-version-min=13.3
	endif
endif

ifeq ($(origin CGO_CXXFLAGS),undefined)
	CGO_CXXFLAGS := -g -O3 -DNDEBUG
endif
CGO_CXXFLAGS += $(CGO_MARCH)
export CGO_CXXFLAGS

BUILD_TAGS =

override BUILD_TAGS := $(BUILD_TAGS),$(EXTRA_BUILD_TAGS)

PACKAGE = github.com/erigontech/erigon

# Add to user provided GO_FLAGS. Insert it after a bunch of other stuff to allow overrides, and before tags to maintain BUILD_TAGS (set that instead if you want to modify it).

GO_RELEASE_FLAGS := -trimpath -buildvcs=false \
	-ldflags "-X ${PACKAGE}/db/version.GitCommit=${GIT_COMMIT} -X ${PACKAGE}/db/version.GitBranch=${GIT_BRANCH} -X ${PACKAGE}/db/version.GitTag=${GIT_TAG}"
GO_BUILD_ENV = GOARCH=${GOARCH} ${CPU_ARCH} CGO_CFLAGS="$(CGO_CFLAGS)" CGO_LDFLAGS="$(CGO_LDFLAGS)" GOPRIVATE="$(GOPRIVATE)"

# Basic release build. Pass EXTRA_BUILD_TAGS if you want to modify the tags set.
GOBUILD = $(GO_BUILD_ENV) $(GO) build $(GO_RELEASE_FLAGS) $(GO_FLAGS) -tags $(BUILD_TAGS)
DLV_GO_FLAGS := -gcflags='all="-N -l" -trimpath=false'
GO_BUILD_DEBUG = $(GO_BUILD_ENV) CGO_CFLAGS="$(CGO_CFLAGS) -DMDBX_DEBUG=1" $(GO) build $(DLV_GO_FLAGS) $(GO_FLAGS) -tags $(BUILD_TAGS),debug
GODEBUG ?= cgocheck=0

# Defaults suitable for local use on a reasonable machine; adjust as conditions
# change. CI can override via GO_FLAGS.
default_test_timeout      := 20m
default_test_race_timeout := 60m

GOTEST_PACKAGES = ./...
GOTEST_CMD = $(GO_BUILD_ENV) GODEBUG=$(GODEBUG) GOTRACEBACK=1 $(GO) test
GOTEST = $(GOTEST_CMD) $(GO_FLAGS) $(GOTEST_PACKAGES)

GOINSTALL = go install -trimpath
GOLANGCI = $(GO) tool -modfile=golangci-lint.mod golangci-lint

OS = $(shell uname -s)
ARCH = $(shell uname -m)

ifeq ($(OS),Darwin)
PROTOC_OS := osx
ifeq ($(ARCH),arm64)
ARCH = aarch_64
endif
endif
ifeq ($(OS),Linux)
PROTOC_OS = linux
endif

PROTOC_VERSION = 37.1
PROTOC_INCLUDE = build/include/google
PROTO_PATH = node/interfaces

# TLC needs a JVM, which nothing else here builds against, so both it and the
# checker are installed under build/ like protoc, and `clean` covers them.
TLA_VERSION = 1.8.0
JDK_VERSION = 21
JDK_DIR = build/jdk
TLA_JAR = $(GOBINREL)/tla2tools-$(TLA_VERSION).jar
ifeq ($(OS),Darwin)
JDK_OS = mac
endif
ifeq ($(OS),Linux)
JDK_OS = linux
endif
ifeq ($(ARCH),x86_64)
JDK_ARCH = x64
else
JDK_ARCH = aarch64
endif
JAVA = $(CURDIR)/$(JDK_DIR)/bin/java

default: all

## go-version:                        print and verify go version
go-version:
	@if [ $(shell $(GO) version | cut -c 16-17) -lt 27 ]; then \
		echo "minimum required Golang version is 1.27"; \
		exit 1 ;\
	fi

## validate_docker_build_args:        ensure docker build args are valid
validate_docker_build_args:
	@echo "Docker build args:"
	@echo "    DOCKER_UID: $(DOCKER_UID)"
	@echo "    DOCKER_GID: $(DOCKER_GID)\n"
	@echo "Ensuring host OS user exists with specified UID/GID..."
	@if [ "$(UNAME)" = "Darwin" ]; then \
		dscl . list /Users UniqueID | grep "$(DOCKER_UID)"; \
	elif [ "$(UNAME)" = "Linux" ]; then \
		cat /etc/passwd | grep "$(DOCKER_UID):$(DOCKER_GID)"; \
	fi
	@echo "✔️ host OS user exists: $(shell id -nu $(DOCKER_UID))"

## docker:                            validate and build with docker
docker: 
	DOCKER_BUILDKIT=1 $(DOCKER) build -t ${DOCKER_TAG} \
		--build-arg "BUILD_DATE=$(shell date +"%Y-%m-%dT%H:%M:%S:%z")" \
		--build-arg VCS_REF=${GIT_COMMIT} \
		--build-arg BINARIES="${DOCKER_BINARIES}" \
		${DOCKER_FLAGS} \
		.

xdg_data_home :=  ~/.local/share
ifdef XDG_DATA_HOME
	xdg_data_home = $(XDG_DATA_HOME)
endif
xdg_data_home_subdirs = $(xdg_data_home)/erigon $(xdg_data_home)/erigon-grafana $(xdg_data_home)/erigon-prometheus

## setup_xdg_data_home:               TODO
setup_xdg_data_home:
	mkdir -p $(xdg_data_home_subdirs)
	ls -aln $(xdg_data_home) | grep -E "472.*0.*erigon-grafana" || chown -R 472:0 $(xdg_data_home)/erigon-grafana
	@echo "✔️ xdg_data_home setup"
	@ls -al $(xdg_data_home)

## docker-compose:                    validate build args, setup xdg data home, and run docker-compose up
docker-compose: validate_docker_build_args setup_xdg_data_home
	docker compose up

## dbg                                debug build allows see C stack traces, run it with GOTRACEBACK=crash. You don't need debug build for C pit for profiling. To profile C code use SETCGOTRCKEBACK=1
dbg:
	$(GO_BUILD_DEBUG) -o $(GOBIN)/ ./cmd/...

.PHONY: %.cmd
# Deferred (=) because $* isn't defined until the rule is executed.
%.cmd: override OUTPUT = $(GOBIN)/$*$(GOEXE)
%.cmd:
	@echo Building '$(OUTPUT)'
	cd ./cmd/$* && $(GOBUILD) -o $(OUTPUT)
	@echo "Run \"$(OUTPUT)/$*\" to launch $*."

## geth:                              run erigon (TODO: remove?)
geth: erigon

## erigon:                            build erigon
erigon: go-version erigon.cmd
	@rm -f $(GOBIN)/tg$(GOEXE) # Remove old binary to prevent confusion where users still use it because of the scripts

COMMANDS += capcli
COMMANDS += downloader
COMMANDS += integration
COMMANDS += pics
COMMANDS += rpcdaemon
COMMANDS += rpctest
COMMANDS += sentry
COMMANDS += txpool
COMMANDS += evm
COMMANDS += caplin
COMMANDS += snapshots
COMMANDS += mcp

# build each command using %.cmd rule
$(COMMANDS): %: %.cmd

## all:                               run erigon with all commands
all: erigon $(COMMANDS)

## db-tools:                          build db tools
db-tools:
ifeq ($(GOEXE),.exe)
	@echo "db-tools is not supported on Windows. Use WSL or Docker."
	@exit 1
else
	@echo "Building db-tools"

	go mod vendor
	cd vendor/github.com/erigontech/mdbx-go && MDBX_BUILD_TIMESTAMP=unknown make tools
	mkdir -p $(GOBIN)
	cd vendor/github.com/erigontech/mdbx-go/libmdbx && cp mdbx_chk $(GOBIN) && cp mdbx_copy $(GOBIN) && cp mdbx_dump $(GOBIN) && cp mdbx_drop $(GOBIN) && cp mdbx_load $(GOBIN) && cp mdbx_stat $(GOBIN)
	rm -rf vendor
	@echo "Run \"$(GOBIN)/mdbx_stat -h\" to get info about mdbx db file."
endif

test-filtered: export ERIGON_SKIP_CL_SPECTEST = true
test-filtered:
	@if $(GO) list $(GOTEST_PACKAGES) | grep -qx 'github.com/erigontech/erigon/cl/ssz/sszspecs'; then \
		tools/test-fixtures.sh test-fixtures.json test-fixtures-cache ssz_specs; \
	fi
	@_rd=""; \
	_cleanup() { [ -n "$$_rd" ] && hdiutil detach -force "$$_rd" >/dev/null 2>&1 || true; }; \
	trap _cleanup EXIT; \
	if [ -z "$${ERIGON_EXECUTION_TESTS_TMPDIR:-}" ] && [ "$$(uname -s)" = "Darwin" ]; then \
		_rd=$$(bash tools/create-ramdisk) || true; \
		if [ -n "$$_rd" ]; then \
			export ERIGON_EXECUTION_TESTS_TMPDIR="$$_rd"; \
			echo "ramdisk: $$_rd"; \
		fi; \
	fi; \
	(set -o pipefail && $(GOTEST) 2>&1 | ./tools/filter-test-output | tee run.log)

test-short: override GO_FLAGS += -short -failfast
test-short: test-filtered

test-all: override GO_FLAGS := -timeout $(default_test_timeout) $(GO_FLAGS)
test-all: test-filtered

## test-cl-crypto-pq:                 test and lint cl/crypto/pq with and without leanvm
ifneq ($(filter test-cl-crypto-pq,$(MAKECMDGOALS)),)
$(call check_tools,yq,test-cl-crypto-pq target)
endif
.PHONY: test-cl-crypto-pq
ifeq ($(shell uname -s),Linux)
CL_CRYPTO_PQ_LINK := ldflags=$$($(GO) -C cl/crypto/pq env CGO_LDFLAGS) && CGO_LDFLAGS="$$ldflags -Wl,--no-relax"
endif
test-cl-crypto-pq: export CGO_ENABLED := 1
test-cl-crypto-pq:
	$(GO) -C cl/crypto/pq mod tidy -diff
	$(GO) -C cl/crypto/pq test ./...
	$(CL_CRYPTO_PQ_LINK) $(GO) -C cl/crypto/pq test -tags leanvm ./...
	set -e; cd cl/crypto/pq; \
	cfg=$$(mktemp ../../../golangci-pq-XXXXXX); \
	trap 'rm -f "$$cfg"' EXIT; \
	yq '.linters.settings.gocritic.enabled-checks -= ["ruleguard"] | del(.linters.settings.gocritic.settings.ruleguard)' ../../../.golangci.yml > "$$cfg"; \
	$(GO) tool -modfile=../../../golangci-lint.mod golangci-lint run --config "$$cfg" ./...; \
	$(GO) tool -modfile=../../../golangci-lint.mod golangci-lint run --config "$$cfg" --build-tags leanvm ./...

## test-unwind:                       execution suites affected by commitment batching
.PHONY: test-unwind
test-unwind: override GOTEST_PACKAGES = ./execution/engineapi ./execution/execmodule ./execution/execmodule/execmoduletester ./execution/stagedsync ./execution/stagedsync/stageloop
test-unwind: override GO_FLAGS := -timeout=20m -count=1 $(GO_FLAGS)
test-unwind:
	$(GOTEST)
	$(GOTEST_CMD) -run '^TestRecreatedStorageBranchSurvivesNextBlock$$' $(GO_FLAGS) ./execution/tests

.PHONY: test-reorg-schedules
test-reorg-schedules: override GOTEST_PACKAGES = ./execution/engineapi
test-reorg-schedules: override GO_FLAGS := -timeout=25m -count=1 -run '^TestEngineApiReorgSchedules$$' -v $(GO_FLAGS)
test-reorg-schedules:
	$(GOTEST)

## test-fixtures:                      download & verify all pinned test fixture tarballs
.PHONY: test-fixtures
test-fixtures: test-fixtures-cl
	tools/test-fixtures.sh

## test-fixtures-cl:                   download & extract only the cl_mainnet tarball
# cl/spectest excludes these forks: stale or experimental fixtures that
# don't pass against caplin yet. Apply post-extract so the exclusions
# also hold under `make test-all` / `make test-group` / etc., not just
# under `cd cl/spectest && make tests`.
.PHONY: test-fixtures-cl
test-fixtures-cl:
	tools/test-fixtures.sh test-fixtures.json test-fixtures-cache cl_mainnet
	rm -rf test-fixtures-cache/cl_mainnet/tests/mainnet/eip6110
	rm -rf test-fixtures-cache/cl_mainnet/tests/mainnet/whisk
	rm -rf test-fixtures-cache/cl_mainnet/tests/mainnet/eip7441
	rm -rf test-fixtures-cache/cl_mainnet/tests/mainnet/eip7805
	rm -rf test-fixtures-cache/cl_mainnet/tests/mainnet/izar # until main supports Izar: https://github.com/erigontech/erigon/issues/27571

## test-fixtures-ssz:                  download & extract only the ssz-specs conformance vectors
.PHONY: test-fixtures-ssz
test-fixtures-ssz:
	tools/test-fixtures.sh test-fixtures.json test-fixtures-cache ssz_specs

## test-fixtures-eest:                 download & extract only the EEST tarballs (eest_stable, eest_devnet, eest_benchmark)
.PHONY: test-fixtures-eest
test-fixtures-eest:
	tools/test-fixtures.sh test-fixtures.json test-fixtures-cache eest_stable eest_devnet eest_benchmark

## test-fixtures-zkevm:                download & extract only the zkevm execution-witness tarball (eest_zkevm)
.PHONY: test-fixtures-zkevm
test-fixtures-zkevm:
	tools/test-fixtures.sh test-fixtures.json test-fixtures-cache eest_zkevm

## test-fixtures-legacy:                download & extract the pinned legacy execution-test tarballs
.PHONY: test-fixtures-legacy
test-fixtures-legacy:
	tools/test-fixtures.sh test-fixtures.json test-fixtures-cache legacy_tests legacy_cancun

# EEST spec tests: run cmd/evm runners (statetest, transactiontest, blocktest,
# enginextest, zkevmtest) against EEST fixtures. The shard list, workers, and
# failure budgets live in tools/eest-spec-shards.yml (single source of truth
# shared with .github/workflows/test-eest-spec.yml's load-matrix job and
# tools/run-eest-spec-test.sh's runtime lookup). Shards whose names contain
# "-race" dispatch through the race-instrumented evm.race binary so race
# coverage works without polluting the non-race shards. Each shard provisions
# only its own fixture set (via tools/run-eest-spec-test.sh); all corpora
# together are 20G+ extracted and don't fit on the smaller CI runner disks.
.PHONY: evm.race
evm.race:
	$(GO_BUILD_ENV) $(GO) build -race $(GO_FLAGS) -tags $(BUILD_TAGS) -o $(GOBIN)/evm.race ./cmd/evm

# Parse the shard list only when an eest-spec-* goal is requested, so unrelated
# targets (e.g. `make erigon`) neither require yq/jq nor pay the parse cost.
ifneq ($(filter eest-spec-%,$(MAKECMDGOALS)),)
$(call check_tools,yq jq,eest-spec targets)

EEST_SPEC_RACE_SHARDS := $(shell yq -o=json '.' tools/eest-spec-shards.yml | jq -r '.[].shard | select(test("-race"))')
EEST_SPEC_SHARDS      := $(shell yq -o=json '.' tools/eest-spec-shards.yml | jq -r '.[].shard | select(test("-race") | not)')

.PHONY: $(addprefix eest-spec-,$(EEST_SPEC_SHARDS)) $(addprefix eest-spec-,$(EEST_SPEC_RACE_SHARDS))

$(addprefix eest-spec-,$(EEST_SPEC_SHARDS)): eest-spec-%: evm
	@bash tools/run-eest-spec-test.sh "$*"

$(addprefix eest-spec-,$(EEST_SPEC_RACE_SHARDS)): eest-spec-%: evm.race
	@EVM_BIN=$(GOBIN)/evm.race bash tools/run-eest-spec-test.sh "$*"
endif

## check-eest-shards:                  verify EEST shard coverage
.PHONY: check-eest-shards
check-eest-shards:
	@set -e; for corpus in eest_stable eest_devnet eest_zkevm; do \
		bash tools/test-fixtures.sh --download-only test-fixtures.json test-fixtures-cache "$$corpus"; \
		dir="test-fixtures-cache/$$corpus"; \
		mkdir -p "$$dir/fixtures/.meta"; \
		tar -xzf "$$dir.tar.gz" -C "$$dir" fixtures/.meta/index.json; \
	done
	@bash tools/check-eest-shard-coverage.sh

# -z stops git quoting non-ASCII names; sed cuts file names before make splits words; --untracked fails under submodule.recurse=true.
BENCH_PACKAGES = $(sort $(shell git grep -z --untracked --no-recurse-submodules --no-color -G -l '^func Benchmark' -- '*_test.go' | tr '\0' '\n' | sed 's|^|./|; s|/[^/]*$$|/|'))

## test-bench:                         check the benchmarks compile and run
test-bench: override GO_FLAGS += -run=^$$ -bench=. -benchtime=1x -short -timeout=5m
## test-bench-build:                   build the benchmark test binaries without running tests or benchmarks
test-bench-build: override GO_FLAGS += -run=^$$
test-bench test-bench-build: GOTEST_PACKAGES = $(BENCH_PACKAGES)
test-bench test-bench-build:
	$(GOTEST)

## fuzz PKG=<pkg> FUZZ=<FuzzName> [FUZZTIME=60s]:  run one Go fuzz target (see docs/fuzzing.md)
.PHONY: fuzz
fuzz:
	@if [ -z "$(FUZZ)" ] || [ -z "$(PKG)" ]; then \
		echo "usage: make fuzz PKG=<pkg> FUZZ=<FuzzName> [FUZZTIME=60s]"; \
		echo "   e.g. make fuzz PKG=./db/seg FUZZ=FuzzCompress FUZZTIME=30s"; \
		exit 2; \
	fi
	$(GO) test $(PKG) -run '^$$' -fuzz '^$(FUZZ)$$' -fuzztime $(or $(FUZZTIME),60s)

test-all-race: override GO_FLAGS := -timeout $(default_test_race_timeout) $(GO_FLAGS) -race
test-all-race: test-filtered

## check-generated:                     verify go.mod/go.sum are tidy
check-generated:
	@go mod tidy
	@if ! git diff --exit-code -- go.mod go.sum; then \
		echo "ERROR: go.mod or go.sum is out of date. Run 'go mod tidy' and commit."; exit 1; fi

## check-large-files BASE=<ref>:        check for files >1MB added vs BASE (default: main)
check-large-files:
	@bash .github/workflows/scripts/check-large-files.sh "$(or $(BASE),main)"

## test-check-large-files:          test the large-file checker itself
test-check-large-files:
	@bash .github/workflows/scripts/check-large-files.test.sh

## test-protected-paths:            test the protected-paths workflow script
test-protected-paths:
	@bash .github/workflows/scripts/protected-paths.test.sh

## test-group TEST_GROUP=<name>			run a named CI test group
test-group: override GOTEST_PACKAGES = $(shell go list ./... | ./tools/test-groups packages $(TEST_GROUP))
test-group: test-filtered

test-sonar-coverage: override GO_FLAGS += -timeout $(default_test_race_timeout) -coverprofile=coverage-test-all.out
test-sonar-coverage: test-filtered

## test-rpc DATADIR=<path> [CHAIN=mainnet]		run QA RPC integration tests locally against a synced datadir
test-rpc: rpcdaemon integration
	.github/workflows/scripts/run_rpc_tests_local.sh \
		$(if $(DATADIR),--datadir $(DATADIR)) \
		$(if $(CHAIN),--chain $(CHAIN))

## test-hive						run the hive tests locally off nektos/act workflows simulator
test-hive:
	@if ! command -v act >/dev/null 2>&1; then \
		echo "act command not found in PATH, please source it in PATH. If nektosact is not installed, install it by visiting https://nektosact.com/installation/index.html"; \
	elif [ -z "$(GITHUB_TOKEN)" ]; then \
		echo "Please export GITHUB_TOKEN var in the environment" ; \
	elif [ "$(SUITE)" = "eest" ]; then \
		act -j test-hive-eest -s GITHUB_TOKEN=$(GITHUB_TOKEN) ; \
	else \
		act -j test-hive -s GITHUB_TOKEN=$(GITHUB_TOKEN) ; \
	fi

# Pull the pinned devnet tarball URL and EELS git ref from test-fixtures.json
# so this target stays in sync with whatever the rest of the test suite uses.
# Lazy `=` so unrelated targets don't shell out to jq at make-parse time.
EEST_DEVNET_URL = $(shell jq -r '."eest_devnet".url' test-fixtures.json)
EEST_DEVNET_REF = $(shell jq -r '."eest_devnet".ref' test-fixtures.json)
EEST_STABLE_ERIGON_FLAGS = --fcu.background.prune=false --fcu.timeout=0
EEST_GLAMSTERDAM_ERIGON_FLAGS = $(EEST_STABLE_ERIGON_FLAGS)
EEST_HIVE_REPOSITORY = $(shell jq -r '.hive_repository' .github/workflows/hive-versions.json)
EEST_HIVE_REF = $(shell jq -r '.hive_ref' .github/workflows/hive-versions.json)
HIVE_SIM_PARALLELISM ?= 8

eest-devnet: HIVE_SIM_PARALLELISM = 4
eest-hive: HIVE_SIM_PARALLELISM = 4
eest-devnet:
	@if [ ! -d "temp" ]; then mkdir temp; fi
	docker build -t "test/erigon:$(SHORT_COMMIT)" .
	rm -rf "temp/eest-hive-$(SHORT_COMMIT)" && mkdir "temp/eest-hive-$(SHORT_COMMIT)"
	cd "temp/eest-hive-$(SHORT_COMMIT)" && git clone "https://github.com/$(EEST_HIVE_REPOSITORY)"
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && git checkout --detach "$(EEST_HIVE_REF)"
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && \
		sed -i'' -e "s/^ARG baseimage=erigontech\/erigon$$/ARG baseimage=test\/erigon/" clients/erigon/Dockerfile && \
		sed -i'' -e "s/^ARG tag=main-latest$$/ARG tag=$(SHORT_COMMIT)/" clients/erigon/Dockerfile && \
		sed -i'' -e '/^echo "Running erigon/i\FLAGS="$$FLAGS $(EEST_GLAMSTERDAM_ERIGON_FLAGS)"' clients/erigon/erigon.sh && \
		grep -qF -- '$(EEST_GLAMSTERDAM_ERIGON_FLAGS)' clients/erigon/erigon.sh
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && go build . 2>&1 | tee buildlogs.log
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && go build ./cmd/hiveview && ./hiveview --serve --logdir ./workspace/logs &
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && $(call run_suite,eels/consume-enginex,".*/.*fork_(Amsterdam|BPO2ToAmsterdam)",--sim.buildarg branch=$(EEST_DEVNET_REF) --sim.buildarg fixtures=$(EEST_DEVNET_URL),--sim.loglevel=3 --client.checktimelimit=300s)

# Define the run_suite function
define run_suite
    printf "\n\n============================================================"; \
    echo "Running test: $1"; \
    printf "\n"; \
    ./hive --sim ethereum/$1 --sim.limit=$2 --sim.parallelism=$(HIVE_SIM_PARALLELISM) --docker.nocache=true --client erigon --sim.limit.exact=false $3 $4 2>&1 | tee output.log; \
    if [ $$? -gt 0 ]; then \
        echo "Exitcode gt 0"; \
    fi; \
    status_line=$$(tail -2 output.log | head -1 | sed -r "s/\x1B\[[0-9;]*[a-zA-Z]//g"); \
    suites=$$(echo "$$status_line" | sed -n 's/.*suites=\([0-9]*\).*/\1/p'); \
    if [ -z "$$suites" ]; then \
        status_line=$$(tail -1 output.log | sed -r "s/\x1B\[[0-9;]*[a-zA-Z]//g"); \
        suites=$$(echo "$$status_line" | sed -n 's/.*suites=\([0-9]*\).*/\1/p'); \
    fi; \
    tests=$$(echo "$$status_line" | sed -n 's/.*tests=\([0-9]*\).*/\1/p'); \
    failed=$$(echo "$$status_line" | sed -n 's/.*failed=\([0-9]*\).*/\1/p'); \
    printf "\n"; \
    echo "-----------   Results for $1    -----------"; \
    echo "Tests: $$tests, Failed: $$failed"; \
    printf "\n\n============================================================\n"
endef

hive-local:
	@if [ ! -d "temp" ]; then mkdir temp; fi
	docker build -t "test/erigon:$(SHORT_COMMIT)" .
	rm -rf "temp/hive-local-$(SHORT_COMMIT)" && mkdir "temp/hive-local-$(SHORT_COMMIT)"
	cd "temp/hive-local-$(SHORT_COMMIT)" && git clone https://github.com/ethereum/hive

	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && \
		sed -i'' -e "s/^ARG baseimage=erigontech\/erigon$$/ARG baseimage=test\/erigon/" clients/erigon/Dockerfile && \
		sed -i'' -e "s/^ARG tag=main-latest$$/ARG tag=$(SHORT_COMMIT)/" clients/erigon/Dockerfile
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && go build . 2>&1 | tee buildlogs.log 
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && go build ./cmd/hiveview && ./hiveview --serve --logdir ./workspace/logs &
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && $(call run_suite,engine,exchange-capabilities)
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && $(call run_suite,engine,withdrawals)
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && $(call run_suite,engine,cancun)
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && $(call run_suite,engine,api)
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && $(call run_suite,engine,auth)
	cd "temp/hive-local-$(SHORT_COMMIT)/hive" && $(call run_suite,rpc-compat,)

# Pull the pinned stable tarball URL and EELS git ref from test-fixtures.json
# so this target stays in sync with the rest of the test suite. Lazy `=` so
# unrelated targets don't shell out to jq at make-parse time.
EEST_STABLE_URL = $(shell jq -r '."eest_stable".url' test-fixtures.json)
EEST_STABLE_REF = $(shell jq -r '."eest_stable".ref' test-fixtures.json)

eest-hive:
	@if [ ! -d "temp" ]; then mkdir temp; fi
	docker build -t "test/erigon:$(SHORT_COMMIT)" .
	rm -rf "temp/eest-hive-$(SHORT_COMMIT)" && mkdir "temp/eest-hive-$(SHORT_COMMIT)"
	cd "temp/eest-hive-$(SHORT_COMMIT)" && git clone "https://github.com/$(EEST_HIVE_REPOSITORY)"
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && git checkout --detach "$(EEST_HIVE_REF)"
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && \
		sed -i'' -e "s/^ARG baseimage=erigontech\/erigon$$/ARG baseimage=test\/erigon/" clients/erigon/Dockerfile && \
		sed -i'' -e "s/^ARG tag=main-latest$$/ARG tag=$(SHORT_COMMIT)/" clients/erigon/Dockerfile && \
		sed -i'' -e '/^echo "Running erigon/i\FLAGS="$$FLAGS $(EEST_STABLE_ERIGON_FLAGS)"' clients/erigon/erigon.sh && \
		grep -qF -- '$(EEST_STABLE_ERIGON_FLAGS)' clients/erigon/erigon.sh
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && go build . 2>&1 | tee buildlogs.log
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && go build ./cmd/hiveview && ./hiveview --serve --logdir ./workspace/logs &
	cd "temp/eest-hive-$(SHORT_COMMIT)/hive" && $(call run_suite,eels/consume-enginex,"",--sim.buildarg branch=$(EEST_STABLE_REF) --sim.buildarg fixtures=$(EEST_STABLE_URL))

# define kurtosis assertoor runner
define run-kurtosis-assertoor
	docker build -t test/erigon:current . ; \
	kurtosis enclave rm -f makefile-kurtosis-testnet ; \
	kurtosis run --enclave makefile-kurtosis-testnet github.com/ethpandaops/ethereum-package@5.0.1 --args-file $(1) ; \
	printf "\nTo view logs: \nkurtosis service logs makefile-kurtosis-testnet el-1-erigon-lighthouse\n"
endef

check-kurtosis:
	@if ! command -v kurtosis >/dev/null 2>&1; then \
		echo "kurtosis command not found in PATH, please source it in PATH. If Kurtosis is not installed, install it by visiting https://docs.kurtosis.com/install/"; \
		exit 1; \
	fi; \

## test-kurtosis-setup:             test the bounded Kurtosis CI setup
test-kurtosis-setup:
	@bash .github/actions/setup-kurtosis/setup.test.sh

.PHONY: verify-reorg-proofs test-reorg-devnet-driver test-reorg-devnet
REORG_PROOF_VERIFIER := $(GOBIN)/verify-reorg-proofs$(GOEXE)
verify-reorg-proofs:
	$(GO) build -o "$(REORG_PROOF_VERIFIER)" ./tools/verify-reorg-proofs

test-reorg-devnet-driver test-reorg-devnet: export REORG_PROOF_VERIFIER := $(REORG_PROOF_VERIFIER)
test-reorg-devnet-driver: verify-reorg-proofs
	python3 -m unittest tools/test_reorg_devnet_test.py

## test-reorg-devnet:               move the witness from A to B and back, heal the network, then restart its execution client (test/erigon:current)
test-reorg-devnet: export KURTOSIS ?= kurtosis
test-reorg-devnet: export REORG_ENCLAVE ?= unwind-reorg
test-reorg-devnet: verify-reorg-proofs
	"$$KURTOSIS" run --privileged --enclave="$$REORG_ENCLAVE" tools/kurtosis/reorg --args-file .github/workflows/kurtosis/reorg-bounce.io
	python3 tools/test-reorg-devnet.py -- "$$REORG_ENCLAVE"

kurtosis-pectra-assertoor:	check-kurtosis
	@$(call run-kurtosis-assertoor,".github/workflows/kurtosis/pectra.io")

kurtosis-regular-assertoor:	check-kurtosis
	@$(call run-kurtosis-assertoor,".github/workflows/kurtosis/regular-assertoor.io")

kurtosis-fusaka-assertoor: check-kurtosis
	@$(call run-kurtosis-assertoor,".github/workflows/kurtosis/fusaka.io")

kurtosis-cleanup:
	@echo "Currently Running Enclaves: "
	@kurtosis enclave ls
	@echo "-----------------------------------\n"
	kurtosis enclave rm -f makefile-kurtosis-testnet

## lintci:                            run golangci-lint linters (full run, used in CI; skips the fast-only pass)
lintci:
	@$(GOLANGCI) run --config ./.golangci.yml
	@$(MAKE) check-generated

## lint:                              run all linters (fast-only first for quick feedback, then full)
lint:
	@$(GOLANGCI) run --config ./.golangci.yml --fast-only
	@$(GOLANGCI) run --config ./.golangci.yml
	@$(MAKE) check-generated

## tidy:                              `go mod tidy`
tidy:
	go mod tidy

## clean:                             cleans the go cache, build dir, libmdbx db dir
clean:
	go clean -cache
	rm -fr build/*

$(GOBINREL):
	mkdir -p "$(GOBIN)"

# Stamped: make ignores recipe changes, so a plain protoc target would keep an old compiler.
$(GOBINREL)/protoc-$(PROTOC_VERSION).stamp: | $(GOBINREL)
	$(eval PROTOC_TMP := $(shell mktemp -d))
	curl -sSL https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$(PROTOC_OS)-$(ARCH).zip -o "$(PROTOC_TMP)/protoc.zip"
	cd "$(PROTOC_TMP)" && unzip protoc.zip
	rm -f "$(GOBIN)/protoc-"*".stamp"
	cp "$(PROTOC_TMP)/bin/protoc" "$(GOBIN)"
	mkdir -p "$(PROTOC_INCLUDE)"
	cp -R "$(PROTOC_TMP)/include/google/" "$(PROTOC_INCLUDE)"
	rm -rf "$(PROTOC_TMP)"
	touch "$@"

# 'protoc-gen-go' tool generates proto messages
$(GOBINREL)/protoc-gen-go: | $(GOBINREL)
	$(GOINSTALL) google.golang.org/protobuf/cmd/protoc-gen-go

# 'protoc-gen-go-grpc' tool generates grpc services
$(GOBINREL)/protoc-gen-go-grpc: | $(GOBINREL)
	$(GOINSTALL) google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

protoc-all: $(GOBINREL)/protoc-$(PROTOC_VERSION).stamp $(PROTOC_INCLUDE) $(GOBINREL)/protoc-gen-go $(GOBINREL)/protoc-gen-go-grpc

protoc-clean:
	rm -f "$(GOBIN)/protoc"*
	rm -rf "$(PROTOC_INCLUDE)"

# Pinned in the filename, so a version bump installs a new jar rather than
# leaving make satisfied with an old checker.
$(TLA_JAR): | $(GOBINREL)
	curl -sSL https://github.com/tlaplus/tlaplus/releases/download/v$(TLA_VERSION)/tla2tools.jar -o "$@"

# release is the JDK's own version file, so it marks a complete extraction.
$(JDK_DIR)/release:
	$(eval JDK_TMP := $(shell mktemp -d))
	curl -sSL "https://api.adoptium.net/v3/binary/latest/$(JDK_VERSION)/ga/$(JDK_OS)/$(JDK_ARCH)/jdk/hotspot/normal/eclipse" -o "$(JDK_TMP)/jdk.tar.gz"
	tar -xzf "$(JDK_TMP)/jdk.tar.gz" -C "$(JDK_TMP)"
	mkdir -p "$(JDK_DIR)"
	cp -R "$(JDK_TMP)"/jdk-*/Contents/Home/. "$(JDK_DIR)" 2>/dev/null || cp -R "$(JDK_TMP)"/jdk-*/. "$(JDK_DIR)"

## tla-tools:                         install TLC and a JVM to run it with
tla-tools: $(TLA_JAR) $(JDK_DIR)/release

## tla:                               model-check every spec/tla model with TLC
# A config named <Module>_Defect_<what>.cfg is one the model must still refuse:
# it holds a known-bad variant, so TLC reporting a violation is the pass. That
# is how a fix stays proven rather than asserted - break the fix and the defect
# config starts passing, which fails the target.
tla: tla-tools
	@for cfg in spec/tla/*.cfg; do \
		name=$$(basename "$$cfg" .cfg); \
		case "$$name" in *_Defect_*) want=fail;; *) want=pass;; esac; \
		echo "[tla] $$name (expect $$want)"; \
		if (cd spec/tla && "$(JAVA)" -XX:+UseParallelGC -cp "$(CURDIR)/$(TLA_JAR)" \
			tlc2.TLC -workers auto -config "$$name.cfg" -cleanup "$${name%%_*}.tla"); \
			then got=pass; else got=fail; fi; \
		if [ "$$got" != "$$want" ]; then \
			echo "[tla] $$name: expected $$want, got $$got"; exit 1; fi; \
	done

# The devtools target installs tools required for 'go generate'.
# You need to put $GOBIN (or $GOPATH/bin) in your PATH to use 'go generate'.

## devtools:                          installs dev tools (and checks for npm installation etc.)
devtools:
	# Notice! If you adding new binary - add it also to tools.go file
	$(GOBUILD) -o $(GOBIN)/gencodec github.com/fjl/gencodec
	$(GOBUILD) -o $(GOBIN)/abigen ./cmd/abigen
	@type "npm" 2> /dev/null || echo 'Please install node.js and npm'
	@type "solc" 2> /dev/null || echo 'Please install solc'
	@type "protoc" 2> /dev/null || echo 'Please install protoc'

## mocks:                             generate test mocks
mocks:
	rm -f $(GOBIN)/mockgen
	$(GOINSTALL) go.uber.org/mock/mockgen@latest
	$(GOBUILD) -o "$(GOBIN)/mockgen" go.uber.org/mock/mockgen
	grep -r -l --exclude-dir="execution/tests" --exclude-dir="*$(GOBINREL)*" "^// Code generated by MockGen. DO NOT EDIT.$$" . | xargs rm -r
	PATH="$(GOBIN):$(PATH)" go generate -run "mockgen" ./...

## solc:                              generate all solidity contracts
solc: $(OPENZEPPELIN)
	PATH="$(GOBIN):$(PATH)" go generate -run "solc" -skip "txnprovider/shutter" ./...
	@cd txnprovider/shutter && $(MAKE) solc

## abigen:                            generate abis using abigen
abigen:
	$(GOBUILD) -o $(GOBIN)/abigen ./cmd/abigen
	PATH="$(GOBIN):$(PATH)" go generate -run "abigen" ./...

## gencodec:                          generate marshalling code using gencodec
gencodec:
	$(GOBUILD) -o $(GOBIN)/gencodec github.com/fjl/gencodec
	PATH="$(GOBIN):$(PATH)" go generate -run "gencodec" ./...

## graphql:                           generate graphql code
graphql:
	PATH=$(GOBIN):$(PATH) cd ./cmd/rpcdaemon/graphql && go run github.com/99designs/gqlgen .

## grpc:                              generate grpc and protobuf code
grpc: protoc-all $(PROTO_PATH)
	PATH="$(GOBIN):$(PATH)" protoc --proto_path=$(PROTO_PATH) --go_out=node/gointerfaces -I=$(PROTOC_INCLUDE) \
		--go_opt=Mtypes/types.proto=./typesproto \
		types/types.proto
	PATH="$(GOBIN):$(PATH)" protoc --proto_path=$(PROTO_PATH) --go_out=node/gointerfaces --go-grpc_out=node/gointerfaces -I=$(PROTOC_INCLUDE) \
		--go_opt=Mtypes/types.proto=github.com/erigontech/erigon/node/gointerfaces/typesproto \
		--go-grpc_opt=Mtypes/types.proto=github.com/erigontech/erigon/node/gointerfaces/typesproto \
		--go_opt=Mp2psentry/sentry.proto=./sentryproto \
		--go-grpc_opt=Mp2psentry/sentry.proto=./sentryproto \
		--go_opt=Mp2psentinel/sentinel.proto=./sentinelproto \
		--go-grpc_opt=Mp2psentinel/sentinel.proto=./sentinelproto \
		--go_opt=Mremote/kv.proto=./remoteproto \
		--go-grpc_opt=Mremote/kv.proto=./remoteproto \
		--go_opt=Mremote/ethbackend.proto=./remoteproto \
		--go-grpc_opt=Mremote/ethbackend.proto=./remoteproto \
		--go_opt=Mdownloader/downloader.proto=./downloaderproto \
		--go-grpc_opt=Mdownloader/downloader.proto=./downloaderproto \
		--go_opt=Mexecution/execution.proto=./executionproto \
		--go-grpc_opt=Mexecution/execution.proto=./executionproto \
		--go_opt=Mtxpool/txpool.proto=./txpoolproto \
		--go-grpc_opt=Mtxpool/txpool.proto=./txpoolproto \
		--go_opt=Mtxpool/mining.proto=./txpoolproto \
		--go-grpc_opt=Mtxpool/mining.proto=./txpoolproto \
		p2psentry/sentry.proto p2psentinel/sentinel.proto \
		remote/kv.proto remote/ethbackend.proto \
		downloader/downloader.proto execution/execution.proto \
		txpool/txpool.proto txpool/mining.proto

	@cd txnprovider/shutter && $(MAKE) proto

## stringer:                          generate stringer code
stringer:
	$(GOBUILD) -o $(GOBIN)/stringer golang.org/x/tools/cmd/stringer
	PATH="$(GOBIN):$(PATH)" go generate -run "stringer" ./...

## versions-gen:                       regenerate version_schema_gen.go from versions.yaml
versions-gen:
	$(GOBUILD) -o $(GOBIN)/bumper ./cmd/bumper
	PATH="$(GOBIN):$(PATH)" go generate -run "bumper" ./db/state/statecfg/

## gen:                               generate all auto-generated code in the codebase
gen: mocks solc abigen gencodec graphql grpc stringer versions-gen jsongen evm-interpreter-gen

## jsongen:                           regenerate the fast-JSON encoders from struct tags
.PHONY: jsongen
jsongen:
	go generate -run "jsongen" ./...

## evm-interpreter-gen:               regenerate the EVM interpreter fast loop from interpreter.go
.PHONY: evm-interpreter-gen
evm-interpreter-gen:
	go generate -run "go run ./vmgen" ./execution/vm/

## bindings:                          generate test contracts and core contracts
bindings:
	PATH=$(GOBIN):$(PATH) go generate ./execution/tests/contracts/
	PATH=$(GOBIN):$(PATH) go generate ./execution/state/contracts/

## prometheus:                        run prometheus and grafana with docker-compose
prometheus:
	docker compose up prometheus grafana

## escape:                            run escape path={path} to check for memory leaks e.g. run escape path=cmd/erigon
escape:
	cd $(path) && go test -gcflags "-m -m" -run none -bench=BenchmarkJumpdest* -benchmem -memprofile mem.out

## install:                            copies binaries and libraries to DIST
DIST ?= $(CURDIR)/build/dist
.PHONY: install
install:
	mkdir -p "$(DIST)"
	cp -f "$(GOBIN)/"* "$(DIST)"
	@echo "Copied files to $(DIST):"
	@ls -al "$(DIST)"

PACKAGE_NAME          := github.com/erigontech/erigon

# since DOCKER_UID, DOCKER_GID are default initialized to the current user uid/gid,
# we need separate envvars to facilitate creation of the erigon user on the host OS.
ERIGON_USER_UID ?= 3473
ERIGON_USER_GID ?= 3473

## user_linux:                        create "erigon" user (Linux)
user_linux:
ifdef DOCKER
	sudo groupadd -f docker
endif
	sudo addgroup --gid $(ERIGON_USER_GID) $(ERIGON_USER) 2> /dev/null || true
	sudo adduser --disabled-password --gecos '' --uid $(ERIGON_USER_UID) --gid $(ERIGON_USER_GID) $(ERIGON_USER) 2> /dev/null || true
	sudo mkhomedir_helper $(ERIGON_USER)
	echo 'export PATH=$$PATH:/usr/local/go/bin' | sudo -u $(ERIGON_USER) tee /home/$(ERIGON_USER)/.bash_aliases >/dev/null
ifdef DOCKER
	sudo usermod -aG docker $(ERIGON_USER)
endif
	sudo -u $(ERIGON_USER) mkdir -p /home/$(ERIGON_USER)/.local/share

## user_macos:                        create "erigon" user (MacOS)
user_macos:
	sudo dscl . -create /Users/$(ERIGON_USER)
	sudo dscl . -create /Users/$(ERIGON_USER) UserShell /bin/bash
	sudo dscl . -list /Users UniqueID | grep $(ERIGON_USER) | grep $(ERIGON_USER_UID) || sudo dscl . -create /Users/$(ERIGON_USER) UniqueID $(ERIGON_USER_UID)
	sudo dscl . -create /Users/$(ERIGON_USER) PrimaryGroupID $(ERIGON_USER_GID)
	sudo dscl . -create /Users/$(ERIGON_USER) NFSHomeDirectory /Users/$(ERIGON_USER)
	sudo dscl . -append /Groups/admin GroupMembership $(ERIGON_USER)
	sudo -u $(ERIGON_USER) mkdir -p /Users/$(ERIGON_USER)/.local/share

## help:                              print commands help
help	:	Makefile
	@sed -n 's/^##//p' $<
