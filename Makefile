.PHONY: gtron gtron-pure gtron-replay db-compare precompile-scan all test test-sapling lint proto clean fixtures fixtures-list \
        conformance-replay conformance-replay-exit-gate txsign system-test-flows \
        system-test-cross system-test-cross-flows zksnark-deps gtron-sapling

GOBIN = $(shell pwd)/build/bin
GO ?= go
GOFLAGS =
GIT_COMMIT ?= $(shell git rev-parse --short=8 HEAD 2>/dev/null || echo "")
GIT_DATE ?= $(shell git show -s --format=%cd --date=format:%Y%m%d HEAD 2>/dev/null || echo "")
VERSION_PKG = github.com/tronprotocol/go-tron/version
LDFLAGS ?= -X $(VERSION_PKG).GitCommit=$(GIT_COMMIT) -X $(VERSION_PKG).GitDate=$(GIT_DATE)
# Core integration tests include asynchronous flush/drain windows; the full
# package legitimately exceeds five minutes even when individual cases are quick.
TEST_TIMEOUT ?= 900s
# Non-Sapling utility targets default to pure Go. The production gtron target
# uses gtron-sapling below, which explicitly enables cgo for librustzcash and
# accelerated secp256k1 recovery.
CGO_ENABLED ?= 0
# Sapling needs cgo. Its production build also uses go-ethereum's bundled
# libsecp256k1 for signature recovery; operators that specifically need the
# slower pure-Go secp path can override with SAPLING_TAGS='sapling gofuzz'.
SAPLING_TAGS ?= sapling

gtron: gtron-sapling

gtron-pure:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -ldflags='$(LDFLAGS)' $(GOFLAGS) -o $(GOBIN)/gtron ./cmd/gtron
	@echo "Done building gtron."
	@echo "Run \"$(GOBIN)/gtron\" to launch."

gtron-replay:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -ldflags='$(LDFLAGS)' $(GOFLAGS) -o $(GOBIN)/gtron-replay ./cmd/gtron-replay
	@echo "Done building gtron-replay."

db-compare:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -ldflags='$(LDFLAGS)' $(GOFLAGS) -o $(GOBIN)/db-compare ./cmd/db-compare
	@echo "Done building db-compare."

precompile-scan:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -ldflags='$(LDFLAGS)' $(GOFLAGS) -o $(GOBIN)/precompile-scan ./cmd/precompile-scan
	@echo "Done building precompile-scan."

all: gtron

test:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) test ./... -count=1 -timeout $(TEST_TIMEOUT)

test-sapling:
	CGO_ENABLED=1 $(GO) test -tags='$(SAPLING_TAGS)' ./... -count=1 -timeout $(TEST_TIMEOUT)

lint:
	golangci-lint run ./...

# core/contract/common.proto is an unused byte-for-byte duplicate of
# core/common.proto (both define protocol.ResourceCode), imported by nothing and
# with no committed *.pb.go. Exclude it: compiling it alongside core/common.proto
# (pulled in by core/Tron.proto) is a duplicate-symbol error.
proto:
	@echo "Generating protobuf Go code..."
	cd proto && protoc --go_out=. --go_opt=paths=source_relative \
		core/common.proto \
		core/Tron.proto \
		core/TronInventoryItems.proto \
		core/Discover.proto \
		p2p/Connect.proto \
		api/zksnark.proto \
		$$(ls core/contract/*.proto | grep -v 'contract/common\.proto')
	cd proto && protoc \
		--proto_path=. \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		api/api.proto
	@echo "Done."

clean:
	rm -rf build/
	$(GO) clean -cache

# Fixture extraction needs a local java-tron; not part of `all` or `test`.
# See docs/compatibility/fixture-tooling.md.
fixtures-list:
	@scripts/fixtures/run.sh list

fixtures:
	@scripts/fixtures/run.sh all

# Conformance replay — exercises core/conformance against one or more
# pre-captured mainnet-blocks ranges. Smoke range runs without git-lfs;
# the real mainnet ranges require `git lfs pull` before use.
# See docs/compatibility/conformance-harness.md.
conformance-replay: gtron-replay
	@SKIP_BUILD=1 RANGES="$${RANGES-smoke}" scripts/conformance_replay.sh

conformance-replay-exit-gate: gtron-replay
	@SKIP_BUILD=1 EXIT_GATE=1 RANGES="$${RANGES-smoke range-freeze-v2 range-maintenance range-contract}" \
		scripts/conformance_replay.sh

# Build txsign utility.
txsign:
	CGO_ENABLED=$(CGO_ENABLED) $(GO) build -ldflags='$(LDFLAGS)' $(GOFLAGS) -o $(GOBIN)/txsign ./cmd/txsign

# System test flows — builds binaries, starts dev node, runs HTTP flow tests.
# EXIT: non-zero on child failure, missing summary, FAIL > 0, PASS < 30 or WARN > 4.
system-test-flows: gtron txsign
	@scripts/ci_system_test.sh

# Cross-impl interop smoke: gtron <-> already-running java-tron private chain.
# Requires JAVA_TRON_ADDR (default 127.0.0.1:18888) reachable; optional
# JAVA_TRON_HTTP (default 127.0.0.1:8090) enables byte-level cross-checks.
# See docs/compatibility/p2p-interop-status.md for the verified-against setup.
system-test-cross: gtron
	@scripts/system_test_cross.sh

# Cross-impl transaction-flow integration tests: drives 7+ contract types
# end-to-end through the gtron <-> java-tron pair and asserts the post-tx
# state on both nodes is byte-equal. java-tron must be running with the
# matching cross-impl private-chain genesis (test/fixtures/cross-impl/java-tron-private.json).
system-test-cross-flows: gtron txsign
	@scripts/system_test_cross_flows.sh

# Build the librustzcash static lib (libRustzcash.a + librustzcash.{so,dylib})
# that core/zksnark/pedersen_cgo.go links against under `-tags=sapling`. The
# Rust source lives in third_party/librustzcash as a git submodule
# (tronprotocol/librustzcash, branch release_vm_zksnarks_4.0). On fresh clone
# the submodule must be initialised first:
#
#   git submodule update --init --recursive
#
# The crate is from 2019-era Rust (rand 0.4, blake2-rfc git rev); a recent
# stable toolchain may need a pinned older `rust-toolchain` or `cargo +1.65`.
# See docs/compatibility/shielded-merkle-audit.md for the verified Rust version.
#
# Go 1.27's cgo linker security check rejects LLVM/GCC LTO bitcode sections
# carried by Rust sysroot objects inside librustzcash.a, so strip_zksnark_lto.sh
# removes them after building.
zksnark-deps:
	@if [ ! -f third_party/librustzcash/Cargo.toml ]; then \
		echo "third_party/librustzcash submodule missing — run \`git submodule update --init --recursive\` first."; \
		exit 1; \
	fi
	@command -v cargo >/dev/null 2>&1 || { \
		echo "cargo not found. Install Rust toolchain: https://rustup.rs"; \
		exit 1; \
	}
	cd third_party/librustzcash && cargo build --release --manifest-path librustzcash/Cargo.toml
	./scripts/strip_zksnark_lto.sh third_party/librustzcash/target/release/librustzcash.a
	@echo "Built third_party/librustzcash/target/release/librustzcash.{a,so,dylib}"

# Sapling-enabled gtron build. CGO_ENABLED=1 serves both the librustzcash C ABI
# and go-ethereum's bundled libsecp256k1 recovery path. The latter is several
# times faster than pure Go during historical sync. Set
# SAPLING_TAGS='sapling gofuzz' to opt out of libsecp256k1 when diagnosing a C
# toolchain problem.
gtron-sapling:
	@if [ ! -f third_party/librustzcash/target/release/librustzcash.a ]; then \
		echo "Sapling static library missing - run \`make zksnark-deps\` before building gtron."; \
		exit 1; \
	fi
	CGO_ENABLED=1 $(GO) build -tags='$(SAPLING_TAGS)' -ldflags='$(LDFLAGS)' $(GOFLAGS) -o $(GOBIN)/gtron ./cmd/gtron
	@echo "Done building gtron with Sapling support."
