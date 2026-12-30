// Package version defines the canonical client version metadata for go-tron (gtron).
//
// Client versions follow Semantic Versioning independently of the aligned TRON /
// java-tron protocol version (ProtocolVersion). Build metadata (GitCommit,
// GitDate) is injected at link time via Makefile -ldflags.
package version

import (
	"fmt"
	"runtime"
	"strings"
)

const (
	// ClientName is the canonical client identifier used across query APIs to
	// distinguish go-tron nodes from java-tron nodes.
	ClientName = "go-tron"

	// VersionMajor is the major version component of the current release.
	VersionMajor = 1
	// VersionMinor is the minor version component of the current release.
	VersionMinor = 0
	// VersionPatch is the patch version component of the current release.
	VersionPatch = 0
	// VersionMeta is the pre-release tag (e.g. "rc.1", "beta.1", "dev") or empty
	// for a final GA release.
	VersionMeta = "rc.1"

	// ProtocolVersion is the aligned TRON / java-tron protocol parity version.
	// P2P HelloMessage.codeVersion continues to advertise this protocol string
	// for full wire interoperability with java-tron peers.
	ProtocolVersion = "4.8.3"

	// NileProtocolVersion is the aligned java-tron Nile PQ1 protocol parity version.
	NileProtocolVersion = "4.8.3.PQ1_build2"
)

// NetworkProtocolVersion returns the java-tron protocol version string for the
// selected network (Mainnet vs Nile Testnet).
func NetworkProtocolVersion(isNile bool) string {
	if isNile {
		return NileProtocolVersion
	}
	return ProtocolVersion
}

// Build metadata injected via -ldflags:
//
//	-X github.com/tronprotocol/go-tron/version.GitCommit=<sha>
//	-X github.com/tronprotocol/go-tron/version.GitDate=<YYYYMMDD>
var (
	GitCommit = ""
	GitDate   = ""
)

// Semantic returns the semantic version string without a leading "v"
// (e.g. "1.0.0-rc.1" or "1.0.0").
func Semantic() string {
	v := fmt.Sprintf("%d.%d.%d", VersionMajor, VersionMinor, VersionPatch)
	if VersionMeta != "" {
		v += "-" + VersionMeta
	}
	return v
}

// ShortCommit returns up to 8 lowercase hex characters of GitCommit, or "" if
// unavailable.
func ShortCommit() string {
	c := strings.TrimSpace(GitCommit)
	if len(c) > 8 {
		c = c[:8]
	}
	return strings.ToLower(c)
}

// BuildDate returns the build's Git date, or an empty string if unavailable.
func BuildDate() string {
	return strings.TrimSpace(GitDate)
}

// WithCommit returns the semantic version suffixed with the short git commit
// when available (e.g. "1.0.0-rc.1" or "1.0.0-rc.1-b26c7dbd").
func WithCommit() string {
	v := Semantic()
	if c := ShortCommit(); c != "" {
		v += "-" + c
	}
	return v
}

// ClientCodeVersion returns a java-tron-distinguishable client version tag for
// HTTP/gRPC NodeInfo and operator diagnostics (e.g. "go-tron/v1.0.0-rc.1" or
// "go-tron/v1.0.0-rc.1-b26c7dbd").
func ClientCodeVersion() string {
	return fmt.Sprintf("%s/v%s", ClientName, WithCommit())
}

// Web3ClientVersion returns the standard 4-segment JSON-RPC web3_clientVersion
// string following the go-ethereum / Erigon / java-tron convention:
//
//	go-tron/v1.0.0-rc.1[-<commit>]/<goos>-<goarch>/<goVersion>
//
// This unambiguously distinguishes go-tron from java-tron ("TRON/v4.8.x/...").
func Web3ClientVersion() string {
	return fmt.Sprintf("%s/%s-%s/%s", ClientCodeVersion(), runtime.GOOS, runtime.GOARCH, runtime.Version())
}
