package version

import (
	"runtime"
	"strings"
	"testing"
)

func TestVersionStrings(t *testing.T) {
	origCommit, origDate := GitCommit, GitDate
	t.Cleanup(func() {
		GitCommit, GitDate = origCommit, origDate
	})

	GitCommit = ""
	GitDate = ""
	if got := Semantic(); got != "1.0.0-rc.1" {
		t.Fatalf("Semantic() = %q, want %q", got, "1.0.0-rc.1")
	}
	if got := WithCommit(); got != "1.0.0-rc.1" {
		t.Fatalf("WithCommit() without commit = %q, want %q", got, "1.0.0-rc.1")
	}
	if got := ClientCodeVersion(); got != "go-tron/v1.0.0-rc.1" {
		t.Fatalf("ClientCodeVersion() = %q, want %q", got, "go-tron/v1.0.0-rc.1")
	}
	wantWeb3 := "go-tron/v1.0.0-rc.1/" + runtime.GOOS + "-" + runtime.GOARCH + "/" + runtime.Version()
	if got := Web3ClientVersion(); got != wantWeb3 {
		t.Fatalf("Web3ClientVersion() = %q, want %q", got, wantWeb3)
	}

	if BuildDate() != "" {
		t.Fatal("expected an empty date for an unversioned build")
	}
	GitCommit = "  B26C7DBD0123456789ABCDEF  "
	GitDate = " 20261224\n"
	if got := BuildDate(); got != "20261224" {
		t.Fatalf("BuildDate() = %q", got)
	}
	if got := ShortCommit(); got != "b26c7dbd" {
		t.Fatalf("ShortCommit() = %q, want %q", got, "b26c7dbd")
	}
	if got := WithCommit(); got != "1.0.0-rc.1-b26c7dbd" {
		t.Fatalf("WithCommit() = %q, want %q", got, "1.0.0-rc.1-b26c7dbd")
	}
	if got := ClientCodeVersion(); got != "go-tron/v1.0.0-rc.1-b26c7dbd" {
		t.Fatalf("ClientCodeVersion() = %q, want %q", got, "go-tron/v1.0.0-rc.1-b26c7dbd")
	}
	if got := Web3ClientVersion(); !strings.HasPrefix(got, "go-tron/v1.0.0-rc.1-b26c7dbd/") {
		t.Fatalf("Web3ClientVersion() = %q, want prefix go-tron/v1.0.0-rc.1-b26c7dbd/", got)
	}
}

func TestNetworkProtocolVersion(t *testing.T) {
	if NileProtocolVersion != "4.8.3.PQ1_build2" || NetworkProtocolVersion(true) != NileProtocolVersion {
		t.Fatalf("unexpected Nile protocol %q", NetworkProtocolVersion(true))
	}
	if NetworkProtocolVersion(false) != ProtocolVersion {
		t.Fatalf("unexpected mainnet protocol %q", NetworkProtocolVersion(false))
	}
}
