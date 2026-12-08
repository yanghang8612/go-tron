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
	if got := Semantic(); got != "0.9.0-rc.1" {
		t.Fatalf("Semantic() = %q, want %q", got, "0.9.0-rc.1")
	}
	if got := WithCommit(); got != "0.9.0-rc.1" {
		t.Fatalf("WithCommit() without commit = %q, want %q", got, "0.9.0-rc.1")
	}
	if got := ClientCodeVersion(); got != "go-tron/v0.9.0-rc.1" {
		t.Fatalf("ClientCodeVersion() = %q, want %q", got, "go-tron/v0.9.0-rc.1")
	}
	wantWeb3 := "go-tron/v0.9.0-rc.1/" + runtime.GOOS + "-" + runtime.GOARCH + "/" + runtime.Version()
	if got := Web3ClientVersion(); got != wantWeb3 {
		t.Fatalf("Web3ClientVersion() = %q, want %q", got, wantWeb3)
	}

	GitCommit = "b26c7dbd0123456789abcdef"
	GitDate = "20261208"
	if got := ShortCommit(); got != "b26c7dbd" {
		t.Fatalf("ShortCommit() = %q, want %q", got, "b26c7dbd")
	}
	if got := WithCommit(); got != "0.9.0-rc.1-b26c7dbd" {
		t.Fatalf("WithCommit() = %q, want %q", got, "0.9.0-rc.1-b26c7dbd")
	}
	if got := ClientCodeVersion(); got != "go-tron/v0.9.0-rc.1-b26c7dbd" {
		t.Fatalf("ClientCodeVersion() = %q, want %q", got, "go-tron/v0.9.0-rc.1-b26c7dbd")
	}
	if got := Web3ClientVersion(); !strings.HasPrefix(got, "go-tron/v0.9.0-rc.1-b26c7dbd/") {
		t.Fatalf("Web3ClientVersion() = %q, want prefix go-tron/v0.9.0-rc.1-b26c7dbd/", got)
	}
}
