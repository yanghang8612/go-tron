package p2p

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDetectExternalIPRacesAndValidates(t *testing.T) {
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer badSrv.Close()

	wrongFamilySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("2001:db8::1\n"))
	}))
	defer wrongFamilySrv.Close()

	goodV4Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("  203.0.113.42 \n"))
	}))
	defer goodV4Srv.Close()

	gotV4 := detectExternalIP(context.Background(), []string{badSrv.URL, wrongFamilySrv.URL, goodV4Srv.URL}, true, time.Second)
	if gotV4 != "203.0.113.42" {
		t.Fatalf("detectExternalIP v4 = %q, want 203.0.113.42", gotV4)
	}

	goodV6Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("2001:db8::99\n"))
	}))
	defer goodV6Srv.Close()

	gotV6 := detectExternalIP(context.Background(), []string{badSrv.URL, goodV4Srv.URL, goodV6Srv.URL}, false, time.Second)
	if gotV6 != "2001:db8::99" {
		t.Fatalf("detectExternalIP v6 = %q, want 2001:db8::99", gotV6)
	}

	// Verify failure falls back cleanly to "" on direct helper.
	if got := detectExternalIP(context.Background(), []string{badSrv.URL}, true, 150*time.Millisecond); got != "" {
		t.Fatalf("expected empty string on failed probes, got %q", got)
	}
}
