//go:build integration

package dns

import (
	"context"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/params"
)

func TestLiveTRONDNSTreeSync(t *testing.T) {
	for _, url := range append(append([]string(nil), params.NileDNSTreeURLs...), params.MainnetDNSTreeURLs...) {
		client := NewClient([]string{url}, false, nil)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		nodes, err := client.SyncTree(ctx, url)
		cancel()
		if err != nil {
			t.Fatalf("SyncTree(%s) failed: %v", url, err)
		}
		if len(nodes) == 0 {
			t.Fatalf("SyncTree(%s) returned 0 nodes", url)
		}
		t.Logf("SyncTree(%s) discovered %d valid nodes (sample=%s)", url, len(nodes), nodes[0].Addr(false))
	}
}
