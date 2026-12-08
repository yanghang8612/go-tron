package producer

import (
	"net"
	"testing"
	"time"
)

func TestBackupAuthenticatedKeepAliveHMACAndReplayWindow(t *testing.T) {
	key := []byte("super-secret-sr-backup-key")
	nowMs := time.Now().UnixMilli()

	pkt, err := EncodeAuthenticatedKeepAlive(true, 10, nowMs, key)
	if err != nil {
		t.Fatalf("EncodeAuthenticatedKeepAlive: %v", err)
	}
	flag, prio, err := DecodeAuthenticatedKeepAlive(pkt, key, nowMs)
	if err != nil {
		t.Fatalf("DecodeAuthenticatedKeepAlive valid: %v", err)
	}
	if !flag || prio != 10 {
		t.Fatalf("decoded = (%v, %d), want (true, 10)", flag, prio)
	}

	// Wrong HMAC key must fail.
	if _, _, err := DecodeAuthenticatedKeepAlive(pkt, []byte("wrong-key"), nowMs); err == nil {
		t.Fatal("expected wrong HMAC key to fail")
	}

	// Tampered byte must fail.
	tampered := append([]byte(nil), pkt...)
	tampered[len(tampered)-1] ^= 0x01
	if _, _, err := DecodeAuthenticatedKeepAlive(tampered, key, nowMs); err == nil {
		t.Fatal("expected tampered packet to fail HMAC verification")
	}

	// Timestamp outside +/-30s replay window must fail.
	if _, _, err := DecodeAuthenticatedKeepAlive(pkt, key, nowMs+backupAuthTimestampWindowMs+1); err == nil {
		t.Fatal("expected stale authenticated keep-alive packet to be rejected")
	}

	// Unauthenticated legacy 0x05 packet must be rejected when authKey is set.
	legacy, err := EncodeKeepAlive(true, 99)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := DecodeAuthenticatedKeepAlive(legacy, key, nowMs); err == nil {
		t.Fatal("expected legacy 0x05 keep-alive to be rejected when authKey is required")
	}

	// End-to-end BackupManager over loopback UDP: spoofed legacy 0x05 must NOT
	// demote MASTER, whereas valid HMAC-authenticated 0x06 from higher-priority
	// member MUST demote to SLAVE.
	bm, err := NewBackupManager(BackupConfig{
		Port:              10001,
		ListenAddr:        "127.0.0.1:0",
		Priority:          8,
		KeepAliveInterval: 5 * time.Second,
		InitialDelay:      5 * time.Second,
		Members:           []string{"127.0.0.1"},
		LocalIP:           "127.0.0.2",
		AuthKey:           key,
		NowFunc:           func() int64 { return nowMs },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bm.Start(); err != nil {
		t.Fatal(err)
	}
	defer bm.Stop()

	// Wait for Start to bind and promote to MASTER (we start as INIT when members exist).
	bm.mu.Lock()
	bm.status = BackupStatusMaster
	targetPort := bm.localPort
	bm.mu.Unlock()

	sender, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: targetPort})
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	if _, err := sender.Write(legacy); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if bm.Status() != BackupStatusMaster {
		t.Fatalf("unauthenticated 0x05 packet demoted authenticated BackupManager to %v", bm.Status())
	}

	higherPkt, err := EncodeAuthenticatedKeepAlive(true, 20, nowMs, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sender.Write(higherPkt); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && bm.Status() != BackupStatusSlave {
		time.Sleep(10 * time.Millisecond)
	}
	if bm.Status() != BackupStatusSlave {
		t.Fatalf("valid authenticated packet from higher-priority member did not demote to SLAVE (got %v)", bm.Status())
	}
}
