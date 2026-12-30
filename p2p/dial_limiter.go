package p2p

import (
	"sync"
	"time"
)

// dialLimiter throttles outbound dial attempts on a per-address basis. It
// addresses the thundering-herd pattern in Server.maintainPeers: when any peer
// disconnects, removePeer fires maintainCh, which retries every seed in
// parallel — without this gate, a flaky seed list can hammer remote nodes
// faster than their per-source rate limits tolerate, cascading into a
// session-wide ban (memory: TRON mainnet seeds + rate limiting).
const maxDialLimiterEntries = 4096

type dialLimiter struct {
	interval time.Duration
	mu       sync.Mutex
	last     map[string]time.Time
}

func newDialLimiter(interval time.Duration) *dialLimiter {
	return &dialLimiter{interval: interval, last: make(map[string]time.Time)}
}

// Allow records and admits a dial attempt for addr if no attempt has been made
// in the past interval; otherwise returns false. Safe for concurrent use; the
// "record" half is atomic with the "admit" half so concurrent callers race for
// a single allowance per window.
func (l *dialLimiter) Allow(addr string) bool {
	addr = canonicalPeerAddr(addr)
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if t, ok := l.last[addr]; ok && now.Sub(t) < l.interval {
		return false
	}
	l.recordLocked(addr, now)
	return true
}

// A remote TIME_BANNED starts the configured interval at rejection, even
// when DNS or the handshake consumed much of the original dial interval.
func (l *dialLimiter) recordRejection(addr string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recordLocked(canonicalPeerAddr(addr), time.Now())
}

func (l *dialLimiter) recordLocked(addr string, now time.Time) {
	if _, exists := l.last[addr]; !exists && len(l.last) >= maxDialLimiterEntries {
		for k, ts := range l.last {
			if now.Sub(ts) >= l.interval {
				delete(l.last, k)
			}
		}
		if len(l.last) >= maxDialLimiterEntries {
			var oldestKey string
			var oldestAt time.Time
			for k, ts := range l.last {
				if oldestKey == "" || ts.Before(oldestAt) {
					oldestKey = k
					oldestAt = ts
				}
			}
			if oldestKey != "" {
				delete(l.last, oldestKey)
			}
		}
	}
	l.last[addr] = now
}

// A single logical dial can race multiple resolved addresses. Each IP scope
// counts at most once for that dial. Server.mu guards keys and dialingIPs.
type dialReservation struct {
	keys map[string]bool // nil after handoff or cancellation
}

func (s *Server) reserveDial(res *dialReservation, addr string, limited bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if res.keys == nil || s.state == serverStopped {
		return ErrServerStopped
	}
	key := ipLimitKey(addr)
	if res.keys[key] {
		return nil
	}
	if err := s.dialPolicyLocked(addr, limited); err != nil {
		return err
	}
	res.keys[key] = true
	s.dialingIPs[key]++
	return nil
}

func (s *Server) releaseDial(res *dialReservation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseDialLocked(res)
}

func (s *Server) releaseDialLocked(res *dialReservation) {
	if res == nil {
		return
	}
	for key := range res.keys {
		s.dialingIPs[key]--
		if s.dialingIPs[key] == 0 {
			delete(s.dialingIPs, key)
		}
	}
	res.keys = nil
}

func (s *Server) dialPolicyLocked(addr string, limited bool) error {
	if s.isLocalLocked(addr) {
		return errDuplicatePeer
	}
	if !limited || s.isTrustedHost(addr) {
		return nil
	}
	if s.isIPBannedLocked(addr, time.Now()) {
		return errIPBanned
	}
	if s.countFromIPLocked(addr) >= s.config.MaxConnectionsWithSameIP {
		return errTooManyFromSameIP
	}
	return nil
}

func (s *Server) allowCandidate(addr string, auto bool) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dialPolicyLocked(addr, auto || s.isSeedNode(addr)) == nil
}
