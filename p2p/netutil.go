package p2p

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

var (
	// defaultIPv4ProbeURLs mirrors org.tron.p2p.base.Constant.ipV4Urls (HTTPS-only).
	defaultIPv4ProbeURLs = []string{
		"https://checkip.amazonaws.com",
		"https://ifconfig.me/ip",
		"https://4.ipw.cn/",
	}
	// defaultIPv6ProbeURLs mirrors org.tron.p2p.base.Constant.ipV6Urls (HTTPS-only).
	defaultIPv6ProbeURLs = []string{
		"https://v6.ident.me",
		"https://6.ipw.cn/",
		"https://api6.ipify.org",
		"https://ipv6.icanhazip.com",
	}
)

const defaultIPProbeTimeout = 3 * time.Second

func isPublicIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
		if ip.Equal(net.IPv4bcast) {
			return false
		}
	}
	return !ip.IsUnspecified() &&
		!ip.IsLoopback() &&
		!ip.IsLinkLocalUnicast() &&
		!ip.IsLinkLocalMulticast() &&
		!ip.IsMulticast() &&
		!ip.IsPrivate()
}

// DetectExternalIPv4 races HTTPS external-IP services, returning "" if all probes fail
// (so callers can apply explicit loopback/NAT warnings rather than advertising a private LAN IP).
func DetectExternalIPv4(ctx context.Context) string {
	return detectExternalIP(ctx, defaultIPv4ProbeURLs, true, defaultIPProbeTimeout)
}

// DetectExternalIPv6 races HTTP external-IPv6 services matching libp2p
// NetUtil.getExternalIpV6, falling back to GlobalIPv6 if none respond.
func DetectExternalIPv6(ctx context.Context) string {
	if ip := detectExternalIP(ctx, defaultIPv6ProbeURLs, false, defaultIPProbeTimeout); ip != "" {
		return ip
	}
	return GlobalIPv6()
}

func detectExternalIP(ctx context.Context, urls []string, wantV4 bool, timeout time.Duration) string {
	if len(urls) == 0 {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ch := make(chan string, len(urls))
	// Bypass env HTTP_PROXY/HTTPS_PROXY and disallow redirects so proxies/MITM cannot spoof external IP.
	transport := &http.Transport{Proxy: nil}
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for _, rawURL := range urls {
		go func(u string) {
			req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, u, nil)
			if err != nil {
				ch <- ""
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				ch <- ""
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				ch <- ""
				return
			}
			body, err := io.ReadAll(io.LimitReader(resp.Body, 128))
			if err != nil {
				ch <- ""
				return
			}
			candidate := strings.TrimSpace(string(body))
			ip := net.ParseIP(candidate)
			if !isPublicIP(ip) {
				ch <- ""
				return
			}
			if wantV4 {
				if ip4 := ip.To4(); ip4 != nil {
					ch <- ip4.String()
					return
				}
				ch <- ""
				return
			}
			if ip.To4() == nil {
				ch <- ip.String()
				return
			}
			ch <- ""
		}(rawURL)
	}

	for range urls {
		select {
		case <-probeCtx.Done():
			return ""
		case got := <-ch:
			if got != "" {
				cancel()
				return got
			}
		}
	}
	return ""
}

// LanIPv4 returns the first non-loopback, non-link-local up IPv4 interface
// address, falling back to "127.0.0.1" (matching NetUtil.getLanIP).
func LanIPv4() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return "127.0.0.1"
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ip := extractIP(addr)
			if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsMulticast() || ip.IsUnspecified() {
				continue
			}
			if ip4 := ip.To4(); ip4 != nil {
				return ip4.String()
			}
		}
	}
	return "127.0.0.1"
}

// GlobalIPv6 returns the first global-unicast non-reserved IPv6 interface
// address on the host, or "" if none is present.
func GlobalIPv6() string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return ""
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ip := extractIP(addr)
			if ip == nil || ip.To4() != nil || !ip.IsGlobalUnicast() || ip.IsLinkLocalUnicast() || ip.IsPrivate() {
				continue
			}
			return ip.String()
		}
	}
	return ""
}

func extractIP(addr net.Addr) net.IP {
	switch v := addr.(type) {
	case *net.IPNet:
		return v.IP
	case *net.IPAddr:
		return v.IP
	default:
		return nil
	}
}
