package ws

import (
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	"github.com/gorilla/websocket"
)

// AnyOrigin — the AllowedOrigins value that accepts connections from any site: []string{ws.AnyOrigin}
const AnyOrigin = "*"

// NewUpgrader returns a websocket.Upgrader built from Config.
func NewUpgrader(cfg Config) *websocket.Upgrader {
	return &websocket.Upgrader{
		ReadBufferSize:  cfg.ReadBufferSize,
		WriteBufferSize: cfg.WriteBufferSize,
		CheckOrigin:     buildCheckOrigin(cfg.AllowedOrigins),
	}
}

// anyOrigin reports whether AllowedOrigins explicitly accepts any site ("*")
func anyOrigin(allowedOrigins []string) bool {
	return slices.Contains(allowedOrigins, AnyOrigin)
}

// buildCheckOrigin: empty list — the same host only (sameHost), "*" in the list — any origin, otherwise — exact matches
func buildCheckOrigin(allowedOrigins []string) func(*http.Request) bool {
	if len(allowedOrigins) == 0 {
		return sameHost
	}

	if anyOrigin(allowedOrigins) {
		return func(*http.Request) bool { return true }
	}

	allowed := make(map[string]bool, len(allowedOrigins))
	for _, o := range allowedOrigins {
		allowed[o] = true
	}
	return func(r *http.Request) bool {
		return allowed[r.Header.Get("Origin")]
	}
}

// trustedProxies — private networks, loopback and CGNAT (pod addresses in some CNIs): ingress and the gateway inside
// the cluster. The same list as http-core's trusted proxies.
var trustedProxies = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("::1/128"),
	netip.MustParsePrefix("fc00::/7"),
}

// sameHost allows a request without Origin (not a browser) or whose Origin host equals the request Host — the same as
// gorilla's default check. Behind a proxy that rewrites Host (a gateway: req.Host = target.Host) the Origin host may
// equal the first X-Forwarded-Host value instead, but only when the TCP peer (RemoteAddr) is a trusted proxy address:
// a client from outside cannot forge the header.
func sameHost(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}

	u, err := url.Parse(origin)
	if err != nil {
		return false
	}

	if strings.EqualFold(u.Host, r.Host) {
		return true
	}

	fwd := forwardedHost(r)

	return fwd != "" && strings.EqualFold(u.Host, fwd) && fromTrustedProxy(r)
}

// forwardedHost — the first X-Forwarded-Host value (the host the client asked for), empty if none
func forwardedHost(r *http.Request) string {
	v := r.Header.Get("X-Forwarded-Host")
	if i := strings.IndexByte(v, ','); i >= 0 {
		v = v[:i]
	}

	return strings.TrimSpace(v)
}

// fromTrustedProxy reports whether the TCP peer address (RemoteAddr) is in trustedProxies
func fromTrustedProxy(r *http.Request) bool {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}

	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}

	addr = addr.Unmap()
	for _, p := range trustedProxies {
		if p.Contains(addr) {
			return true
		}
	}

	return false
}
