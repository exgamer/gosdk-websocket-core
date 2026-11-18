package ws

import (
	"bytes"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func originRequest(host, origin string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "http://"+host+"/ws", nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}

	return r
}

func TestCheckOrigin(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		host    string
		origin  string
		allowed bool
	}{
		{"empty list: foreign origin rejected by default", Config{}, "api.example.com", "https://evil.example", false},
		{"empty list: same host allowed", Config{}, "api.example.com", "https://api.example.com", true},
		{"empty list: same host with port allowed", Config{}, "api.example.com:8443", "https://API.example.com:8443", true},
		{"empty list: no Origin (not a browser) allowed", Config{}, "api.example.com", "", true},
		{"empty list: broken Origin rejected", Config{}, "api.example.com", "://bad", false},
		{"StrictOrigin kept for compatibility: same check", Config{StrictOrigin: true}, "api.example.com", "https://evil.example", false},
		{"explicit *: any origin allowed", Config{AllowedOrigins: []string{AnyOrigin}}, "api.example.com", "https://evil.example", true},
		{"list: listed origin allowed", Config{AllowedOrigins: []string{"https://app.example.com"}}, "api.example.com", "https://app.example.com", true},
		{"list: other origin rejected", Config{AllowedOrigins: []string{"https://app.example.com"}}, "api.example.com", "https://evil.example", false},
		{"list: same host not listed rejected", Config{AllowedOrigins: []string{"https://app.example.com"}}, "api.example.com", "https://api.example.com", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewUpgrader(tt.cfg).CheckOrigin(originRequest(tt.host, tt.origin))
			if got != tt.allowed {
				t.Fatalf("CheckOrigin = %v, want %v", got, tt.allowed)
			}
		})
	}
}

// Behind a proxy that rewrites Host, the first X-Forwarded-Host counts — only from a trusted proxy address (TCP peer)
func TestCheckOrigin_ForwardedHost(t *testing.T) {
	tests := []struct {
		name    string
		remote  string
		fwd     string
		origin  string
		allowed bool
	}{
		{"private 10/8 proxy: forwarded host allowed", "10.1.2.3:5000", "app.example.com", "https://app.example.com", true},
		{"private 172.16/12 proxy", "172.20.0.5:5000", "app.example.com", "https://app.example.com", true},
		{"private 192.168/16 proxy", "192.168.1.10:5000", "app.example.com", "https://app.example.com", true},
		{"loopback proxy", "127.0.0.1:5000", "app.example.com", "https://app.example.com", true},
		{"CGNAT pod address", "100.64.3.4:5000", "app.example.com", "https://app.example.com", true},
		{"IPv6 loopback", "[::1]:5000", "app.example.com", "https://app.example.com", true},
		{"IPv6 ULA", "[fd00::1]:5000", "app.example.com", "https://app.example.com", true},
		{"IPv4-mapped private", "[::ffff:10.0.0.1]:5000", "app.example.com", "https://app.example.com", true},
		{"first value of a list counts", "10.0.0.1:5000", "app.example.com, internal.svc", "https://app.example.com", true},
		{"only the first value counts", "10.0.0.1:5000", "internal.svc, app.example.com", "https://app.example.com", false},
		{"public address: forwarded host ignored", "203.0.113.7:5000", "app.example.com", "https://app.example.com", false},
		{"just outside CGNAT: ignored", "100.128.0.1:5000", "app.example.com", "https://app.example.com", false},
		{"trusted proxy, foreign origin rejected", "10.0.0.1:5000", "app.example.com", "https://evil.example", false},
		{"trusted proxy, no forwarded host: Host check only", "10.0.0.1:5000", "", "https://app.example.com", false},
		{"broken RemoteAddr: ignored", "not-an-ip", "app.example.com", "https://app.example.com", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := originRequest("backend.svc:8080", tt.origin)
			r.RemoteAddr = tt.remote
			if tt.fwd != "" {
				r.Header.Set("X-Forwarded-Host", tt.fwd)
			}

			if got := NewUpgrader(Config{}).CheckOrigin(r); got != tt.allowed {
				t.Fatalf("CheckOrigin = %v, want %v", got, tt.allowed)
			}
		})
	}

	// The explicit list is not affected by X-Forwarded-Host
	r := originRequest("backend.svc:8080", "https://app.example.com")
	r.RemoteAddr = "10.0.0.1:5000"
	r.Header.Set("X-Forwarded-Host", "app.example.com")
	if NewUpgrader(Config{AllowedOrigins: []string{"https://other.example"}}).CheckOrigin(r) {
		t.Fatal("explicit list: X-Forwarded-Host must not open an unlisted origin")
	}
}

// WS_STRICT_ORIGIN is not read any more: the same-host check is the default, "false" does not open origins
func TestCheckOrigin_EnvIgnored(t *testing.T) {
	t.Setenv("WS_STRICT_ORIGIN", "false")

	if NewUpgrader(Config{}).CheckOrigin(originRequest("api.example.com", "https://evil.example")) {
		t.Fatal("foreign origin allowed with WS_STRICT_ORIGIN=false")
	}
}

func TestNewServer_WarnsOnAnyOrigin(t *testing.T) {
	var buf bytes.Buffer

	prev := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prev) })

	NewServer(gin.New(), Config{AllowedOrigins: []string{AnyOrigin}})

	if !strings.Contains(buf.String(), "any site") {
		t.Fatalf("no warning for open origins, log: %q", buf.String())
	}

	buf.Reset()
	NewServer(gin.New(), Config{})
	NewServer(gin.New(), Config{AllowedOrigins: []string{"https://app.example.com"}})

	if buf.Len() != 0 {
		t.Fatalf("warning without open origins: %q", buf.String())
	}
}
