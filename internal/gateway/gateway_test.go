package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gatekeeper/internal/config"
	"gatekeeper/internal/limiter"
	"gatekeeper/internal/metrics"
)

// upstream echoes what it received.
func upstream(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]string{
			"path":    r.URL.Path,
			"tier":    r.Header.Get("X-Client-Tier"),
			"api_key": r.Header.Get("X-API-Key"),
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func testConfig(t *testing.T, upstreamURL, rules string) *config.Config {
	t.Helper()
	yaml := fmt.Sprintf(`
routes:
  - { name: users, prefix: /users, upstream: %q }
  - { name: users-admin, prefix: /users/admin, upstream: %q, strip_prefix: true }
api_keys:
  free-key: free
  premium-key: premium
rules:
%s`, upstreamURL, upstreamURL+"/internal", rules)
	cfg, err := config.Parse([]byte(yaml))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func newGateway(t *testing.T, cfg *config.Config) *Gateway {
	t.Helper()
	mem := limiter.NewMemory()
	t.Cleanup(mem.Close)
	g, err := New(cfg, mem, metrics.New(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func do(g http.Handler, method, path, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.RemoteAddr = "203.0.113.7:5555"
	if key != "" {
		req.Header.Set("X-API-Key", key)
	}
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, req)
	return rec
}

func body(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("bad JSON %q: %v", rec.Body.String(), err)
	}
	return m
}

const freeRule = `
  - { name: free, match: { tiers: [free] }, key: api_key, algorithm: fixed_window, limit: 3, window: 1m }
`

func TestRoutingAndForwardedHeaders(t *testing.T) {
	up := upstream(t)
	g := newGateway(t, testConfig(t, up.URL, freeRule))

	rec := do(g, "GET", "/users/42", "free-key")
	if rec.Code != 200 {
		t.Fatalf("code %d: %s", rec.Code, rec.Body)
	}
	b := body(t, rec)
	if b["path"] != "/users/42" || b["tier"] != "free" || b["api_key"] != "" {
		t.Fatalf("upstream saw %v (want path kept, tier set, API key stripped)", b)
	}

	// Longest prefix wins, and strip_prefix rewrites onto the upstream path.
	if b := body(t, do(g, "GET", "/users/admin/stats", "")); b["path"] != "/internal/stats" {
		t.Fatalf("strip_prefix gave path %v", b["path"])
	}

	if rec := do(g, "GET", "/usersx", ""); rec.Code != 404 {
		t.Fatalf("/usersx should not match /users, got %d", rec.Code)
	}
	if rec := do(g, "GET", "/users/1", "wrong-key"); rec.Code != 401 {
		t.Fatalf("invalid key got %d, want 401", rec.Code)
	}
	if rec := do(g, "GET", "/healthz", ""); rec.Code != 200 {
		t.Fatalf("healthz %d", rec.Code)
	}
}

func TestRateLimitResponse(t *testing.T) {
	g := newGateway(t, testConfig(t, upstream(t).URL, freeRule))

	for i, wantRemaining := range []string{"2", "1", "0"} {
		rec := do(g, "GET", "/users/1", "free-key")
		if rec.Code != 200 || rec.Header().Get("X-RateLimit-Remaining") != wantRemaining {
			t.Fatalf("request %d: code %d remaining %q", i, rec.Code, rec.Header().Get("X-RateLimit-Remaining"))
		}
	}
	rec := do(g, "GET", "/users/1", "free-key")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("4th request got %d, want 429", rec.Code)
	}
	h := rec.Header()
	if h.Get("X-RateLimit-Limit") != "3" || h.Get("X-RateLimit-Remaining") != "0" || h.Get("Retry-After") == "" {
		t.Fatalf("bad 429 headers: %v", h)
	}
	if b := body(t, rec); b["error"] != "rate_limited" || b["rule"] != "free" {
		t.Fatalf("bad 429 body: %v", b)
	}

	// Rules are per tier: anonymous and premium callers are unaffected.
	if rec := do(g, "GET", "/users/1", ""); rec.Code != 200 {
		t.Fatalf("anonymous got %d", rec.Code)
	}
	if rec := do(g, "GET", "/users/1", "premium-key"); rec.Code != 200 {
		t.Fatalf("premium got %d", rec.Code)
	}
}

func TestRuleMatchingByPathAndMethod(t *testing.T) {
	rules := `
  - { name: login, match: { path_prefix: /users/login, methods: [POST] }, key: ip, algorithm: fixed_window, limit: 1, window: 1m }
`
	g := newGateway(t, testConfig(t, upstream(t).URL, rules))
	if do(g, "POST", "/users/login", "").Code != 200 || do(g, "POST", "/users/login", "").Code != 429 {
		t.Fatal("second login POST should be limited")
	}
	if do(g, "GET", "/users/login", "").Code != 200 {
		t.Fatal("GET should not match a POST-only rule")
	}
	if do(g, "POST", "/users/other", "").Code != 200 {
		t.Fatal("other paths should not match")
	}
}

func TestHotReload(t *testing.T) {
	up := upstream(t)
	g := newGateway(t, testConfig(t, up.URL, freeRule))
	for i := 0; i < 3; i++ {
		do(g, "GET", "/users/1", "free-key")
	}
	if do(g, "GET", "/users/1", "free-key").Code != 429 {
		t.Fatal("expected 429 before reload")
	}
	// Raise the limit; the existing count (3) is now under it.
	raised := strings.Replace(freeRule, "limit: 3", "limit: 10", 1)
	if err := g.Reload(testConfig(t, up.URL, raised)); err != nil {
		t.Fatal(err)
	}
	if rec := do(g, "GET", "/users/1", "free-key"); rec.Code != 200 {
		t.Fatalf("after raising the limit got %d", rec.Code)
	}
}

func TestClientIP(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "10.0.0.5:1234"
	r.Header.Set("X-Forwarded-For", "1.1.1.1, 9.9.9.9")
	if got := clientIP(r, false); got != "10.0.0.5" {
		t.Fatalf("untrusted: got %s", got)
	}
	// The last hop was added by our proxy; the first could be spoofed.
	if got := clientIP(r, true); got != "9.9.9.9" {
		t.Fatalf("trusted: got %s", got)
	}
}

func TestUpstreamDown(t *testing.T) {
	cfg := testConfig(t, "http://127.0.0.1:1", "")
	if rec := do(newGateway(t, cfg), "GET", "/users/1", ""); rec.Code != http.StatusBadGateway {
		t.Fatalf("got %d, want 502", rec.Code)
	}
}
