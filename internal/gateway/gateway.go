// Package gateway is the HTTP entry point: it identifies the client, applies
// rate limit rules, and reverse-proxies allowed requests to upstream services.
package gateway

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"gatekeeper/internal/config"
	"gatekeeper/internal/limiter"
	"gatekeeper/internal/metrics"
)

const anonymousTier = "anonymous"

// Gateway is an http.Handler. Its routing table and rules can be swapped
// at runtime with Reload without dropping in-flight requests.
type Gateway struct {
	limiter   limiter.Limiter
	metrics   *metrics.Metrics
	log       *slog.Logger
	transport http.RoundTripper
	state     atomic.Pointer[state]
}

// state is an immutable snapshot built from one config version.
type state struct {
	cfg    *config.Config
	routes []*route // longest prefix first
	rules  []config.Rule
}

type route struct {
	cfg   config.Route
	proxy *httputil.ReverseProxy
}

// New builds a gateway from cfg.
func New(cfg *config.Config, lim limiter.Limiter, m *metrics.Metrics, log *slog.Logger) (*Gateway, error) {
	g := &Gateway{
		limiter: lim,
		metrics: m,
		log:     log,
		// One shared transport so upstream connections are pooled and reused.
		transport: &http.Transport{
			Proxy:               nil,
			DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        2000,
			MaxIdleConnsPerHost: 1000,
			IdleConnTimeout:     90 * time.Second,
		},
	}
	if err := g.Reload(cfg); err != nil {
		return nil, err
	}
	return g, nil
}

// Reload atomically switches to a new config.
func (g *Gateway) Reload(cfg *config.Config) error {
	s := &state{cfg: cfg, rules: cfg.Rules}
	for _, rc := range cfg.Routes {
		target, err := url.Parse(rc.Upstream)
		if err != nil {
			return fmt.Errorf("route %q: %w", rc.Name, err)
		}
		rc := rc
		s.routes = append(s.routes, &route{cfg: rc, proxy: &httputil.ReverseProxy{
			Transport: g.transport,
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(target)
				pr.SetXForwarded()
				if rc.StripPrefix {
					p := strings.TrimPrefix(pr.In.URL.Path, rc.Prefix)
					if !strings.HasPrefix(p, "/") {
						p = "/" + p
					}
					pr.Out.URL.Path = singleJoin(target.Path, p)
					pr.Out.URL.RawPath = ""
				}
			},
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				g.log.Warn("upstream error", "route", rc.Name, "err", err)
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "bad_gateway"})
			},
		}})
	}
	slices.SortFunc(s.routes, func(a, b *route) int { return len(b.cfg.Prefix) - len(a.cfg.Prefix) })
	g.state.Store(s)
	return nil
}

func singleJoin(a, b string) string {
	return strings.TrimSuffix(a, "/") + b
}

// pathHasPrefix matches "/users" against "/users" and "/users/1" but not "/usersx".
func pathHasPrefix(path, prefix string) bool {
	if prefix == "/" {
		return true
	}
	return path == prefix || strings.HasPrefix(path, strings.TrimSuffix(prefix, "/")+"/")
}

// client is who is making the request.
type client struct {
	ip     string
	tier   string
	keyID  string // hash of the API key, never the key itself
	hasKey bool
}

func (g *Gateway) identify(r *http.Request, s *state) (client, bool) {
	c := client{ip: clientIP(r, s.cfg.TrustForwardedFor), tier: anonymousTier}
	key := r.Header.Get("X-API-Key")
	if key == "" {
		return c, true
	}
	tier, ok := s.cfg.APIKeys[key]
	if !ok {
		return c, false
	}
	sum := sha256.Sum256([]byte(key))
	c.tier, c.keyID, c.hasKey = tier, hex.EncodeToString(sum[:8]), true
	return c, true
}

func clientIP(r *http.Request, trustXFF bool) string {
	if trustXFF {
		// Our own proxy appends the address it saw, so the last entry is
		// the one we can trust. Earlier entries are client-supplied.
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			if ip := strings.TrimSpace(parts[len(parts)-1]); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func ruleMatches(rule config.Rule, r *http.Request, c client) bool {
	m := rule.Match
	if m.PathPrefix != "" && !pathHasPrefix(r.URL.Path, m.PathPrefix) {
		return false
	}
	if len(m.Methods) > 0 && !slices.ContainsFunc(m.Methods, func(x string) bool { return strings.EqualFold(x, r.Method) }) {
		return false
	}
	if len(m.Tiers) > 0 && !slices.Contains(m.Tiers, c.tier) {
		return false
	}
	return true
}

// limitKey identifies the bucket a request counts against.
func limitKey(rule config.Rule, c client) string {
	switch rule.Key {
	case "global":
		return rule.Name
	case "api_key":
		if c.hasKey {
			return rule.Name + ":key:" + c.keyID
		}
	}
	return rule.Name + ":ip:" + c.ip // "ip", or "api_key" with no key
}

// ServeHTTP implements http.Handler.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	s := g.state.Load()
	rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
	routeName := "unmatched"
	defer func() {
		g.metrics.Requests.WithLabelValues(routeName, strconv.Itoa(rec.code)).Inc()
		g.metrics.RequestDuration.WithLabelValues(routeName).Observe(time.Since(start).Seconds())
	}()

	if r.URL.Path == "/healthz" {
		writeJSON(rec, http.StatusOK, map[string]any{"status": "ok"})
		return
	}

	var rt *route
	for _, candidate := range s.routes {
		if pathHasPrefix(r.URL.Path, candidate.cfg.Prefix) {
			rt = candidate
			break
		}
	}
	if rt == nil {
		writeJSON(rec, http.StatusNotFound, map[string]any{"error": "no_route"})
		return
	}
	routeName = rt.cfg.Name

	c, ok := g.identify(r, s)
	if !ok {
		writeJSON(rec, http.StatusUnauthorized, map[string]any{"error": "invalid_api_key"})
		return
	}

	// Check every matching rule; stop at the first rejection so a rejected
	// request does not use up quota in the remaining rules.
	var tightest *limiter.Result
	for _, rule := range s.rules {
		if !ruleMatches(rule, r, c) {
			continue
		}
		t0 := time.Now()
		res, err := g.limiter.Allow(r.Context(), limitKey(rule, c), rule.LimiterRule())
		g.metrics.LimiterDuration.WithLabelValues(string(rule.Algorithm)).Observe(time.Since(t0).Seconds())
		if err != nil {
			// Failover absorbs backend errors, so this is a programming or
			// config error. Let the request through rather than fail it.
			g.log.Error("rate limit check failed", "rule", rule.Name, "err", err)
			continue
		}
		if !res.Allowed {
			g.metrics.Decisions.WithLabelValues(rule.Name, "rejected").Inc()
			setLimitHeaders(rec.Header(), res)
			retry := seconds(res.RetryAfter)
			rec.Header().Set("Retry-After", strconv.FormatInt(retry, 10))
			writeJSON(rec, http.StatusTooManyRequests, map[string]any{
				"error":               "rate_limited",
				"rule":                rule.Name,
				"retry_after_seconds": retry,
			})
			return
		}
		g.metrics.Decisions.WithLabelValues(rule.Name, "allowed").Inc()
		if tightest == nil || res.Remaining < tightest.Remaining {
			cp := res
			tightest = &cp
		}
	}
	if tightest != nil {
		setLimitHeaders(rec.Header(), *tightest)
	}

	// Upstreams get the caller's tier, never the raw API key.
	r.Header.Del("X-API-Key")
	r.Header.Set("X-Client-Tier", c.tier)
	rt.proxy.ServeHTTP(rec, r)
}

func setLimitHeaders(h http.Header, res limiter.Result) {
	h.Set("X-RateLimit-Limit", strconv.FormatInt(res.Limit, 10))
	h.Set("X-RateLimit-Remaining", strconv.FormatInt(max(res.Remaining, 0), 10))
	h.Set("X-RateLimit-Reset", strconv.FormatInt(seconds(res.ResetAfter), 10))
}

// seconds rounds up, so clients never retry too early.
func seconds(d time.Duration) int64 {
	return int64(math.Ceil(d.Seconds()))
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

// statusRecorder captures the status code for metrics.
type statusRecorder struct {
	http.ResponseWriter
	code        int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.code, r.wroteHeader = code, true
	}
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach Flush etc. on the real writer.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
