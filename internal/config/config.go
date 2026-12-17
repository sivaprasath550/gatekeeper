// Package config loads and validates the gateway's YAML configuration.
package config

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"gatekeeper/internal/limiter"
)

// Config is the whole gateway configuration. Listen addresses and Redis
// settings are read at startup only; routes, API keys and rules are
// hot-reloaded when the file changes.
type Config struct {
	Listen      string `yaml:"listen"`
	AdminListen string `yaml:"admin_listen"`
	// TrustForwardedFor uses the last X-Forwarded-For entry as the client
	// IP. Enable it only behind a proxy you control (nginx, an AWS ALB),
	// which appends the real client address; otherwise clients can spoof it.
	TrustForwardedFor bool `yaml:"trust_forwarded_for"`

	Redis     Redis             `yaml:"redis"`
	RateLimit RateLimit         `yaml:"rate_limit"`
	Routes    []Route           `yaml:"routes"`
	APIKeys   map[string]string `yaml:"api_keys"` // API key -> tier name
	Rules     []Rule            `yaml:"rules"`
}

// Redis configures the shared limiter store.
type Redis struct {
	Enabled bool `yaml:"enabled"`
	// Addrs: one address for a single node, several for Redis Cluster.
	Addrs    []string      `yaml:"addrs"`
	Timeout  time.Duration `yaml:"timeout"`
	PoolSize int           `yaml:"pool_size"`
	// Password is read from the REDIS_PASSWORD environment variable only,
	// so it never lives in the config file.
	Password string `yaml:"-"`
}

// RateLimit configures behavior when Redis is unavailable.
type RateLimit struct {
	FailureMode      string        `yaml:"failure_mode"` // local | open | closed
	BreakerThreshold int           `yaml:"breaker_threshold"`
	BreakerCooldown  time.Duration `yaml:"breaker_cooldown"`
	BreakerMinOutage time.Duration `yaml:"breaker_min_outage"`
}

// Route forwards requests whose path starts with Prefix to Upstream.
type Route struct {
	Name        string `yaml:"name"`
	Prefix      string `yaml:"prefix"`
	Upstream    string `yaml:"upstream"`
	StripPrefix bool   `yaml:"strip_prefix"`
}

// Rule is one rate limit. A request is checked against every rule that
// matches it and is rejected if any of them rejects.
type Rule struct {
	Name      string            `yaml:"name"`
	Match     Match             `yaml:"match"`
	Key       string            `yaml:"key"` // ip | api_key | global
	Algorithm limiter.Algorithm `yaml:"algorithm"`
	Limit     int64             `yaml:"limit"`
	Window    time.Duration     `yaml:"window"`
	Burst     int64             `yaml:"burst"`
}

// Match selects which requests a rule applies to. Empty fields match all.
type Match struct {
	PathPrefix string   `yaml:"path_prefix"`
	Methods    []string `yaml:"methods"`
	Tiers      []string `yaml:"tiers"` // "anonymous" = no API key
}

// LimiterRule converts a config rule to a limiter rule.
func (r Rule) LimiterRule() limiter.Rule {
	return limiter.Rule{Algorithm: r.Algorithm, Limit: r.Limit, Window: r.Window, Burst: r.Burst}
}

// Load reads, defaults and validates a config file. REDIS_ADDR (comma
// separated) and REDIS_PASSWORD environment variables override the file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

// Parse is Load without the file read.
func Parse(data []byte) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true) // typos in field names are errors, not silent no-ops
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		c.Redis.Addrs = strings.Split(v, ",")
	}
	c.Redis.Password = os.Getenv("REDIS_PASSWORD")
	c.applyDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.AdminListen == "" {
		c.AdminListen = ":9091"
	}
	if c.Redis.Timeout == 0 {
		c.Redis.Timeout = 50 * time.Millisecond
	}
	if c.Redis.PoolSize == 0 {
		c.Redis.PoolSize = 200
	}
	if c.RateLimit.FailureMode == "" {
		c.RateLimit.FailureMode = string(limiter.FailLocal)
	}
	if c.RateLimit.BreakerThreshold == 0 {
		c.RateLimit.BreakerThreshold = 5
	}
	if c.RateLimit.BreakerMinOutage == 0 {
		c.RateLimit.BreakerMinOutage = 500 * time.Millisecond
	}
	if c.RateLimit.BreakerCooldown == 0 {
		c.RateLimit.BreakerCooldown = 5 * time.Second
	}
	for i := range c.Routes {
		if c.Routes[i].Name == "" {
			c.Routes[i].Name = strings.Trim(c.Routes[i].Prefix, "/")
		}
	}
	for i := range c.Rules {
		if c.Rules[i].Key == "" {
			c.Rules[i].Key = "api_key"
		}
	}
}

// Validate checks the config for mistakes, reporting the first one found.
func (c *Config) Validate() error {
	if c.Redis.Enabled && len(c.Redis.Addrs) == 0 {
		return fmt.Errorf("redis.enabled is true but no redis.addrs (or REDIS_ADDR) given")
	}
	if _, err := limiter.ParseFailureMode(c.RateLimit.FailureMode); err != nil {
		return fmt.Errorf("rate_limit.failure_mode: %w", err)
	}
	if len(c.Routes) == 0 {
		return fmt.Errorf("no routes configured")
	}
	seen := map[string]bool{}
	for i, r := range c.Routes {
		if !strings.HasPrefix(r.Prefix, "/") {
			return fmt.Errorf("routes[%d]: prefix %q must start with /", i, r.Prefix)
		}
		if seen[r.Prefix] {
			return fmt.Errorf("routes[%d]: duplicate prefix %q", i, r.Prefix)
		}
		seen[r.Prefix] = true
		u, err := url.Parse(r.Upstream)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("routes[%d]: upstream %q must be an http(s) URL", i, r.Upstream)
		}
	}
	for key, tier := range c.APIKeys {
		if key == "" || tier == "" || tier == "anonymous" {
			return fmt.Errorf("api_keys: invalid entry %q -> %q", key, tier)
		}
	}
	names := map[string]bool{}
	for i, r := range c.Rules {
		if r.Name == "" {
			return fmt.Errorf("rules[%d]: name is required", i)
		}
		if names[r.Name] {
			return fmt.Errorf("rules[%d]: duplicate name %q", i, r.Name)
		}
		names[r.Name] = true
		switch r.Key {
		case "ip", "api_key", "global":
		default:
			return fmt.Errorf("rule %q: key must be ip, api_key or global, got %q", r.Name, r.Key)
		}
		if err := r.LimiterRule().Validate(); err != nil {
			return fmt.Errorf("rule %q: %w", r.Name, err)
		}
	}
	return nil
}
