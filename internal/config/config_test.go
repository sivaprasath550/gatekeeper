package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestShippedConfigIsValid(t *testing.T) {
	data, err := os.ReadFile("../../config/config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c, err := Parse(data)
	if err != nil {
		t.Fatalf("config.yaml: %v", err)
	}
	if c.Rules[0].Window != time.Minute {
		t.Fatalf("durations not parsed: %v", c.Rules[0].Window)
	}
}

func TestRejectsBadConfigs(t *testing.T) {
	base := "routes: [{prefix: /a, upstream: 'http://a:1'}]\n"
	cases := map[string]string{
		"typo in field":    base + "ruels: []\n",
		"no routes":        "routes: []\n",
		"relative prefix":  "routes: [{prefix: a, upstream: 'http://a:1'}]\n",
		"bad upstream":     "routes: [{prefix: /a, upstream: 'a:1'}]\n",
		"unknown alg":      base + "rules: [{name: r, algorithm: leaky, limit: 1, window: 1s}]\n",
		"zero limit":       base + "rules: [{name: r, algorithm: fixed_window, limit: 0, window: 1s}]\n",
		"bad key":          base + "rules: [{name: r, key: cookie, algorithm: fixed_window, limit: 1, window: 1s}]\n",
		"duplicate rule":   base + "rules: [{name: r, algorithm: fixed_window, limit: 1, window: 1s}, {name: r, algorithm: fixed_window, limit: 1, window: 1s}]\n",
		"bad failure mode": base + "rate_limit: {failure_mode: maybe}\n",
		"redis no addr":    base + "redis: {enabled: true}\n",
	}
	t.Setenv("REDIS_ADDR", "")
	for name, yaml := range cases {
		if _, err := Parse([]byte(yaml)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestEnvOverridesRedis(t *testing.T) {
	t.Setenv("REDIS_ADDR", "r1:6379,r2:6379")
	t.Setenv("REDIS_PASSWORD", "s3cret")
	c, err := Parse([]byte("routes: [{prefix: /a, upstream: 'http://a:1'}]\nredis: {enabled: true}\n"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.Redis.Addrs, ",") != "r1:6379,r2:6379" || c.Redis.Password != "s3cret" {
		t.Fatalf("got %+v", c.Redis)
	}
}
