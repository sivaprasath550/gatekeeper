// Command gateway runs the Gatekeeper API gateway.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"gatekeeper/internal/config"
	"gatekeeper/internal/gateway"
	"gatekeeper/internal/limiter"
	"gatekeeper/internal/metrics"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to the YAML config")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(*configPath, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(configPath string, log *slog.Logger) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	m := metrics.New()

	mem := limiter.NewMemory()
	defer mem.Close()
	var lim limiter.Limiter = mem
	if cfg.Redis.Enabled {
		rdb := redis.NewUniversalClient(&redis.UniversalOptions{
			Addrs:        cfg.Redis.Addrs,
			Password:     cfg.Redis.Password,
			DialTimeout:  cfg.Redis.Timeout * 4,
			ReadTimeout:  cfg.Redis.Timeout,
			WriteTimeout: cfg.Redis.Timeout,
			PoolSize:     cfg.Redis.PoolSize,
			// While the breaker is open nothing is sent to Redis, so every
			// pooled connection sits idle. Discarding connections idle for
			// longer than half the cooldown means the recovery probe always
			// dials a fresh connection. Without this, after a Redis restart the
			// pool is full of dead connections and each probe (one per
			// cooldown) burns just one of them.
			ConnMaxIdleTime: cfg.RateLimit.BreakerCooldown / 2,
			// Fail fast: a late rate limit decision is worse than falling back.
			// The defaults (3 command retries, 5 dial attempts) made requests
			// wait over a second while Redis was unreachable.
			MaxRetries:            -1,
			DialerRetries:         1,
			ContextTimeoutEnabled: true,
		})
		defer rdb.Close()
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			// Start anyway: the breaker will route around Redis until it is up.
			log.Warn("redis unreachable at startup", "addrs", cfg.Redis.Addrs, "err", err)
		}
		cancel()
		mode, _ := limiter.ParseFailureMode(cfg.RateLimit.FailureMode)
		lim = &limiter.Failover{
			Primary:   limiter.NewRedis(rdb, "rl"),
			Fallback:  mem,
			Mode:      mode,
			Threshold: cfg.RateLimit.BreakerThreshold,
			MinOutage: cfg.RateLimit.BreakerMinOutage,
			Timeout:   cfg.Redis.Timeout,
			Cooldown:  cfg.RateLimit.BreakerCooldown,
			OnStateChange: func(s limiter.BreakerState, err error) {
				m.BreakerState.Set(float64(s))
				log.Warn("redis circuit breaker", "state", s.String(), "failure_mode", mode, "err", err)
			},
			OnDegraded: func(reason string) { m.Fallbacks.WithLabelValues(reason).Inc() },
		}
	}
	log.Info("rate limiter ready", "backend", map[bool]string{true: "redis", false: "memory"}[cfg.Redis.Enabled],
		"failure_mode", cfg.RateLimit.FailureMode, "rules", len(cfg.Rules), "routes", len(cfg.Routes))

	gw, err := gateway.New(cfg, lim, m, log)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go watchConfig(ctx, configPath, gw, m, log)

	admin := http.NewServeMux()
	admin.Handle("/metrics", promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{}))
	admin.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })

	servers := []*http.Server{
		{Addr: cfg.Listen, Handler: gw, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 120 * time.Second},
		{Addr: cfg.AdminListen, Handler: admin, ReadHeaderTimeout: 5 * time.Second},
	}
	errc := make(chan error, len(servers))
	for _, s := range servers {
		go func() {
			log.Info("listening", "addr", s.Addr)
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
			}
		}()
	}

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down, draining in-flight requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, s := range servers {
		_ = s.Shutdown(shutdownCtx)
	}
	return nil
}

// watchConfig polls the config file and hot-reloads it when it changes.
// Polling (rather than inotify) also works for files mounted into Docker
// containers and on every OS. A bad config is logged and ignored, so a typo
// never takes the gateway down.
func watchConfig(ctx context.Context, path string, gw *gateway.Gateway, m *metrics.Metrics, log *slog.Logger) {
	lastMod := modTime(path)
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		mod := modTime(path)
		if mod.Equal(lastMod) {
			continue
		}
		lastMod = mod
		cfg, err := config.Load(path)
		if err == nil {
			err = gw.Reload(cfg)
		}
		if err != nil {
			m.Reloads.WithLabelValues("error").Inc()
			log.Error("config reload rejected, keeping previous config", "err", err)
			continue
		}
		m.Reloads.WithLabelValues("ok").Inc()
		log.Info("config reloaded", "rules", len(cfg.Rules), "routes", len(cfg.Routes))
	}
}

func modTime(path string) time.Time {
	fi, err := os.Stat(path)
	if err != nil {
		return time.Time{}
	}
	return fi.ModTime()
}
