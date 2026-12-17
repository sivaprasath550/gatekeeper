# Gatekeeper: distributed API gateway and rate limiter

An API gateway written in Go that routes traffic to backend services and enforces
rate limits **consistently across any number of gateway instances**, using
Redis and atomic Lua scripts.

- **4 rate limiting algorithms**: fixed window, sliding log, sliding window counter, token bucket
- **Exact under concurrency**: 1,000 simultaneous requests from 4 instances against a limit of 100 lets **exactly 100** through ([proof](#the-race-condition-and-the-fix))
- **Survives Redis outages** with a circuit breaker and a choice of fail-local, fail-open or fail-closed
- **Per-tier, per-route, per-IP rules** in YAML, **hot-reloaded** without a restart
- **Observability**: Prometheus metrics and a pre-built Grafana dashboard
- **One-command deploy**: `docker compose up` on a laptop or an AWS EC2 instance

## Architecture

```mermaid
flowchart LR
    C[Clients] --> N[nginx / AWS ALB<br/>load balancer]
    N --> G1[Gateway 1]
    N --> G2[Gateway 2]
    G1 <-->|atomic Lua scripts| R[(Redis<br/>shared counters)]
    G2 <--> R
    G1 --> U[users service]
    G1 --> O[orders service]
    G2 --> U
    G2 --> O
    P[Prometheus] -.scrapes.-> G1 & G2
    GF[Grafana] -.-> P
```

For each request a gateway:

1. **Routes** it by longest path prefix (`/users/admin` beats `/users`).
2. **Identifies** the client: the `X-API-Key` header maps to a tier (`free`, `premium`); no key means `anonymous`; an unknown key gets `401`.
3. **Checks every matching rule** against Redis. If any rule rejects, it returns `429` with `Retry-After` and stops, so rejected requests don't use up quota in the remaining rules.
4. **Proxies** allowed requests upstream with `X-RateLimit-*` headers. The raw API key is stripped; upstreams get `X-Client-Tier` instead.

## Algorithms

All four are implemented twice: in Go for the in-memory backend ([memory.go](internal/limiter/memory.go)) and as Redis Lua scripts ([redis.go](internal/limiter/redis.go)). One test suite runs against both.

| Algorithm | How it works | Memory per key | Accuracy | Use it for |
|---|---|---|---|---|
| `fixed_window` | Counter per fixed window (12:00:00–12:00:59) | O(1) | Up to **2× the limit** in a burst around a window boundary | Cheap coarse limits, e.g. login attempts |
| `sliding_log` | Sorted set of request timestamps | O(limit) | Exact | Low limits where exactness matters |
| `sliding_window` | `prev × (1 − elapsed/window) + current` | O(1) | Near-exact (assumes even spread in the previous window) | High-volume limits (Cloudflare's approach) |
| `token_bucket` | Bucket of `burst` tokens refilled at `limit/window` | O(1) | Exact average rate, bursts allowed by design | Public APIs (AWS, Stripe) |

The fixed window boundary problem is tested explicitly: 5 requests at t=0.9s and 5 more at t=1.0s all succeed with `fixed_window` (10 in 100 ms against a limit of 5/s), while both sliding algorithms allow only 5 ([`TestWindowBoundaryBurst`](internal/limiter/limiter_test.go)).

## Design decisions

### The race condition and the fix

With many gateway instances, the obvious implementation is wrong:

```
Instance A: GET count → 99         Instance B: GET count → 99
Instance A: 99 < 100, SET 100 ✅    Instance B: 99 < 100, SET 100 ✅   → 101 allowed ❌
```

Each algorithm is a **Lua script**. Redis runs a script to completion before running any other command, so read, check and write are one atomic step. The repo includes the broken version ([`NaiveRedisFixedWindow`](internal/limiter/redis.go)) so you can watch it fail:

```bash
docker compose up -d redis
go run ./cmd/burst race -redis 127.0.0.1:6380 -instances 4 -n 1000 -limit 100
```

Example run (the naive number varies from run to run; the Lua number never does):

```
1000 concurrent requests from 4 instances, limit 100 per minute

naive (GET then SET)   allowed 1000  -> WRONG: 900 extra requests got through (900% over the limit)
atomic Lua script      allowed  100  -> correct
```

**Why Lua instead of `MULTI`/`EXEC`?** A transaction can't branch on a value it read inside the transaction. You'd need `WATCH` plus retries, which collapses under contention on a hot key. A script reads, decides and writes in one round trip with no retries.

### Clock skew

Every script reads time with `redis.call('TIME')`, so all gateways share one clock. If each gateway used its own clock, skew between machines would shift window boundaries and loosen the limit.

### When Redis goes down

[`Failover`](internal/limiter/failover.go) wraps the Redis limiter in a **circuit breaker**. When at least 5 calls in a row fail, over at least 500 ms with no success in between, it stops calling Redis for a cooldown period, so a dead Redis costs nothing per request instead of a timeout per request. It then sends a single probe request, and closes the breaker if that succeeds. While the breaker is open, `failure_mode` decides what happens:

| Mode | Behavior | Trade-off |
|---|---|---|
| `local` (default) | Each instance limits in memory | Still protected, but effective limit = limit × instances during the outage |
| `open` | Allow everything | Full availability, no protection |
| `closed` | Reject everything | Full protection, total outage |

Every decision made without Redis is counted in `gateway_ratelimit_fallbacks_total` (by reason), and every breaker transition is logged with the error that caused it.

#### Bugs found by testing outages and load

Unit tests passed on the first version. Killing Redis and overloading the system exposed four problems:

1. **Dead pooled connections blocked recovery.** After a Redis restart the client's pool was full of dead connections, and each probe (one per 5 s) used up just one. With about 150 pooled, the gateway had still not recovered after a minute. Fix: `ConnMaxIdleTime` below the cooldown, so probes always dial fresh.
2. **Requests stalled for up to 1.4 s** when Redis became unreachable rather than refusing connections, because the client retried DNS and dialing. Fix: no retries, and one hard deadline (`redis.timeout`) for the whole check.
3. **The breaker flapped**, with over 1,000 log lines of transitions in one load test. Calls already in flight when it opened finished successfully and closed it again at once. Fix: every transition starts a new generation, and results from an older generation are ignored.
4. **Fixing 2 and 3 made limits looser.** One stall over 50 ms failed every in-flight call together, which opened the breaker on a healthy Redis; the k6 correctness test let 217 requests through instead of about 120. Fix: failures must also *persist* (`breaker_min_outage`), and the deadline is 250 ms for this single-machine setup.

**Remaining trade-off:** in `local` mode, any check that misses its deadline is decided by that instance alone, so limits are exact only while Redis answers in time. Watch the fallback metric.

A rate limiter is a protective feature, and taking down the whole API because the protection is unavailable is usually worse than briefly allowing N× the limit. That's why `local` is the default.

### Other decisions

- **Designed with Redis Cluster in mind, but not tested on it**: keys look like `rl:{client}:algorithm`, and the `{hash tag}` puts all keys for one client in the same slot. Two scripts (`fixed_window`, `sliding_window`) still build key names inside Lua, while Redis expects every key to be declared in `KEYS`; that should be fixed before running on a cluster.
- **API keys are hashed** (SHA-256 prefix) before they become Redis keys, so a Redis dump doesn't leak credentials.
- **Client IP**: with `trust_forwarded_for`, the gateway uses the **last** `X-Forwarded-For` entry, the one our own load balancer appended. Earlier entries are client-controlled and spoofable.
- **Hot reload** polls the config file's modification time. Polling works on every OS and inside Docker bind mounts, where inotify events are unreliable. An invalid config is logged and rejected, so the gateway keeps running on the previous one; unknown YAML fields are errors, so typos aren't silently ignored.
- **Graceful shutdown** drains in-flight requests on `SIGTERM`, so rolling deploys and auto-scaling don't drop requests.
- **Separate admin port** (`:9091`) for `/metrics`, so it's never exposed on the public listener.

## Quick start

Requires Docker.

```bash
docker compose up -d --build
```

| URL | What |
|---|---|
| http://localhost | The gateway (through nginx) |
| http://localhost:3000 | Grafana dashboard |
| http://localhost:9090 | Prometheus |

```bash
curl -i http://localhost/users/42 -H "X-API-Key: demo-free-key"
```

```
HTTP/1.1 200 OK
X-Ratelimit-Limit: 100
X-Ratelimit-Remaining: 19
X-Ratelimit-Reset: 1
...
{"client_tier":"free","instance":"…","method":"GET","path":"/users/42","service":"users",…}
```

### Demo: hit the limit

The free tier is a token bucket of 100/min with bursts of 20:

```bash
go run ./cmd/burst http -url http://localhost/users/1 -n 200 -c 50 -key demo-free-key
```

```
200 requests in 138ms (1453 req/s), 0 errors
  HTTP 200: 20
  HTTP 429: 180
```

### Demo: Redis failure

```bash
docker compose stop redis      # breaker opens; gateways fall back to local limits
docker compose logs gateway1   # "redis circuit breaker" state=open
docker compose start redis     # next probe succeeds; breaker closes
```

### Demo: hot reload

Edit `config/config.yaml` (for example, change the free tier's `limit`) and save. Both gateways log `config reloaded` within 2 seconds.

## Load testing

```bash
# Throughput and latency at a target request rate
docker compose --profile loadtest run --rm -e RATE=3000 k6 run /scripts/throughput.js

# Correctness: 50 clients sharing one free key across both instances for 60s
docker compose --profile loadtest run --rm k6 run /scripts/limits.js
```

### Results

Measured on one laptop with everything, including k6, in a single Docker VM (16 vCPU, 3.7 GiB), against real Redis 7.

**Correctness**

| Scenario | Expected | Result |
|---|---|---|
| 60 s of k6 traffic on one free key through both gateways (3 runs, 295k-363k requests each) | ~120 (20 burst + 100 refilled) | **120, 119, 119** |
| 1,000 concurrent requests from 4 simulated instances, limit 100, atomic Lua | 100 | **100** for every algorithm |
| Same, naive GET-then-SET | 100 | 1,000 with warm connections |
| Redis stopped for 15 s under light traffic (500 requests) | keep serving | all `200`; slowest 274 ms; breakers open after 4-5 s |
| Redis started again | recover within one cooldown or so | breakers closed after 5-6 s |

**Throughput** (`throughput.js`, `HOLD=60s`, one run each; no HTTP errors at any rate)

| Target req/s | Completed on schedule | p50 | p95 | p99 |
|---|---|---|---|---|
| 1,000 | 98.8% | 3.0 ms | 35 ms | 230 ms |
| 2,000 | 96.5% | 4.2 ms | 91 ms | 213 ms |
| 4,000 | 99.5% | 4.0 ms | 30 ms | 72 ms |
| 8,000 | 86.4% | 41 ms | 227 ms | 354 ms |

The tail is noisy (4,000 req/s beat 1,000) because other programs were sharing the laptop. At a target of 8,000 the VM ran out of CPU: the containers used about 14 of 16 cores, 4 of them k6 itself.

> For publishable numbers, run on AWS with the load generator on a **separate** instance in the same region. Running k6 on the same machine as the gateway makes them compete for CPU, so local numbers understate what the gateway can do.

## Running tests

```bash
go test ./...                                  # uses an in-process Redis fake
REDIS_ADDR=127.0.0.1:6380 go test ./...        # distributed test against real Redis
```

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs gofmt, vet and the tests with the race detector against a real Redis, then builds the Docker image.

## Deploying to AWS EC2

1. Launch an Ubuntu 24.04 **t3.small** instance. In its security group allow port 22 **from your IP only**, and port 80 from anywhere. Never open 6379, 9090 or 3000.
2. Install Docker and start the stack:
   ```bash
   sudo apt update && sudo apt install -y docker.io docker-compose-v2 git
   sudo usermod -aG docker ubuntu && newgrp docker
   git clone https://github.com/<you>/gatekeeper.git && cd gatekeeper
   GRAFANA_PASSWORD='choose-one' docker compose up -d --build
   ```
3. Reach Grafana and Prometheus through an SSH tunnel, never the open internet:
   ```bash
   ssh -L 3000:localhost:3000 -L 9090:localhost:9090 ubuntu@<ec2-ip>
   ```
4. Attach an Elastic IP so the address survives restarts.

**Production-style variant:** replace nginx with an Application Load Balancer in front of an Auto Scaling Group of gateway instances, and use ElastiCache for Redis. Point `REDIS_ADDR` at ElastiCache and set the ALB health check to `GET /healthz` on port 8080. The gateway code doesn't change.

## Project layout

```
cmd/gateway/        gateway entry point: wiring, hot reload, graceful shutdown
cmd/echo/           stand-in backend service
cmd/burst/          demo tool: concurrent bursts and the race condition demo
internal/limiter/   algorithms, Redis Lua scripts, circuit breaker
internal/gateway/   routing, client identification, rule matching, proxying
internal/config/    YAML config with strict validation
internal/metrics/   Prometheus metrics
config/             gateway config (hot-reloaded)
deploy/             nginx, Prometheus, Grafana provisioning
loadtest/           k6 scripts
```

## Possible extensions

- JWT authentication, with rate limit keys taken from token claims
- Check all matching rules in one Redis round trip (one script evaluating several rules)
- Local token batching: take N tokens from Redis at a time to cut round trips for very hot keys
- Terraform for the ALB + Auto Scaling + ElastiCache setup
