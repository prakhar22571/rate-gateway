# rate-gateway

A rate-limiting reverse proxy. It sits in front of your upstream services,
enforces per-route (and optionally per-API-key) request limits, trips a
circuit breaker around any upstream that starts failing, and exposes the
same limiting decision over HTTP and gRPC so other services can ask
"would this request be allowed?" without going through the proxy path.

Config (which routes exist, which upstream they forward to, which limiting
algorithm and limit apply) lives in a YAML file that's hot-reloaded on
change – no restart needed to roll out a new limit.

## What it does

- **Reverse proxies** HTTP requests to a configured upstream per route,
  via `httputil.ReverseProxy`.
- **Rate limits** each request against a Redis-backed limiter, selectable
  per route between two algorithms (token bucket or sliding window log –
  see [below](#token-bucket-vs-sliding-window)), with optional per-API-key
  limit overrides.
- **Circuit-breaks** each upstream independently (`sony/gobreaker`): after
  a run of consecutive failures the breaker opens and the gateway returns
  `503` immediately instead of hammering a struggling upstream; it
  half-opens after a cooldown to test recovery.
- **Serves the same limiter over gRPC** (`RateLimiter.Check`), so a
  service that isn't behind the HTTP proxy can still ask the gateway
  whether a request is within budget, sharing the exact same limiter
  state as the HTTP path.
- **Hot-reloads config** from disk via `fsnotify`, swapping the active
  config atomically so in-flight requests finish against whichever config
  they started with.
- **Is observable**: structured JSON logs (zerolog) per request, Prometheus
  metrics on `/metrics`, and OpenTelemetry traces (one span per request,
  with `limiter.check` and `upstream.call` as children, so a slow request
  can be broken down by where the time went).

## Architecture

![rate-gateway system architecture diagram](./architecture.png)

Package layout:

| Path                    | What's there |
|--------------------------|--------------|
| `cmd/gateway`            | Entrypoint: wires config, limiter, proxy, and the gRPC server together, starts both servers. |
| `cmd/llmmock`            | LLM chat-completion backend for the [LLM proxy demo](#llm-proxy-demo): calls OpenRouter when `OPENROUTER_API_KEY` is set, otherwise serves canned mock replies. |
| `internal/limiter`       | `Limiter` interface plus three implementations: in-memory token bucket, Redis token bucket, Redis sliding window log. |
| `internal/budget`        | Redis-backed per-key token budget tracker, used by the LLM proxy demo. |
| `internal/proxy`         | HTTP reverse proxy, per-upstream circuit breaker, request logging/metrics/tracing. |
| `internal/grpcserver`    | gRPC `RateLimiter.Check` service on top of the same `Limiter`. |
| `internal/config`        | YAML config loading, validation, and the `fsnotify`-based hot-reload watcher. |
| `internal/telemetry`     | Prometheus metric definitions and OpenTelemetry tracer setup. |
| `api`                    | `ratelimiter.proto` and its generated Go/gRPC bindings. |
| `deploy`                 | Demo config and static content for the two dummy upstreams used by `docker-compose.yml`. |
| `frontend`               | React chat UI for the LLM proxy demo. |
| `loadtest`               | The k6 script described below. |

## Running it locally

The whole stack – gateway, Redis, two dummy upstream services, the
LLM backend, and the chat frontend – comes up with one command:

```sh
cp .env.example .env      # optional: add an OPENROUTER_API_KEY for real model replies
docker compose up --build
```

Without a `.env` (or with an empty `OPENROUTER_API_KEY`) the `llmmock`
service serves canned replies, so the stack runs fully offline. Set
`OPENROUTER_API_KEY` and the `/llm` route proxies real chat completions
through [OpenRouter](https://openrouter.ai) instead – see the
[LLM proxy demo](#llm-proxy-demo).

This builds the gateway from the multi-stage `Dockerfile` (static Go
binary in a `golang:alpine` build stage, run from a `distroless` final
image) and starts it alongside `redis:7-alpine` and two `nginx:alpine`
containers standing in for real upstreams. The demo config at
`deploy/config.yaml` wires up three routes:

```yaml
routes:
  - path: /a
    upstream: http://upstream-a:80
    algorithm: token_bucket
    limit: {requests: 10, window: 10s}
  - path: /b
    upstream: http://upstream-b:80
    algorithm: sliding_window
    limit: {requests: 10, window: 10s}
  - path: /llm
    upstream: http://llmmock:8081
    algorithm: token_bucket
    limit: {requests: 5, window: 10s}
    token_budget: {tokens: 6000, window: 5m}
```

Once it's up:

```sh
curl http://localhost:8080/a          # forwarded to upstream-a
curl http://localhost:8080/b          # forwarded to upstream-b
curl http://localhost:8080/metrics    # Prometheus metrics
```

gRPC is on `:9090` (`RateLimiter.Check`); Redis is exposed on `:6379` if
you want to poke at limiter state directly.

To run the gateway without Docker: `go run ./cmd/gateway -config deploy/config.yaml`
(needs a Redis instance reachable at `-redis-addr`, default
`localhost:6379`). Tests: `go test -race ./...` – the `config`, `limiter`,
`proxy`, and `grpcserver` packages spin up real Redis containers via
`testcontainers-go`, so this needs Docker available locally too.

## LLM proxy demo

`frontend/` is a small React chat UI that puts three different ways the
gateway can push back on a client side by side: request-rate limiting, a
per-API-key token budget, and the circuit breaker. It talks to the
`cmd/llmmock` backend through the gateway's `/llm` route.

`llmmock` has two backends, chosen at startup by whether
`OPENROUTER_API_KEY` is set:

- **unset** – canned replies (`"mock reply to: <your message>"`) with a
  made-up `tokens_used` and simulated latency. The whole stack runs
  offline; this is what the tests and CI use.
- **set** – each message is forwarded to
  [OpenRouter](https://openrouter.ai)'s `/api/v1/chat/completions` and
  the real reply comes back, with `tokens_used` taken from OpenRouter's
  own `usage.total_tokens`. `OPENROUTER_MODEL` picks the default model
  (`liquid/lfm-2.5-2.6b:free` if unset); the frontend's model picker,
  populated from OpenRouter's zero-cost models via `llmmock`'s
  `GET /v1/models`, overrides it per request. Free models are subject to
  OpenRouter's shared per-provider rate limits – a `502` whose body reads
  `... is temporarily rate-limited upstream` means the picked model is
  saturated, not that anything is broken; switch models or retry. List
  the current free models with:

  ```sh
  curl -s https://openrouter.ai/api/v1/models \
    | jq -r '.data[].id | select(endswith(":free"))'
  ```

Either way the response `llmmock` hands the gateway is the same shape,
so everything below is identical for mock and real backends. A plain
`POST /llm` gets a `{reply, tokens_used}` JSON body; a request with
`Accept: text/event-stream` (what the frontend sends) gets an SSE stream
of `{"delta": "..."}` events. Since the token cost isn't known until the
stream ends, the gateway can't put it in a header – it reads `tokens_used`
off the finished stream, charges the budget, and appends a final
`{"budget_remaining": N, "budget_limit": N}` event.

What each throttling path looks like, end to end:

- **Rate limiting** – `/llm` is configured for `5 requests / 10s`
  (token bucket). Requests past that get a `429` with a plain-text
  body straight from `http.Error`; the UI shows *"sending too fast,
  wait a moment"*.
- **Per-key token budgets** – `/llm` also carries a `token_budget:
  {tokens: 6000, window: 5m}`. `internal/budget` deducts each reply's
  `tokens_used` from a budget tracked per `X-API-Key` (the demo uses a
  fixed key, `demo-key`). The reply that runs the balance negative is
  still served – its tokens are already spent – but drains the budget to
  zero, so the *next* request gets a `429` with a JSON body carrying
  `retry_after`, and the UI shows *"budget used up, resets in Xm0s"*. The remaining balance shows live above
  the input, via the `X-Budget-Remaining` response header, after every
  message that doesn't hit a limit.
- **Circuit breaking** – `llmmock` exposes `POST
  /v1/dev/failure-rate` to make it fail on demand. The frontend's dev
  tools toggle (below) flips that between 0% and 100%. Once 5
  consecutive requests fail, the gateway's breaker trips and returns
  `503` with no body – no `retry_after`, unlike the budget case – shown
  as *"service temporarily unavailable"*.

### Running it

Already covered by `docker compose up --build` above – it also builds
and starts `llmmock` (same `golang:alpine` → `distroless` pattern as
the gateway, via `cmd/llmmock/Dockerfile`) and `frontend` (a
`node:22-alpine` build stage producing a static Vite bundle, served by
`nginx:alpine` – the same pattern already used for the dummy upstreams
in `deploy/`). Once it's up, open **http://localhost:5173**.

The dev tools toggle is only there because `docker-compose.yml` builds
the frontend with `VITE_DEV_TOOLS=true`; it's demo-only tooling for
triggering the circuit breaker on demand; a real deployment would leave
it unset.

### Triggering each throttling state

1. **Rate limit** – send a short message and hit Send five or six
   times in quick succession (within 10 seconds). Once the bucket's
   burst capacity (5) is spent, the next reply is *"sending too fast,
   wait a moment"*.
2. **Budget exhaustion** – keep sending messages, spacing bursts out
   past the rate limit's 10s window. "Budget remaining: N" above the
   input drops with every reply. Mock replies cost ~20-40 tokens each;
   real model replies cost a few hundred to low thousands, so the
   6000-token budget goes in ~4-6 real messages (or ~150 mock ones).
   The next send after it's spent returns *"budget used up, resets in
   5m0s"*.
3. **Circuit breaker** – click "Enable upstream failures", then send
   messages. The first five each fail individually (`llmmock` is
   genuinely returning 500s; the UI shows the generic `"Error: gateway
   request failed: 500"` while the breaker is just counting them).
   After 5 consecutive failures the breaker opens, and every send
   after that comes back instantly as *"service temporarily
   unavailable"* without the gateway touching `llmmock` at all. Click
   "Disable upstream failures" and wait out the 30s cooldown to watch
   it recover.

## Load test

`loadtest/ratelimit.js` drives increasing traffic at `/a` (token bucket,
10 requests / 10s = 1 req/s sustained) using k6's `ramping-arrival-rate`
executor – 1, 3, 5, then 8 requests/second, 15 seconds per stage – well
past the configured limit, and asserts via a k6 threshold that the
*allowed*-request throughput over the whole run stays within 30% of the
configured 1 req/s, regardless of how much load was offered. That's the
actual correctness property of a rate limiter: not "what fraction of
requests got through" (which necessarily drops as offered load rises),
but "the sustained allow rate tracks the configured limit."

Run it against the compose stack:

```sh
docker compose up -d
docker run --rm --network rate-gateway_default \
  -v "$(pwd)/loadtest:/loadtest" \
  -e TARGET=http://gateway:8080 \
  grafana/k6 run /loadtest/ratelimit.js
```

### Results

From a real run against the compose stack on this machine:

| Metric | Value |
|---|---|
| Configured limit | 10 req / 10s (1.00 req/s sustained) |
| Observed allow rate | 1.135 req/s (threshold: within ±30%, i.e. 0.70–1.30 req/s – **passed**) |
| Total requests sent | 202 (68 allowed, 134 denied) |
| First denial | 26.77s into the run |
| `http_req_duration` p50 | 0.90 ms |
| `http_req_duration` p95 | 2.45 ms |
| `http_req_duration` p99 | 2.64 ms |

The first denial lands partway into the second stage (ramp crosses 1 req/s
at t=15s, but the bucket had ~10 requests of unspent burst capacity sitting
idle from the slow first stage, so it took another ~12s of the faster
stage to drain before denials started). Latency stays sub-3ms throughout –
the whole path is local containers, so this measures gateway + limiter
overhead, not network latency.

## Token bucket vs sliding window

Both algorithms are implemented as Redis-backed `Limiter`s, selected per
route via `algorithm: token_bucket` or `algorithm: sliding_window` in
config, and both do their check-and-update in a single atomic Lua script
so concurrent gateway instances can't race on the same key.

**Token bucket** stores one `(tokens, last-refill-timestamp)` pair per
key and refills continuously based on elapsed time. It's O(1) per key
regardless of traffic volume, which is why it's the default. The
tradeoff: because tokens accumulate during idle periods, a client that's
been quiet can spend its full bucket instantly, and then – if it keeps
sending – spend a second nearly-full bucket's worth again once enough
time has passed for a partial refill, all within one window's duration.
The load test above shows this in miniature: capacity 10 sitting mostly
unspent through the slow first stage let the second stage burn through
that reserve before hitting the wall.

**Sliding window log** stores the timestamp of every request in a Redis
sorted set and counts how many fall within the trailing window on every
check. That makes it exact – no window can ever contain more than the
configured limit, full stop – at the cost of O(requests-per-window)
storage per key instead of O(1).

In practice: token bucket is the right default for most routes (cheap,
and a bounded double-burst is rarely a real problem). Sliding window log
is worth the extra memory for routes where a hard, provable cap matters
more than efficiency – for example a route in front of a metered
third-party API where going over the limit has a real cost.
