# Rate Gateway - File Inventory

## Root Configuration

| File | Purpose |
|------|---------|
| `go.mod` / `go.sum` | Go module definition and dependency checksums |
| `buf.yaml` / `buf.gen.yaml` | Protobuf code generation config (buf) |
| `docker-compose.yml` | Multi-service orchestration (gateway, redis, upstreams, llmmock, frontend) |
| `Dockerfile` | Gateway service container build |
| `.dockerignore` / `.gitignore` | Build/version control exclusions |
| `CLAUDE.md` | Project-specific AI assistant instructions |
| `README.md` | Project documentation |

## API Layer (Protobuf/gRPC)

| File | Purpose |
|------|---------|
| `api/gateway.proto` | Gateway service definition (health, rate limit config) |
| `api/ratelimiter.proto` | Rate limiter service definition (check, budget) |
| `api/*.pb.go` | Generated Go gRPC code (gateway, ratelimiter, grpc) |

## Gateway Service (`cmd/gateway`)

| File | Purpose |
|------|---------|
| `cmd/gateway/main.go` | Entry point: config load, Redis connect, gRPC server, HTTP proxy, signal handling |

## Internal Packages

### Config (`internal/config`)
| File | Purpose |
|------|---------|
| `config.go` | YAML config parsing (redis, upstreams, rate limits, budgets) |
| `config_test.go` | Config validation tests |

### Limiter (`internal/limiter`)
| File | Purpose |
|------|---------|
| `limiter.go` | Interface + factory for rate limiter implementations |
| `tokenbucket.go` | In-memory token bucket algorithm |
| `tokenbucket_test.go` | Token bucket unit tests |
| `slidingwindow.go` | In-memory sliding window algorithm |
| `slidingwindow_test.go` | Sliding window unit tests |
| `redis_tokenbucket.go` | Distributed token bucket using Redis Lua scripts |
| `redis_tokenbucket_test.go` | Redis token bucket integration tests (testcontainers) |

### Budget (`internal/budget`)
| File | Purpose |
|------|---------|
| `budget.go` | Token budget tracking per client (daily/monthly quotas) |
| `budget_test.go` | Budget tracking tests |

### Proxy (`internal/proxy`)
| File | Purpose |
|------|---------|
| `proxy.go` | HTTP reverse proxy with rate limit middleware, upstream selection, circuit breaker |
| `proxy_test.go` | Proxy behavior tests |

### gRPC Server (`internal/grpcserver`)
| File | Purpose |
|------|---------|
| `grpcserver.go` | gRPC server implementation (Health, RateLimiter, Budget services) |
| `grpcserver_test.go` | gRPC service tests |

### Telemetry (`internal/telemetry`)
| File | Purpose |
|------|---------|
| `telemetry.go` | OpenTelemetry setup (traces, metrics, stdout exporter) |
| `metrics.go` | Prometheus metrics definitions (requests, latency, limit hits) |

## LLM Mock Service (`cmd/llmmock`)

| File | Purpose |
|------|---------|
| `cmd/llmmock/main.go` | Mock LLM HTTP server with configurable failure rate for testing |
| `cmd/llmmock/Dockerfile` | Container build for llmmock |

## Deployment Config (`deploy/`)

| File | Purpose |
|------|---------|
| `config.yaml` | Gateway runtime config (redis addr, upstreams, rate limit rules, budgets) |
| `upstream-a/` / `upstream-b/` | Nginx test upstreams with different response content |

## Frontend (`frontend/`)

| File | Purpose |
|------|---------|
| `package.json` | React 19 + TypeScript + Vite dependencies |
| `tsconfig*.json` | TypeScript config (app, node, base) |
| `vite.config.ts` | Vite build config with proxy to gateway |
| `Dockerfile` / `.dockerignore` | Frontend container build |
| `default.conf` | Nginx config for serving built SPA |
| `index.html` | HTML entry point |

### Frontend Source (`frontend/src/`)
| File | Purpose |
|------|---------|
| `main.tsx` | App bootstrap, React 19 createRoot |
| `App.tsx` | Root component, layout, gateway connection status |
| `App.css` | Global styles |
| `index.css` | Base styles |
| `ChatWindow.tsx` | Chat UI component (messages, input, streaming display) |
| `api.ts` | Gateway API client (HTTP + WebSocket for streaming) |

## Load Testing

| File | Purpose |
|------|---------|
| `loadtest/ratelimit.js` | k6 load test script for rate limiter |

## CI/CD

| File | Purpose |
|------|---------|
| `.github/workflows/ci.yml` | GitHub Actions: build, test, lint, docker build |