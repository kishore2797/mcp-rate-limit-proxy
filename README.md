# mcp-rate-limit-proxy

[![CI](https://github.com/kishore2797/mcp-rate-limit-proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/kishore2797/mcp-rate-limit-proxy/actions/workflows/ci.yml)

Zero-dependency **Node.js 24+** HTTP JSON-RPC proxy protecting **Model Context Protocol (MCP)** endpoints with **per-tenant & per-tool token-bucket rate limiting**, a **max-concurrency semaphore**, an **upstream circuit breaker**, **JSON-RPC schema sanitization**, and **Prometheus text metrics**.

---

### Architecture

```mermaid
flowchart LR
    Client["MCP Client\n(x-tenant-id + JSON-RPC 2.0)"] --> Val["JSON-RPC Schema & Sanitization\n(proto-key & control-char guard)"]
    Val -- Invalid --> E400["400 (-32600 / -32602)"]
    Val -- Valid --> TB1["Tenant Token Bucket"]
    TB1 -- Exhausted --> E429["429 Retry-After"]
    TB1 -- Allowed --> TB2["Per-Tool Token Bucket"]
    TB2 -- Exhausted --> E429
    TB2 -- Allowed --> Sem["Max-Concurrency Semaphore"]
    Sem -- Saturated --> E503["503 Retry-After"]
    Sem -- Acquired --> CB{"Upstream Circuit Breaker\n(closed / open / half-open)"}
    CB -- Open --> E503
    CB -- Closed / Probe --> Up["Upstream MCP Server"]
    Proxy["/metrics · /health"] --> Prom["Prometheus Text Exposition"]
```

---

### Quick Start

```js
import { McpRateLimitProxy, TokenBucketRateLimiter, createProxyServer } from "./src/index.mjs";

const proxy = new McpRateLimitProxy({
  upstreamUrl: "http://127.0.0.1:8080/mcp",
  tenantLimiter: new TokenBucketRateLimiter({ capacity: 30, refillPerSecond: 5 }),
  toolLimiter: new TokenBucketRateLimiter({ capacity: 20, refillPerSecond: 3 }),
  toolRateOverrides: {
    expensive_search: { capacity: 5, refillPerSecond: 1 },
  },
  maxConcurrent: 16,
});

const server = createProxyServer({ proxy });
server.listen(8788);
```

### Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `POST` | `/mcp` | JSON-RPC 2.0 proxy with validation, rate limits (`429`), concurrency (`503`), and circuit breaker |
| `GET` | `/health` | Readiness status (`status`, `breakerState`, `inFlight`) |
| `GET` | `/metrics` | Prometheus text metrics (`mcp_proxy_requests_total`, `mcp_proxy_rate_limited_total`, `mcp_proxy_breaker_state`, ...) |

### Run Tests (offline, zero dependencies)

```bash
npm test
```

---

*Built by [Kishore K](https://kishore2797.github.io) · [GitHub](https://github.com/kishore2797) · `kishorek1127@gmail.com`*
