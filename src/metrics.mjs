import { BreakerState } from "./limiter.mjs";

function escapeLabel(val) {
  return String(val ?? "").replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n");
}

function labelString(labels) {
  const entries = Object.entries(labels || {});
  if (entries.length === 0) return "";
  return `{${entries.map(([k, v]) => `${k}="${escapeLabel(v)}"`).join(",")}}`;
}

export class ProxyMetrics {
  constructor() {
    this.requests = new Map();
    this.rateLimited = new Map();
    this.concurrencyRejected = 0;
    this.circuitRejected = 0;
    this.upstreamErrors = 0;
    this.validationErrors = 0;
  }

  #inc(map, keyObj) {
    const key = JSON.stringify(keyObj);
    const existing = map.get(key);
    if (existing) {
      existing.value += 1;
    } else {
      map.set(key, { labels: keyObj, value: 1 });
    }
  }

  recordRequest(method, status) {
    this.#inc(this.requests, { method: String(method || "unknown"), status: String(status) });
  }

  recordRateLimited(scope, tenant, tool = "") {
    this.#inc(this.rateLimited, { scope, tenant, tool });
  }

  renderPrometheus({ inFlight = 0, breakerState = BreakerState.CLOSED } = {}) {
    const lines = [
      "# HELP mcp_proxy_requests_total Total MCP proxy HTTP responses by JSON-RPC method and HTTP status.",
      "# TYPE mcp_proxy_requests_total counter",
    ];
    for (const { labels, value } of this.requests.values()) {
      lines.push(`mcp_proxy_requests_total${labelString(labels)} ${value}`);
    }

    lines.push(
      "# HELP mcp_proxy_rate_limited_total Total requests rejected by token-bucket rate limits.",
      "# TYPE mcp_proxy_rate_limited_total counter"
    );
    for (const { labels, value } of this.rateLimited.values()) {
      lines.push(`mcp_proxy_rate_limited_total${labelString(labels)} ${value}`);
    }

    lines.push(
      "# HELP mcp_proxy_concurrency_rejected_total Total requests rejected by max-concurrency semaphore.",
      "# TYPE mcp_proxy_concurrency_rejected_total counter",
      `mcp_proxy_concurrency_rejected_total ${this.concurrencyRejected}`,
      "# HELP mcp_proxy_circuit_rejected_total Total requests rejected while upstream circuit breaker is open.",
      "# TYPE mcp_proxy_circuit_rejected_total counter",
      `mcp_proxy_circuit_rejected_total ${this.circuitRejected}`,
      "# HELP mcp_proxy_upstream_errors_total Total upstream MCP invocation failures.",
      "# TYPE mcp_proxy_upstream_errors_total counter",
      `mcp_proxy_upstream_errors_total ${this.upstreamErrors}`,
      "# HELP mcp_proxy_validation_errors_total Total requests rejected by JSON-RPC schema validation.",
      "# TYPE mcp_proxy_validation_errors_total counter",
      `mcp_proxy_validation_errors_total ${this.validationErrors}`,
      "# HELP mcp_proxy_in_flight_requests Current in-flight upstream MCP requests.",
      "# TYPE mcp_proxy_in_flight_requests gauge",
      `mcp_proxy_in_flight_requests ${inFlight}`,
      "# HELP mcp_proxy_breaker_state Upstream circuit breaker state (1 = active state).",
      "# TYPE mcp_proxy_breaker_state gauge"
    );
    for (const st of Object.values(BreakerState)) {
      lines.push(`mcp_proxy_breaker_state{state="${st}"} ${breakerState === st ? 1 : 0}`);
    }

    return lines.join("\n") + "\n";
  }
}
