import http from "node:http";

import {
  ConcurrencySemaphore,
  TokenBucketRateLimiter,
  UpstreamCircuitBreaker,
} from "./limiter.mjs";
import { ProxyMetrics } from "./metrics.mjs";

export const MAX_BODY_BYTES = 1024 * 1024;
const TENANT_RE = /^[A-Za-z0-9_.-]{1,64}$/;
const METHOD_RE = /^[a-zA-Z0-9_./:-]{1,64}$/;
const DANGEROUS_KEYS = new Set(["__proto__", "constructor", "prototype"]);

function jsonResp(status, body, headers = {}) {
  return {
    status,
    headers: { "content-type": "application/json; charset=utf-8", ...headers },
    body: JSON.stringify(body),
  };
}

function rpcError(id, code, message, data) {
  return {
    jsonrpc: "2.0",
    id: id ?? null,
    error: { code, message, ...(data !== undefined ? { data } : {}) },
  };
}

function hasUnsafeKeysOrControls(value, depth = 0) {
  if (depth > 16) return "Maximum nesting depth exceeded";
  if (typeof value === "string") {
    if (/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/.test(value)) {
      return "Disallowed ASCII control characters in string";
    }
    return null;
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      const err = hasUnsafeKeysOrControls(item, depth + 1);
      if (err) return err;
    }
    return null;
  }
  if (value !== null && typeof value === "object") {
    for (const key of Object.keys(value)) {
      if (DANGEROUS_KEYS.has(key)) {
        return `Disallowed object key: ${key}`;
      }
      const err = hasUnsafeKeysOrControls(value[key], depth + 1);
      if (err) return err;
    }
  }
  return null;
}

export function validateJsonRpcRequest(
  payload,
  { allowedMethods = null, maxParamsBytes = 128 * 1024 } = {}
) {
  if (payload === null || typeof payload !== "object" || Array.isArray(payload)) {
    return { valid: false, code: -32600, message: "Request must be a JSON-RPC 2.0 object" };
  }
  if (payload.jsonrpc !== "2.0") {
    return { valid: false, code: -32600, message: "jsonrpc must equal '2.0'" };
  }
  if (
    payload.id !== undefined &&
    payload.id !== null &&
    typeof payload.id !== "string" &&
    (typeof payload.id !== "number" || !Number.isFinite(payload.id))
  ) {
    return { valid: false, code: -32600, message: "id must be a string, finite number, or null" };
  }
  if (typeof payload.method !== "string" || !METHOD_RE.test(payload.method)) {
    return { valid: false, code: -32600, message: "method must be a valid RPC method name" };
  }
  if (allowedMethods && !allowedMethods.has(payload.method)) {
    return { valid: false, code: -32601, message: `Method '${payload.method}' is not permitted by proxy` };
  }
  if (
    payload.params !== undefined &&
    (payload.params === null || typeof payload.params !== "object")
  ) {
    return { valid: false, code: -32602, message: "params must be an object or array when provided" };
  }

  if (payload.method === "tools/call") {
    if (!payload.params || Array.isArray(payload.params) || typeof payload.params.name !== "string" || !payload.params.name.trim()) {
      return { valid: false, code: -32602, message: "tools/call requires params.name string" };
    }
    if (
      payload.params.arguments !== undefined &&
      (payload.params.arguments === null || typeof payload.params.arguments !== "object" || Array.isArray(payload.params.arguments))
    ) {
      return { valid: false, code: -32602, message: "tools/call params.arguments must be a plain object" };
    }
  }

  if (payload.params !== undefined) {
    const serialized = JSON.stringify(payload.params);
    if (Buffer.byteLength(serialized, "utf8") > maxParamsBytes) {
      return { valid: false, code: -32602, message: `params exceeds ${maxParamsBytes} bytes` };
    }
    const unsafeErr = hasUnsafeKeysOrControls(payload.params);
    if (unsafeErr) {
      return { valid: false, code: -32602, message: unsafeErr };
    }
  }

  return { valid: true };
}

export class McpRateLimitProxy {
  constructor({
    upstreamUrl = "http://127.0.0.1:8080/mcp",
    upstreamHandler = null,
    tenantHeader = "x-tenant-id",
    tenantLimiter = null,
    toolLimiter = null,
    toolRateOverrides = {},
    maxConcurrent = 16,
    breaker = null,
    allowedMethods = null,
    maxParamsBytes = 128 * 1024,
    clock = () => Date.now(),
  } = {}) {
    this.upstreamUrl = upstreamUrl;
    this.upstreamHandler = upstreamHandler;
    this.tenantHeader = tenantHeader.toLowerCase();
    this.tenantLimiter = tenantLimiter || new TokenBucketRateLimiter({ capacity: 30, refillPerSecond: 5, clock });
    this.toolLimiter = toolLimiter || new TokenBucketRateLimiter({ capacity: 20, refillPerSecond: 3, clock });
    this.toolRateOverrides = { ...toolRateOverrides };
    this.semaphore = new ConcurrencySemaphore({ maxConcurrent });
    this.breaker = breaker || new UpstreamCircuitBreaker({ failureThreshold: 3, resetTimeoutMs: 15_000, clock });
    this.allowedMethods = allowedMethods ? new Set(allowedMethods) : null;
    this.maxParamsBytes = maxParamsBytes;
    this.metrics = new ProxyMetrics();
  }

  async #forwardUpstream(rpcPayload, headers) {
    if (this.upstreamHandler) {
      return await this.upstreamHandler(rpcPayload, headers);
    }
    const resp = await fetch(this.upstreamUrl, {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify(rpcPayload),
    });
    const text = await resp.text();
    let parsed = null;
    try {
      parsed = text ? JSON.parse(text) : null;
    } catch {
      parsed = null;
    }
    return { status: resp.status, body: parsed ?? text };
  }

  async dispatch({ method, url, headers = {}, rawBody = "" }) {
    const { pathname } = new URL(url, "http://localhost");

    if (pathname === "/health") {
      if (method !== "GET") return jsonResp(405, { error: "method_not_allowed" });
      return jsonResp(200, {
        status: "ok",
        breakerState: this.breaker.getState(),
        inFlight: this.semaphore.inFlight,
      });
    }

    if (pathname === "/metrics") {
      if (method !== "GET") return jsonResp(405, { error: "method_not_allowed" });
      return {
        status: 200,
        headers: { "content-type": "text/plain; version=0.0.4; charset=utf-8" },
        body: this.metrics.renderPrometheus({
          inFlight: this.semaphore.inFlight,
          breakerState: this.breaker.getState(),
        }),
      };
    }

    if (pathname !== "/mcp") {
      return jsonResp(404, { error: "not_found", message: `Unknown route: ${pathname}` });
    }
    if (method !== "POST") {
      return jsonResp(405, { error: "method_not_allowed" });
    }

    // Use JSON.parse reviver-safe check after parsing raw text
    let payload;
    try {
      payload = JSON.parse(rawBody || "null");
    } catch {
      this.metrics.validationErrors += 1;
      this.metrics.recordRequest("invalid_json", 400);
      return jsonResp(400, rpcError(null, -32700, "Parse error"));
    }

    const validation = validateJsonRpcRequest(payload, {
      allowedMethods: this.allowedMethods,
      maxParamsBytes: this.maxParamsBytes,
    });
    if (!validation.valid) {
      this.metrics.validationErrors += 1;
      this.metrics.recordRequest(payload?.method || "invalid", 400);
      return jsonResp(400, rpcError(payload?.id ?? null, validation.code, validation.message));
    }

    const normalizedHeaders = {};
    for (const [k, v] of Object.entries(headers || {})) {
      normalizedHeaders[k.toLowerCase()] = v;
    }
    const tenant = String(normalizedHeaders[this.tenantHeader] || "default").trim();
    if (!TENANT_RE.test(tenant)) {
      this.metrics.validationErrors += 1;
      this.metrics.recordRequest(payload.method, 400);
      return jsonResp(400, rpcError(payload.id ?? null, -32602, "Invalid tenant identifier header"));
    }

    const tenantQuota = this.tenantLimiter.consume(`tenant:${tenant}`, 1);
    if (!tenantQuota.allowed) {
      this.metrics.recordRateLimited("tenant", tenant, "");
      this.metrics.recordRequest(payload.method, 429);
      return jsonResp(
        429,
        rpcError(payload.id ?? null, -32029, `Rate limit exceeded for tenant '${tenant}'`),
        {
          "retry-after": String(tenantQuota.retryAfterSeconds),
          "x-ratelimit-limit": String(tenantQuota.limit),
          "x-ratelimit-remaining": "0",
        }
      );
    }

    let activeRateHeader = {
      "x-ratelimit-limit": String(tenantQuota.limit),
      "x-ratelimit-remaining": String(tenantQuota.remaining),
    };

    if (payload.method === "tools/call") {
      const toolName = payload.params.name;
      const override = this.toolRateOverrides[toolName] || null;
      const toolQuota = this.toolLimiter.consume(`tenant:${tenant}:tool:${toolName}`, 1, override);
      if (!toolQuota.allowed) {
        this.metrics.recordRateLimited("tool", tenant, toolName);
        this.metrics.recordRequest(payload.method, 429);
        return jsonResp(
          429,
          rpcError(payload.id ?? null, -32029, `Rate limit exceeded for tool '${toolName}'`),
          {
            "retry-after": String(toolQuota.retryAfterSeconds),
            "x-ratelimit-limit": String(toolQuota.limit),
            "x-ratelimit-remaining": "0",
          }
        );
      }
      activeRateHeader = {
        "x-ratelimit-limit": String(toolQuota.limit),
        "x-ratelimit-remaining": String(toolQuota.remaining),
      };
    }

    if (!this.semaphore.tryAcquire()) {
      this.metrics.concurrencyRejected += 1;
      this.metrics.recordRequest(payload.method, 503);
      return jsonResp(
        503,
        rpcError(payload.id ?? null, -32053, "Server busy: max concurrent upstream requests reached"),
        { "retry-after": "1" }
      );
    }

    try {
      const breakerCheck = this.breaker.allowRequest();
      if (!breakerCheck.allowed) {
        this.metrics.circuitRejected += 1;
        this.metrics.recordRequest(payload.method, 503);
        return jsonResp(
          503,
          rpcError(payload.id ?? null, -32054, `Upstream circuit breaker is ${breakerCheck.state}`),
          { "retry-after": String(breakerCheck.retryAfterSeconds) }
        );
      }

      const upstreamRes = await this.#forwardUpstream(payload, { "x-tenant-id": tenant });
      const status = upstreamRes?.status ?? 200;
      const body = upstreamRes?.body ?? upstreamRes;

      if (status >= 500) {
        this.breaker.recordFailure();
        this.metrics.upstreamErrors += 1;
        this.metrics.recordRequest(payload.method, 502);
        return jsonResp(
          502,
          rpcError(payload.id ?? null, -32052, `Upstream MCP server returned HTTP ${status}`)
        );
      }

      this.breaker.recordSuccess();
      this.metrics.recordRequest(payload.method, status);
      return jsonResp(status, body, activeRateHeader);
    } catch (err) {
      this.breaker.recordFailure();
      this.metrics.upstreamErrors += 1;
      this.metrics.recordRequest(payload.method, 502);
      return jsonResp(
        502,
        rpcError(payload.id ?? null, -32052, `Upstream MCP request failed: ${err?.message ?? err}`)
      );
    } finally {
      this.semaphore.release();
    }
  }
}

export function createProxyServer({ proxy, maxBodyBytes = MAX_BODY_BYTES } = {}) {
  if (!proxy) throw new TypeError("proxy instance is required");
  const server = http.createServer((req, res) => {
    const chunks = [];
    let size = 0;
    let rejected = false;

    const send = ({ status, headers = {}, body }) => {
      res.writeHead(status, {
        ...headers,
        "content-length": Buffer.byteLength(body, "utf8"),
      });
      res.end(body);
    };

    req.on("data", (chunk) => {
      if (rejected) return;
      size += chunk.length;
      if (size > maxBodyBytes) {
        rejected = true;
        send(jsonResp(413, rpcError(null, -32600, `Request body exceeds ${maxBodyBytes} bytes`)));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });

    req.on("end", async () => {
      if (rejected) return;
      const result = await proxy.dispatch({
        method: req.method,
        url: req.url,
        headers: req.headers,
        rawBody: Buffer.concat(chunks).toString("utf8"),
      });
      send(result);
    });

    req.on("error", () => {});
  });
  server.proxy = proxy;
  return server;
}
