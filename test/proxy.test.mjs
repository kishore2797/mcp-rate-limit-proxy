import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import test from "node:test";

import {
  BreakerState,
  McpRateLimitProxy,
  TokenBucketRateLimiter,
  UpstreamCircuitBreaker,
  createProxyServer,
  validateJsonRpcRequest,
} from "../src/index.mjs";

function makeClock(start = 10_000) {
  const clock = () => clock.now;
  clock.now = start;
  clock.advance = (ms) => {
    clock.now += ms;
  };
  return clock;
}

function invokeServer(server, { method, url, headers = {}, body = "" }) {
  return new Promise((resolve) => {
    const req = new EventEmitter();
    req.method = method;
    req.url = url;
    req.headers = headers;
    req.destroy = () => {};

    const chunks = [];
    let status = 200;
    let resHeaders = {};
    const res = {
      writeHead(code, hdrs) {
        status = code;
        resHeaders = hdrs || {};
      },
      end(data) {
        if (data) chunks.push(Buffer.isBuffer(data) ? data : Buffer.from(String(data)));
        const text = Buffer.concat(chunks).toString("utf8");
        const ct = String(resHeaders["content-type"] || "");
        const parsed = ct.includes("application/json") && text ? JSON.parse(text) : text;
        resolve({ status, headers: resHeaders, body: parsed });
      },
    };

    server.emit("request", req, res);
    if (body) req.emit("data", Buffer.from(body));
    req.emit("end");
  });
}

function createMockUpstream({ clock, failModeRef }) {
  const calls = [];
  const handler = async (rpcPayload, headers) => {
    calls.push({ rpcPayload, headers, ts: clock() });
    if (failModeRef.mode === "http500") {
      return { status: 500, body: { error: "upstream error" } };
    }
    if (failModeRef.mode === "throw") {
      throw new Error("ECONNREFUSED");
    }
    if (failModeRef.mode === "hang") {
      return await new Promise((resolve) => {
        failModeRef.release = () =>
          resolve({
            status: 200,
            body: { jsonrpc: "2.0", id: rpcPayload.id, result: { ok: true } },
          });
      });
    }
    if (rpcPayload.method === "tools/list") {
      return { status: 200, body: { jsonrpc: "2.0", id: rpcPayload.id, result: { tools: ["search", "delete_all"] } } };
    }
    return {
      status: 200,
      body: {
        jsonrpc: "2.0",
        id: rpcPayload.id,
        result: { content: [{ type: "text", text: `ok:${rpcPayload.params.name}` }] },
      },
    };
  };
  return { handler, calls };
}

test("per-tenant and per-tool token-bucket rate limiters enforce refill and Retry-After", async () => {
  const clock = makeClock();
  const failModeRef = { mode: "ok" };
  const upstream = createMockUpstream({ clock, failModeRef });

  const proxy = new McpRateLimitProxy({
    upstreamHandler: upstream.handler,
    tenantLimiter: new TokenBucketRateLimiter({ capacity: 3, refillPerSecond: 1, clock }),
    toolLimiter: new TokenBucketRateLimiter({ capacity: 10, refillPerSecond: 5, clock }),
    toolRateOverrides: { expensive_tool: { capacity: 1, refillPerSecond: 0.5 } },
    clock,
  });
  const server = createProxyServer({ proxy });

  const callRpc = (tenant, tool = "search") =>
    invokeServer(server, {
      method: "POST",
      url: "/mcp",
      headers: { "x-tenant-id": tenant },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: tool, arguments: {} } }),
    });

  // Tenant alpha consumes 3 tokens; 4th hits 429 with Retry-After
  assert.equal((await callRpc("alpha", "search")).status, 200);
  assert.equal((await callRpc("alpha", "search")).status, 200);
  assert.equal((await callRpc("alpha", "search")).status, 200);
  const limitedTenant = await callRpc("alpha", "search");
  assert.equal(limitedTenant.status, 429);
  assert.equal(limitedTenant.headers["retry-after"], "1");
  assert.equal(limitedTenant.headers["x-ratelimit-remaining"], "0");

  // Tenant beta has an independent bucket, and per-tool limit (capacity=1, 0.5/s -> 2s retry) triggers on 2nd call
  assert.equal((await callRpc("beta", "expensive_tool")).status, 200);
  const limitedTool = await callRpc("beta", "expensive_tool");
  assert.equal(limitedTool.status, 429);
  assert.equal(limitedTool.headers["retry-after"], "2");

  // Advance clock 2s -> both alpha tenant bucket and beta expensive_tool refill
  clock.advance(2000);
  assert.equal((await callRpc("alpha", "search")).status, 200);
  assert.equal((await callRpc("beta", "expensive_tool")).status, 200);
});

test("max-concurrency semaphore rejects excess in-flight calls with 503 and releases on completion", async () => {
  const clock = makeClock();
  const failModeRef = { mode: "hang", release: null };
  const upstream = createMockUpstream({ clock, failModeRef });
  const proxy = new McpRateLimitProxy({
    upstreamHandler: upstream.handler,
    maxConcurrent: 1,
    clock,
  });
  const server = createProxyServer({ proxy });

  const inFlightReq = invokeServer(server, {
    method: "POST",
    url: "/mcp",
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
  });

  // Yield microtask so first request acquires semaphore and awaits upstream
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(proxy.semaphore.inFlight, 1);

  const rejected = await invokeServer(server, {
    method: "POST",
    url: "/mcp",
    body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list" }),
  });
  assert.equal(rejected.status, 503);
  assert.equal(rejected.headers["retry-after"], "1");
  assert.equal(rejected.body.error.code, -32053);

  // Release first request -> semaphore returns to 0 and subsequent call succeeds
  failModeRef.release();
  assert.equal((await inFlightReq).status, 200);
  assert.equal(proxy.semaphore.inFlight, 0);

  failModeRef.mode = "ok";
  assert.equal(
    (
      await invokeServer(server, {
        method: "POST",
        url: "/mcp",
        body: JSON.stringify({ jsonrpc: "2.0", id: 3, method: "tools/list" }),
      })
    ).status,
    200
  );
});

test("circuit breaker trips on upstream errors, recovers via half-open probe, and exports Prometheus metrics", async () => {
  const clock = makeClock();
  const failModeRef = { mode: "http500" };
  const upstream = createMockUpstream({ clock, failModeRef });

  const proxy = new McpRateLimitProxy({
    upstreamHandler: upstream.handler,
    breaker: new UpstreamCircuitBreaker({ failureThreshold: 2, resetTimeoutMs: 5000, clock }),
    clock,
  });
  const server = createProxyServer({ proxy });

  const sendToolsList = () =>
    invokeServer(server, {
      method: "POST",
      url: "/mcp",
      headers: { "x-tenant-id": "acme" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 10, method: "tools/list" }),
    });

  // Two upstream 500s trip the breaker (502 returned to client)
  assert.equal((await sendToolsList()).status, 502);
  assert.equal((await sendToolsList()).status, 502);
  assert.equal(proxy.breaker.getState(), BreakerState.OPEN);

  // Open circuit short-circuits with 503 without hitting upstream
  const callsBefore = upstream.calls.length;
  const openResp = await sendToolsList();
  assert.equal(openResp.status, 503);
  assert.equal(openResp.headers["retry-after"], "5");
  assert.equal(upstream.calls.length, callsBefore);

  // Advance past resetTimeoutMs -> half-open probe succeeds and closes breaker
  clock.advance(5000);
  assert.equal(proxy.breaker.getState(), BreakerState.HALF_OPEN);
  failModeRef.mode = "ok";
  assert.equal((await sendToolsList()).status, 200);
  assert.equal(proxy.breaker.getState(), BreakerState.CLOSED);

  // Health & Prometheus metrics exposition
  const health = await invokeServer(server, { method: "GET", url: "/health" });
  assert.equal(health.status, 200);
  assert.equal(health.body.breakerState, "closed");

  const metrics = await invokeServer(server, { method: "GET", url: "/metrics" });
  assert.equal(metrics.status, 200);
  assert.match(metrics.headers["content-type"], /text\/plain/);
  assert.match(metrics.body, /mcp_proxy_requests_total\{method="tools\/list",status="200"\} 1/);
  assert.match(metrics.body, /mcp_proxy_upstream_errors_total 2/);
  assert.match(metrics.body, /mcp_proxy_circuit_rejected_total 1/);
  assert.match(metrics.body, /mcp_proxy_breaker_state\{state="closed"\} 1/);
});

test("JSON-RPC schema validation & sanitization blocks malformed payloads, prototype keys, and oversized bodies", async () => {
  const clock = makeClock();
  const failModeRef = { mode: "ok" };
  const upstream = createMockUpstream({ clock, failModeRef });
  const proxy = new McpRateLimitProxy({
    upstreamHandler: upstream.handler,
    allowedMethods: ["initialize", "tools/list", "tools/call"],
    clock,
  });
  const server = createProxyServer({ proxy, maxBodyBytes: 512 });

  // Direct validateJsonRpcRequest checks
  assert.equal(validateJsonRpcRequest({ jsonrpc: "1.0", id: 1, method: "tools/list" }).valid, false);
  assert.equal(validateJsonRpcRequest({ jsonrpc: "2.0", id: 1, method: "tools/call", params: {} }).valid, false);
  assert.equal(
    validateJsonRpcRequest({ jsonrpc: "2.0", id: 1, method: "admin/exec" }, { allowedMethods: new Set(["tools/list"]) })
      .valid,
    false
  );

  // Prototype pollution key in raw JSON body blocked before reaching upstream
  const protoResp = await invokeServer(server, {
    method: "POST",
    url: "/mcp",
    body: '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"__proto__":{"polluted":true}}}}',
  });
  assert.equal(protoResp.status, 400);
  assert.equal(protoResp.body.error.code, -32602);
  assert.match(protoResp.body.error.message, /__proto__/);

  // ASCII control chars blocked
  const ctrlResp = await invokeServer(server, {
    method: "POST",
    url: "/mcp",
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 2,
      method: "tools/call",
      params: { name: "search", arguments: { q: "bad\u0007bell" } },
    }),
  });
  assert.equal(ctrlResp.status, 400);

  // Invalid tenant header blocked
  const badTenant = await invokeServer(server, {
    method: "POST",
    url: "/mcp",
    headers: { "x-tenant-id": "bad tenant!" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 3, method: "tools/list" }),
  });
  assert.equal(badTenant.status, 400);

  // Body exceeding maxBodyBytes returns 413
  const tooLarge = await invokeServer(server, {
    method: "POST",
    url: "/mcp",
    body: "x".repeat(600),
  });
  assert.equal(tooLarge.status, 413);
  assert.equal(upstream.calls.length, 0);
});
