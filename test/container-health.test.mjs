import assert from "node:assert/strict";
import { test } from "node:test";
import { registerHooks } from "node:module";
import { probeComputerdHealth } from "../src/backends/container/health-probe.ts";

const options = { port: 8080, path: "/health", timeoutMs: 1_000 };
const flush = () => new Promise((resolve) => setImmediate(resolve));

test("readiness consumes the daemon GET response before becoming healthy", async () => {
  let controller;
  let cancelled = false;
  const response = new Response(
    new ReadableStream({
      start(value) {
        controller = value;
      },
      cancel() {
        cancelled = true;
      },
    }),
  );
  const calls = [];
  const host = {
    async fetchPort(...args) {
      calls.push(args);
      return response;
    },
  };
  let healthy = false;
  const waiting = probeComputerdHealth(host, options).then(() => {
    healthy = true;
  });
  await flush();
  assert.equal(healthy, false);
  assert.equal(calls.length, 1);
  assert.equal(calls[0][0], 8080);
  assert.equal(calls[0][1], "http://container/health");
  assert.equal(calls[0][2].method, "GET");
  assert.ok(calls[0][2].signal instanceof AbortSignal);
  controller.enqueue(new TextEncoder().encode("ok\n"));
  await flush();
  assert.equal(healthy, false, "a partial response cannot establish readiness");
  controller.close();
  await waiting;
  assert.equal(healthy, true);
  assert.equal(cancelled, false);
  assert.equal(response.bodyUsed, true);
});

test("readiness refuses an unsuccessful daemon response", async () => {
  const response = new Response("not ready\n", { status: 503 });
  await assert.rejects(
    probeComputerdHealth({ fetchPort: async () => response }, options),
    /computerd health returned 503/u,
  );
  assert.equal(response.bodyUsed, true);
});

test("readiness refuses a successful status whose body cannot complete", async () => {
  const failure = new Error("health response interrupted");
  const response = new Response(
    new ReadableStream({
      start(controller) {
        controller.error(failure);
      },
    }),
  );
  await assert.rejects(
    probeComputerdHealth({ fetchPort: async () => response }, options),
    (cause) => cause === failure,
  );
});

test("the existing deadline signal bounds the readiness request", async () => {
  let signal;
  const refused = assert.rejects(
    probeComputerdHealth(
      {
        fetchPort: async (_port, _url, init) => {
          signal = init.signal;
          return await new Promise((_resolve, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), {
              once: true,
            });
          });
        },
      },
      { ...options, timeoutMs: 1 },
    ),
    (cause) => cause instanceof DOMException && cause.name === "TimeoutError",
  );
  await new Promise((resolve) => setTimeout(resolve, 10));
  await refused;
  assert.equal(signal.aborted, true);
});

const hooks = registerHooks({
  resolve(specifier, context, next) {
    if (specifier === "cloudflare:workers")
      return { shortCircuit: true, url: "data:text/javascript,export class RpcTarget {}" };
    return next(specifier, context);
  },
});
const { CloudflareContainerBackend, WorkspaceContainerAPI } =
  await import("../dist/backends/container/index.js");
hooks.deregister();

function machine(running, successfulLaunch = 2, exitOnProbe = false) {
  const values = new Map();
  let exited = Promise.withResolvers();
  const files = new Set();
  const events = [];
  let healthy = false;
  let ctx = {
    storage: {
      get: async (key) => values.get(key),
      put: async (key, value) => values.set(key, value),
      delete: async (key) => values.delete(key),
    },
    exports: { WorkspaceProxy: () => ({}) },
    container: {
      running,
      start() {
        this.running = true;
        healthy = events.filter((event) => event === "start").length + 1 >= successfulLaunch;
        events.push("start");
        exited = Promise.withResolvers();
      },
      monitor: () => exited.promise,
      async destroy() {
        events.push("destroy");
        files.clear();
        this.running = false;
        exited.resolve();
      },
      interceptOutboundHttp: async () => undefined,
      getTcpPort: () => ({
        fetch: async (url) => {
          if (url.endsWith("/connect")) {
            events.push("connect");
            healthy = false;
            return new Response(null, { status: 409 });
          }
          if (exitOnProbe) {
            exitOnProbe = false;
            // A reported exit can precede the platform clearing running.
            exited.resolve();
            throw new Error("container exited");
          }
          return new Response(null, { status: healthy ? 200 : 503 });
        },
      }),
    },
  };
  const host = () => new WorkspaceContainerAPI(ctx);
  const connect = () => new CloudflareContainerBackend({
    container: () => ({ getWorkspaceContainer: host }),
    workspace: { binding: "COMPUTER", id: "fixture" },
    connectTimeoutMs: 800,
    healthRetryInitialDelayMs: 10,
  }).connect();
  return { files, events, connect, host, rebuild() { ctx = { ...ctx }; } };
}

test("a running Computer keeps unsaved files after failed readiness probes", async () => {
  const { files, events, connect } = machine(true);
  files.add("/workspace/draft");
  const error = await connect().catch((cause) => cause);
  assert.ok(files.has("/workspace/draft"));
  assert.deepEqual(events, []);
  assert.equal(error.code, "computer_unresponsive");
  assert.match(error.message, /try again/i);
  assert.match(error.message, /unsaved files may be lost/i);
});

test("a failed cold launch retries once and reaches the connection handshake", async () => {
  const { events, connect } = machine(false);
  // Stop at the handshake. No live daemon or WebSocket is involved.
  await assert.rejects(connect(), /POST \/connect returned 409/u);
  await assert.rejects(connect(), { code: "computer_unresponsive" });
  assert.deepEqual(events, ["start", "destroy", "start", "connect"]);
});

test("a later connect retries an unhealthy generation after reconstruction", async () => {
  const { events, connect, rebuild } = machine(false, 3);
  await assert.rejects(connect(), (error) => {
    assert.doesNotMatch(error.message, /unsaved/i);
    return true;
  });
  rebuild();
  await assert.rejects(connect(), /POST \/connect returned 409/u);
  assert.deepEqual(events, ["start", "destroy", "start", "destroy", "start", "connect"]);
});

test("concurrent cold dials can retry until one observes health", async () => {
  const { events, host, rebuild } = machine(false);
  const first = host();
  const { runtimeId } = await first.start({}, false);
  const second = host();
  await second.start({}, false);
  const next = await first.restart({}, false, runtimeId);
  await assert.rejects(second.restart({}, false, runtimeId));
  await Promise.all([first.markHealthy(next.runtimeId), assert.rejects(second.restart({}, false, next.runtimeId))]);
  rebuild();
  await assert.rejects(host().restart({}, false, next.runtimeId));
  assert.deepEqual(events, ["start", "destroy", "start"]);
  assert.equal(await host().discardForRestart("stale"), false);
  assert.equal(await host().discardForRestart(next.runtimeId), true);
  assert.equal(await host().discardForRestart(next.runtimeId), false);
});

test("an observed exit still lets Workspace reconnect to a fresh guest", async () => {
  const { connect, events } = machine(true, 1, true);
  await assert.rejects(connect(), { name: "WorkspaceTransportError" });
  await assert.rejects(connect(), /POST \/connect returned 409/u);
  assert.deepEqual(events, ["destroy", "start", "connect"]);
});
