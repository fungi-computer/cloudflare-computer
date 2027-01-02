import assert from "node:assert/strict";
import { test } from "node:test";
import { registerHooks } from "node:module";
import { probeComputerdHealth } from "../src/backends/container/health-probe.ts";
import { startHeartbeat } from "../src/heartbeat.ts";
import { waitForSync } from "../vendor/rpc/src/sync-driver.ts";
import { guestAnswers } from "../src/guest-answer.ts";

// A controlled embedding host, not a second production deadline owner.
// Computer's real-Workspace tests exercise the production Cairn composition.
async function answerWithin(limit, call) {
  const deadline = new AbortController();
  const signal = limit.signal
    ? AbortSignal.any([limit.signal, deadline.signal])
    : deadline.signal;
  const timer = setTimeout(() => {
    deadline.abort(Object.assign(new Error(limit.note), { name: "TestDeadlineError" }));
  }, limit.ms);
  try {
    return await waitForSync(call(signal), signal);
  } finally {
    clearTimeout(timer);
  }
}

const options = { answerWithin, port: 8080, path: "/health", timeoutMs: 1_000 };
const flush = () => new Promise((resolve) => setImmediate(resolve));

test("protocol work without a host answer owner refuses before asking the peer", async () => {
  let calls = 0;
  await assert.rejects(guestAnswers()(() => {
    calls++;
    return Promise.resolve();
  }), /requires the host's answerWithin/u);
  assert.equal(calls, 0);
});

test("the boundary preserves its host's deadline error and owns its classification", async () => {
  const deadline = new AbortController();
  const failure = new Error("host deadline");
  const answer = guestAnswers((_limit, call) => call(deadline.signal));
  const waiting = assert.rejects(
    answer(() => new Promise(() => undefined)),
    (cause) => cause === failure,
  );
  deadline.abort(failure);
  await waiting;
  assert.equal(answer.timedOut(failure), true);
  assert.equal(answer.timedOut(new Error("host deadline")), false);
});

test("an owner's Stop is not classified as an unanswered peer", async () => {
  const owner = new AbortController();
  const failure = new Error("owner stopped");
  const answer = guestAnswers((limit, call) => call(limit.signal));
  const waiting = assert.rejects(
    answer(() => new Promise(() => undefined), owner.signal),
    (cause) => cause === failure,
  );
  owner.abort(failure);
  await waiting;
  assert.equal(answer.timedOut(failure), false);
});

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
    (cause) => cause.name === "TestDeadlineError" && /Your Computer does not answer/u.test(cause.message),
  );
  await new Promise((resolve) => setTimeout(resolve, 10));
  await refused;
  assert.equal(signal.aborted, true);
});

for (const stage of ["request", "body"]) {
  test(`our readiness wait ends when the ${stage} ignores cancellation`, async (t) => {
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const waiting = assert.rejects(probeComputerdHealth({
      fetchPort: () => stage === "request"
        ? new Promise(() => undefined)
        : Promise.resolve(new Response(new ReadableStream())),
    }, options), { name: "TestDeadlineError" });
    await flush();
    t.mock.timers.tick(options.timeoutMs);
    await waiting;
  });
}

test("one unanswered heartbeat ends the transport, without accumulating pings", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  let calls = 0;
  const failures = [];
  const stop = startHeartbeat({
    answerWithin,
    intervalMs: 10,
    ping: () => { calls++; return new Promise(() => undefined); },
    onFailure: (cause) => failures.push(cause),
  });
  try {
    t.mock.timers.tick(10);
    await flush();
    t.mock.timers.tick(29_999);
    await flush();
    assert.equal(calls, 1);
    assert.equal(failures.length, 0);
    t.mock.timers.tick(1);
    await flush();
    assert.equal(failures[0].name, "TestDeadlineError");
    t.mock.timers.tick(60_000);
    assert.equal(calls, 1);
    assert.equal(failures.length, 1);
  } finally { stop(); }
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

function machine(running, successfulLaunch = 2, exitOnProbe = false, saveWorkspace) {
  const values = new Map();
  let exited = Promise.withResolvers();
  const files = new Map();
  const savedFiles = new Map();
  const startupWrites = new Map();
  const events = [];
  let healthy = false;
  let startFailure;
  let detachedMonitor = false;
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
        files.clear();
        for (const [path, content] of startupWrites) files.set(path, content);
        startupWrites.clear();
        healthy = events.filter((event) => event === "start").length + 1 >= successfulLaunch;
        events.push("start");
        if (startFailure) {
          const reason = startFailure;
          startFailure = undefined;
          this.running = reason.running;
          throw new Error(reason.reason);
        }
        exited = Promise.withResolvers();
      },
      monitor: () => exited.promise,
      async destroy() {
        events.push("destroy");
        files.clear();
        this.running = false;
        if (!detachedMonitor) exited.resolve();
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
  const host = () => new WorkspaceContainerAPI(ctx, {
    saveWorkspace: saveWorkspace === null ? undefined : async (runtimeId) => {
      if (saveWorkspace) await saveWorkspace(runtimeId);
      else for (const [path, content] of files) savedFiles.set(path, content);
      return { assertHeld() {}, [Symbol.dispose]() {} };
    },
  });
  const connect = () => new CloudflareContainerBackend({
    answerWithin,
    container: () => ({ getWorkspaceContainer: host }),
    workspace: { binding: "COMPUTER", id: "fixture" },
    connectTimeoutMs: 800,
    healthRetryInitialDelayMs: 10,
  }).connect();
  return {
    files, savedFiles, events, connect, host,
    refuseInterception(reason) {
      ctx.container.interceptOutboundHttp = async () => {
        throw new Error(reason);
      };
    },
    writeOnStart(path, content) { startupWrites.set(path, content); },
    failNextStart(reason, running = true) { startFailure = { reason, running }; },
    stopWithoutExit(detach = false) { ctx.container.running = false; detachedMonitor = detach; },
    recover() { healthy = true; },
    async crash(reason, runningLags = false) {
      if (!runningLags) ctx.container.running = false;
      exited.reject(new Error(reason));
      await flush();
    },
    rebuild() { ctx = { ...ctx }; },
  };
}

test("a running Computer keeps unsaved files after failed readiness probes", async () => {
  const { files, events, connect } = machine(true);
  files.set("/workspace/draft", "unsaved draft");
  const error = await connect().catch((cause) => cause);
  assert.ok(files.has("/workspace/draft"));
  assert.deepEqual(events, []);
  assert.equal(error.code, "computer_unresponsive");
  assert.match(error.message, /try again/i);
  assert.match(error.message, /Restart is refused if its Workspace cannot be saved/u);
});

test("a failed cold launch retains its generation and can recover without a restart", async () => {
  const f = machine(false);
  await assert.rejects(f.connect(), { code: "computer_unresponsive" });
  assert.deepEqual(f.events, ["start"]);
  f.recover();
  await assert.rejects(f.connect(), /POST \/connect returned 409/u);
  await assert.rejects(f.connect(), { code: "computer_unresponsive" });
  assert.deepEqual(f.events, ["start", "connect"]);
});

test("a later connect recovers the same unhealthy generation after reconstruction", async () => {
  const f = machine(false);
  await assert.rejects(f.connect(), { code: "computer_unresponsive" });
  const before = (await f.host().status()).runtimeId;
  f.rebuild();
  f.recover();
  await assert.rejects(f.connect(), /POST \/connect returned 409/u);
  assert.equal((await f.host().status()).runtimeId, before);
  assert.deepEqual(f.events, ["start", "connect"]);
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

test("a live guest survives a dropped monitor connection after reconstruction", async () => {
  const f = machine(true, 1);
  const before = await f.host().start({}, false);
  f.files.set("/workspace/live-draft", "unsaved");
  await f.crash("monitor connection dropped", true);
  f.rebuild();
  const after = await f.host().start({}, false);
  assert.equal(after.runtimeId, before.runtimeId);
  assert.equal(after.recoveredFrom, undefined);
  assert.equal(f.files.get("/workspace/live-draft"), "unsaved");
  assert.equal((await f.host().status()).running, true);
  assert.deepEqual(f.events, []);
});

test("a stopped guest does not await a detached monitor during wake, state or Restart", { timeout: 2000 }, async () => {
  const f = machine(true, 1);
  const before = await f.host().start({}, false);
  f.stopWithoutExit(true);
  const after = await f.host().start({}, false);
  assert.notEqual(after.runtimeId, before.runtimeId);
  assert.equal((await f.host().status()).running, true);
  f.stopWithoutExit(true);
  assert.equal(await f.host().discardForRestart(after.runtimeId), true);
  assert.notEqual((await f.host().start({}, false)).runtimeId, after.runtimeId);
});

test("only confirmed owner Restart may discard a never-healthy generation without saving", async () => {
  const f = machine(false, 2, false, async () => { throw new Error("daemon never answers"); });
  const first = await f.host().start({}, false);
  assert.equal((await f.host().status()).healthy, false);
  assert.equal(await f.host().discardForRestart(first.runtimeId), true);
  assert.deepEqual(f.events, ["start", "destroy"]);
  assert.equal((await f.host().status()).runtimeId, null);
});

test("explicit Restart keeps unsaved files when its Workspace save fails", async () => {
  const { files, events, host } = machine(true, 1, false, async () => {
    throw new Error("Workspace storage is full");
  });
  const { runtimeId } = await host().start({}, false);
  files.set("/workspace/owner-draft", "unsaved owner draft");
  await assert.rejects(host().discardForRestart(runtimeId), /Workspace storage is full/u);
  assert.ok(files.has("/workspace/owner-draft"));
  assert.deepEqual(events, []);
});


test("a stopped generation without a surviving exit report wakes after reconstruction", async () => {
  const f = machine(true, 1);
  const before = await f.host().start({}, false);
  f.rebuild();
  f.stopWithoutExit();
  const after = await f.host().start({}, false);
  assert.notEqual(after.runtimeId, before.runtimeId);
  assert.match(after.recoveredFrom.reason, /stopped without an exit report/iu);
  assert.deepEqual(f.events, ["destroy", "start"]);
});

test("a cold launch failure keeps startup writes when its Workspace save fails", async () => {
  const f = machine(false, 2, false, async () => {
    throw new Error("Workspace snapshot is unavailable");
  });
  f.writeOnStart("/workspace/boot-draft", "written before readiness");
  await assert.rejects(f.connect(), { code: "computer_unresponsive" });
  const { runtimeId } = await f.host().status();
  await assert.rejects(f.host().restart({}, false, runtimeId), /Workspace snapshot is unavailable/u);
  assert.equal(f.files.get("/workspace/boot-draft"), "written before readiness");
  assert.deepEqual(f.events, ["start"]);
});


test("explicit Restart without a save port refuses to discard the draft", async () => {
  const f = machine(true, 1, false, null);
  const { runtimeId } = await f.host().start({}, false);
  f.files.set("/workspace/no-save", "unsaved without a save port");
  await assert.rejects(f.host().discardForRestart(runtimeId), /Restart refused.*Workspace save/u);
  assert.equal(f.files.get("/workspace/no-save"), "unsaved without a save port");
  assert.deepEqual(f.events, []);
});

test("explicit Restart waits for the generation's save and allows it to reconnect", { timeout: 2_000 }, async () => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const f = machine(true, 1, false, async (savingRuntimeId) => {
    assert.equal((await f.host().status()).runtimeId, savingRuntimeId);
    entered.resolve();
    await release.promise;
    for (const [path, content] of f.files) f.savedFiles.set(path, content);
  });
  const { runtimeId } = await f.host().start({}, false);
  f.files.set("/workspace/draft", "saved before destruction");
  const stopping = f.host().discardForRestart(runtimeId);
  try {
    const first = await Promise.race([
      entered.promise.then(() => "saving"),
      stopping.then(() => "stopped"),
    ]);
    assert.equal(first, "saving");
    assert.equal(f.files.get("/workspace/draft"), "saved before destruction");
    assert.deepEqual(f.events, []);
  } finally {
    release.resolve();
  }
  assert.equal(await stopping, true);
  assert.equal(f.files.size, 0);
  assert.equal(f.savedFiles.get("/workspace/draft"), "saved before destruction");
  assert.deepEqual(f.events, ["destroy"]);
});

test("a cold launch without a save port refuses teardown with startup files intact", async () => {
  const f = machine(false, 2, false, null);
  f.writeOnStart("/workspace/boot-draft", "unsaved startup file");
  await assert.rejects(f.connect(), { code: "computer_unresponsive" });
  const { runtimeId } = await f.host().status();
  await assert.rejects(f.host().restart({}, false, runtimeId), /Restart refused.*Workspace save/u);
  assert.equal(f.files.get("/workspace/boot-draft"), "unsaved startup file");
  assert.deepEqual(f.events, ["start"]);
});

test("a cold retry cannot discard a generation that became healthy during its save", { timeout: 2_000 }, async () => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const f = machine(false, 2, false, async () => {
    entered.resolve();
    await release.promise;
  });
  const { runtimeId } = await f.host().start({}, false);
  f.files.set("/workspace/recovered", "healthy guest draft");
  const refused = assert.rejects(f.host().restart({}, false, runtimeId), /Computer changed during startup/u);
  await entered.promise;
  await f.host().markHealthy(runtimeId);
  release.resolve();
  await refused;
  assert.equal(f.files.get("/workspace/recovered"), "healthy guest draft");
  assert.deepEqual(f.events, ["start"]);
});

test("an exit during the save refuses teardown and preserves its named reason", { timeout: 2_000 }, async () => {
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const f = machine(true, 1, false, async () => {
    entered.resolve();
    await release.promise;
  });
  const { runtimeId } = await f.host().start({}, false);
  f.files.set("/workspace/last-draft", "draft at exit");
  const refused = assert.rejects(f.host().discardForRestart(runtimeId), /exited.*Workspace.*save/iu);
  await entered.promise;
  await f.crash("daemon crashed");
  release.resolve();
  await refused;
  assert.equal(f.files.get("/workspace/last-draft"), "draft at exit");
  assert.deepEqual(f.events, []);
});

test("a failed start keeps its generation until confirmed owner Restart", async () => {
  const f = machine(false, 2, false, async () => { throw new Error("Workspace snapshot is unavailable"); });
  f.writeOnStart("/workspace/partial-launch", "partial launch draft");
  f.failNextStart("container launch denied");
  await assert.rejects(f.host().start({}, false), /platform refused to start/u);
  const before = (await f.host().status()).runtimeId;
  f.rebuild();
  const after = await f.host().start({}, false);
  assert.equal(after.runtimeId, before);
  assert.equal(f.files.get("/workspace/partial-launch"), "partial launch draft");
  assert.deepEqual(f.events, ["start"]);
  assert.equal(await f.host().discardForRestart(before), true);
  assert.equal(f.files.has("/workspace/partial-launch"), false);
  assert.deepEqual(f.events, ["start", "destroy"]);
});

test("a cold backend refuses before calling a destructive host restart", async () => {
  const files = new Map();
  let restarts = 0;
  let state = { running: false, healthy: false, runtimeId: null, exit: null };
  const host = {
    status: async () => state,
    start: async () => {
      files.set("/workspace/startup", "unsaved startup write");
      state = { ...state, running: true, runtimeId: "cold-guest" };
      return { runtimeId: state.runtimeId };
    },
    restart: async () => {
      restarts++;
      files.clear();
      return { runtimeId: "replacement" };
    },
    interceptOutboundHttp: async () => undefined,
    fetchPort: async () => new Response(null, { status: 503 }),
    markHealthy: async () => undefined,
  };
  const backend = new CloudflareContainerBackend({
    answerWithin,
    container: () => ({ getWorkspaceContainer: () => host }),
    workspace: { binding: "COMPUTER", id: "cold-fixture" },
    connectTimeoutMs: 60,
    healthRetryInitialDelayMs: 5,
    healthRetryMaxDelayMs: 10,
  });
  await assert.rejects(backend.connect(), { code: "computer_unresponsive", runtimeId: "cold-guest" });
  assert.equal(restarts, 0);
  assert.equal(files.get("/workspace/startup"), "unsaved startup write");
});

for (const reconstructed of [false, true]) {
  test(`an exited Computer wakes from its saved Workspace${reconstructed ? " after reconstruction" : " on next use"}`, async () => {
    const f = machine(false, 1, false, async () => { throw new Error("An exited guest cannot save"); });
    const before = await f.host().start({}, false);
    f.files.set("/workspace/unsaved", "lost with the exited runtime");
    await f.crash("container exited with code 137", false);
    if (reconstructed) f.rebuild();
    const after = await f.host().start({}, false);
    assert.notEqual(after.runtimeId, before.runtimeId);
    assert.equal((await f.host().status()).running, true);
    assert.match(after.recoveredFrom.reason, /code 137/iu);
    f.rebuild();
    assert.match((await f.host().start({}, false)).recoveredFrom.reason, /code 137/iu);
    assert.deepEqual(f.events, ["start", "destroy", "start"]);
  });
}

test("owner Restart after an exit clears only that generation without attempting an impossible save", async () => {
  const f = machine(false, 1, false, async () => { throw new Error("An exited guest cannot save"); });
  const before = await f.host().start({}, false);
  await f.crash("guest OOM", false);
  assert.equal(await f.host().discardForRestart(before.runtimeId), true);
  const after = await f.host().start({}, false);
  assert.notEqual(after.runtimeId, before.runtimeId);
  assert.match(after.recoveredFrom.reason, /guest OOM/iu);
  assert.equal(await f.host().discardForRestart(before.runtimeId), false);
});

test("a failed launch can start again after reconstruction and names the previous failure", async () => {
  const f = machine(false, 1);
  f.failNextStart("platform refused launch", false);
  await assert.rejects(f.host().start({}, false), /platform refused to start/u);
  f.rebuild();
  const after = await f.host().start({}, false);
  assert.ok(after.runtimeId);
  assert.match(after.recoveredFrom.reason, /platform refused launch/iu);
});

test("an exited cold readiness failure wakes instead of retaining a dead generation", async () => {
  const f = machine(false, 2);
  await assert.rejects(f.connect(), { code: "computer_unresponsive" });
  const before = await f.host().status();
  await f.crash("daemon exited during cold readiness", false);
  const after = await f.host().start({}, false);
  assert.notEqual(after.runtimeId, before.runtimeId);
  assert.match(after.recoveredFrom.reason, /cold readiness/iu);
});

test("owner Restart recovers even after two failed launches without a monitor", async () => {
  const f = machine(false, 1);
  for (const reason of ["launch denied once", "launch denied twice"]) {
    f.failNextStart(reason, false);
    await assert.rejects(f.host().start({}, false), (cause) => {
      assert.match(cause.message, /platform refused to start/u);
      assert.equal(cause.cause.message, reason);
      return true;
    });
  }
  const before = await f.host().status();
  assert.equal(await f.host().discardForRestart(before.runtimeId), true);
  const after = await f.host().start({}, false);
  assert.notEqual(after.runtimeId, before.runtimeId);
  assert.match(after.recoveredFrom.reason, /launch denied twice/u);
});

test("a host without outbound interception says Computers are not available", async (t) => {
  t.mock.method(console, "error", () => {});
  const { connect, events, host, refuseInterception } = machine(false);
  refuseInterception("interceptOutboundHttp() is not implemented in celld");
  const error = await connect().catch((cause) => cause);
  assert.equal(error.message, "Computers are not available on this self-hosted setup.");
  assert.match(error.cause.message, /not implemented in celld/u);
  assert.deepEqual(events, ["start", "destroy"]);
  assert.equal((await host().status()).running, false);
});

test("a lost monitor says why instead of dropping the error", async (t) => {
  const warning = t.mock.method(console, "warn", () => {});
  const { connect, crash } = machine(false, 1);
  await connect().catch(() => undefined);
  await crash("the request that started this I/O has ended", true);
  assert.deepEqual(warning.mock.calls.at(-1).arguments, [
    {
      message: "workspace.container.monitor_disconnected",
      running: true,
      reason: "the request that started this I/O has ended",
    },
  ]);
});
