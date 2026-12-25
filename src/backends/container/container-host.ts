// IWorkspaceContainerAPI — the seam CloudflareContainerBackend
// drives instead of talking to a Container binding directly. Two
// reasons it exists:
//
//   1. Same-DO vs cross-DO. A container-pool deployment wants the
//      DO that owns the Workspace (e.g. an Agent DO) to be separate
//      from the DO that owns the Container binding (a pool member
//      that can be re-leased between sessions). The pool member's
//      ctx.container isn't reachable from the Agent's isolate, but
//      an RpcTarget stub satisfying IWorkspaceContainerAPI is.
//
//   2. Testability. The interface is narrower than `Container` —
//      three methods — and fakes don't need to mimic the full
//      runtime surface.
//
// Consumers don't implement this interface directly. They mix
// `withWorkspaceContainer(Base)` into their DO class, which adds a
// single `ws` accessor returning a `WorkspaceContainerAPI` —
// an RpcTarget so it works the same in-isolate and across RPC.

import { RpcTarget } from "cloudflare:workers";
import type { WorkspaceWriteBarrier } from "../../workspace.js";
import { WorkspaceTransportError } from "../../transport-failure.js";
import {
  type ContainerExitInfo,
  containerExitInfo,
  destroyContainerExpectingExit,
  installContainerMonitor,
  getContainerLifecycle,
} from "./container-lifecycle.js";
import { CurrentContainerRuntimeIdentity, type ContainerRuntimeIdentity } from "./container-runtime-identity.js";
import { ComputerUnresponsiveError, refusedByHost } from "./container-unresponsive.js";

export type { ContainerExitInfo } from "./container-lifecycle.js";

// Identifies the Durable Object that owns the Workspace and answers
// the /ws upgrade. Plain data so it can travel over Workers RPC.
export interface WorkspaceRef {
  // Binding name in the host Worker's env that resolves to the
  // DurableObjectNamespace for the Workspace-owning DO class.
  binding: string;
  // Stringified DurableObjectId of the specific Workspace owner.
  id: string;
}

// Driver surface CloudflareContainerBackend talks to. Implemented
// by WorkspaceContainerAPI below; exposed on consumer DOs through
// the `ws` accessor that withWorkspaceContainer installs.
export interface ContainerRuntimeInfo {
  runtimeId: string;
  recoveredFrom?: ContainerExitInfo;
}

export interface IWorkspaceContainerAPI {
  // Idempotent start. Returns the durable identity of the running
  // container process once the runtime has accepted the start command;
  // readiness is verified by the backend through probeComputerdHealth.
  start(env: Record<string, string>, enableInternet: boolean): Promise<ContainerRuntimeInfo>;

  // Wire `host` → workspace inside the container's egress table.
  // Called once per backend connect(). The implementation
  // constructs the loopback Fetcher locally from {binding, id},
  // because Fetchers can't survive a Workers RPC hop.
  interceptOutboundHttp(host: string, workspace: WorkspaceRef): Promise<void>;
  interceptAllOutboundHttp(workspace: WorkspaceRef, token: string): Promise<void>;

  // Fetch against a named TCP port inside the container. The fetch
  // runs in the container-owning Durable Object, so callers across
  // Workers RPC do not need to receive and reuse a Fetcher stub.
  fetchPort(port: number, input: RequestInfo | URL, init?: RequestInit): Promise<Response>;

  // Return a Fetcher bound to the named TCP port inside the
  // container for same-isolate callers and advanced integrations.
  port(port: number): Fetcher;

  markHealthy(runtimeId: string): Promise<void>;

  // Retry only the named generation, before health and after a verified save.
  restart(env: Record<string, string>, enableInternet: boolean, runtimeId: string): Promise<ContainerRuntimeInfo>;

  // Coarse diagnostic state. The `running` flag reports whether
  // the platform still has a container instance attached; it does
  // not prove that computerd is listening or responsive. Use
  // probeComputerdHealth for readiness. Preserve any attached runtime
  // on probe failure. `exit` is populated from the in-memory monitor()
  // signal when the most recent container generation exited; it
  // resets on the next successful start().
  status(): Promise<{ running: boolean; healthy: boolean; runtimeId: string | null; exit: ContainerExitInfo | null }>;

  // Snapshot of the last container exit reason observed through
  // monitor(). Null while the current generation is alive (or
  // before any container has been started).
  exitInfo(): Promise<ContainerExitInfo | null>;
}

/** The Workspace owner supplies its generation-bound, verified save. */
export interface WorkspaceContainerOptions {
  saveWorkspace?: (runtimeId: string) => Promise<WorkspaceWriteBarrier>;
}

// Concrete implementation. Extends RpcTarget so it travels intact
// across a Workers RPC boundary; in-isolate callers see plain
// method calls. Constructed by withWorkspaceContainer's `ws`
// getter — consumers don't instantiate this directly.
export class WorkspaceContainerAPI extends RpcTarget implements IWorkspaceContainerAPI {
  readonly #container: NonNullable<DurableObjectState["container"]>;
  readonly #ctx: DurableObjectState;
  readonly #runtimeIdentity: CurrentContainerRuntimeIdentity;
  readonly #saveWorkspace: WorkspaceContainerOptions["saveWorkspace"];

  constructor(ctx: DurableObjectState, options: WorkspaceContainerOptions = {}) {
    super();
    if (!ctx.container) {
      throw new Error("WorkspaceContainerAPI: DO is not container-enabled (check wrangler.jsonc)");
    }
    this.#container = ctx.container;
    this.#ctx = ctx;
    this.#runtimeIdentity = new CurrentContainerRuntimeIdentity(ctx.storage);
    this.#saveWorkspace = options.saveWorkspace;
  }

  // Dials have separate RPC targets but share one generation. Serialize its
  // transitions, never its health probes, so a late retry sees a health write.
  async #transition<T>(run: () => Promise<T>): Promise<T> {
    const state = getContainerLifecycle(this.#ctx);
    const previous = state.transition;
    let release!: () => void;
    state.transition = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      return await run();
    } finally {
      release();
    }
  }

  start(env: Record<string, string>, enableInternet: boolean): Promise<ContainerRuntimeInfo> {
    return this.#transition(() => this.#start(env, enableInternet));
  }

  #monitor(runtime: ContainerRuntimeIdentity) {
    installContainerMonitor(this.#ctx, this.#container, async () => {
      const exit = containerExitInfo(this.#ctx);
      if (exit) await this.#runtimeIdentity.markExited(runtime, exit);
    });
  }

  #exitedBeforeSave(runtimeId: string, exit: ContainerExitInfo | null, cause?: unknown) {
    const reason = exit ? " The guest has stopped." : "";
    return new ComputerUnresponsiveError(
      runtimeId, cause,
      `The Computer exited before a Workspace save could be verified.${reason} Restart was cancelled. The next use can start from saved files; unsaved writes since the last save may be lost.`,
    );
  }

  async #start(env: Record<string, string>, enableInternet: boolean): Promise<ContainerRuntimeInfo> {
    const runtime = await this.#runtimeIdentity.get();
    const exit = runtime?.exit ?? containerExitInfo(this.#ctx) ?? null;
    if (!this.#container.running) {
      // A dead generation cannot save. Its durable Workspace is the recovery
      // source; retain the cause across reconstruction and name the possible loss.
      const recoveredFrom = runtime === null ? undefined : exit ?? {
        reason: "The container stopped without an exit report", exitedAt: Date.now(),
      };
      if (runtime !== null)
        await destroyContainerExpectingExit(this.#ctx, this.#container);
      return this.#launch(env, enableInternet, recoveredFrom);
    }
    const current = await this.#liveRuntime(runtime);
    this.#monitor(current);
    const info: ContainerRuntimeInfo = { runtimeId: current.id };
    if (current.recoveredFrom) info.recoveredFrom = current.recoveredFrom;
    return info;
  }

  async #liveRuntime(runtime: ContainerRuntimeIdentity | null) {
    // A monitor connection can fail while the guest remains alive. The platform
    // running flag is the exit fence; readiness still decides whether it is usable.
    const current = runtime ?? (await this.#runtimeIdentity.markStarted(true));
    if (current.exit) await this.#runtimeIdentity.clearExit(current);
    getContainerLifecycle(this.#ctx).exit = null;
    return current;
  }

  markHealthy(runtimeId: string) {
    return this.#transition(() => this.#markHealthy(runtimeId));
  }

  async #markHealthy(runtimeId: string) {
    const runtime = await this.#runtimeIdentity.get();
    const state = getContainerLifecycle(this.#ctx);
    if (!this.#container.running || containerExitInfo(this.#ctx) !== null || runtime?.exit ||
      runtime?.id !== runtimeId || state.expectedExitGeneration === state.currentGeneration)
      throw new WorkspaceTransportError("Computer changed during startup");
    await this.#runtimeIdentity.markHealthy(runtime);
  }

  async discardForRestart(runtimeId: string): Promise<boolean> {
    return this.#discard(runtimeId, false);
  }

  async #discardCandidate(runtimeId: string, coldOnly: boolean) {
    const state = getContainerLifecycle(this.#ctx);
    const runtime = await this.#runtimeIdentity.get();
    if (runtime?.id !== runtimeId) return null;
    const exit = containerExitInfo(this.#ctx) ?? runtime.exit ?? null;
    const exited = !this.#container.running;
    if (!exited && ((coldOnly && runtime.healthy !== false) || state.expectedExitGeneration === state.currentGeneration)) return null;
    return { runtime, exited, exit };
  }

  async #discard(runtimeId: string, coldOnly: boolean) {
    const candidate = await this.#transition(() => this.#discardCandidate(runtimeId, coldOnly));
    if (!candidate) return false;
    // Leave the exited identity for start(), which records the recovery cause.
    if (candidate.exited) return true;
    if (!coldOnly && candidate.runtime.healthy === false) {
      // Only the owner's confirmed Restart enters here. Readiness is recorded
      // before the first Workspace push, so this generation holds no user files.
      return this.#transition(async () => {
        const current = await this.#discardCandidate(runtimeId, false);
        if (!current || current.runtime.healthy !== false) return false;
        await destroyContainerExpectingExit(this.#ctx, this.#container);
        await this.#runtimeIdentity.clear(current.runtime);
        return true;
      });
    }
    if (!this.#saveWorkspace)
      throw new ComputerUnresponsiveError(
        runtimeId, undefined,
        "Restart refused: this Computer cannot verify a Workspace save. Its files have been kept.",
      );
    // Saving can reconnect to this host. Never hold its transition lock while
    // the Workspace owner flushes open files and pulls the confirmed snapshot.
    const checkpoint = await this.#saveWorkspace(runtimeId);
    try {
      return await this.#transition(async () => {
      const current = await this.#discardCandidate(runtimeId, coldOnly);
      if (!current) return false;
      if (current.exited) throw this.#exitedBeforeSave(runtimeId, current.exit);
      const runtime = current.runtime;
      const state = getContainerLifecycle(this.#ctx);
      if (!state.currentMonitorSettled)
        this.#monitor(runtime);
      checkpoint.assertHeld();
      await destroyContainerExpectingExit(this.#ctx, this.#container);
      await this.#runtimeIdentity.clear(runtime);
      return true;
      });
    } finally {
      checkpoint[Symbol.dispose]();
    }
  }

  async restart(env: Record<string, string>, enableInternet: boolean, runtimeId: string) {
    if (!(await this.#discard(runtimeId, true)))
      throw new WorkspaceTransportError("Computer changed during startup", { stage: "restart" });
    return this.#transition(() => this.#start(env, enableInternet));
  }

  async #launch(env: Record<string, string>, enableInternet: boolean, recoveredFrom?: ContainerExitInfo): Promise<ContainerRuntimeInfo> {
    const runtime = await this.#runtimeIdentity.markStarted(false, recoveredFrom);
    try {
      this.#container.start({ enableInternet, env });
      this.#monitor(runtime);
      const info: ContainerRuntimeInfo = { runtimeId: runtime.id };
      if (recoveredFrom) info.recoveredFrom = recoveredFrom;
      return info;
    } catch (error) {
      const exit = {
        reason: `Launch failed: ${error instanceof Error ? error.message : String(error)}`,
        exitedAt: Date.now(),
      };
      // A failed start command is not proof of exit if the platform is running.
      // Preserve that live generation and keep save-or-refuse for its teardown.
      if (this.#container.running) this.#monitor(runtime);
      else await this.#runtimeIdentity.markExited(runtime, exit);
      const failure = exit.reason.includes("denied") || exit.reason.includes("refused")
        ? "The platform refused to start the Computer."
        : `The Computer could not start (internal error, ref ${runtime.id}).`;
      throw new ComputerUnresponsiveError(runtime.id, error,
        `${failure} ${this.#container.running ? "Choose Restart to try again; it has not received your Workspace files." : "Start it again with files already synchronized to its Workspace. Unsaved writes may be lost."}`);
    }
  }

  status() {
    return this.#transition(() => this.#status());
  }

  async #status() {
    const runtime = await this.#runtimeIdentity.get();
    const exit = runtime?.exit ?? containerExitInfo(this.#ctx) ?? null;
    if (!this.#container.running)
      return { running: false, healthy: false, runtimeId: runtime?.id ?? null, exit };
    const current = await this.#liveRuntime(runtime);
    return { running: true, healthy: current.healthy !== false, runtimeId: current.id, exit: null };
  }

  async exitInfo(): Promise<ContainerExitInfo | null> {
    if (this.#container.running) {
      await this.#liveRuntime(await this.#runtimeIdentity.get());
      return null;
    }
    return containerExitInfo(this.#ctx) ?? (await this.#runtimeIdentity.get())?.exit ?? null;
  }

  async interceptAllOutboundHttp(ref: WorkspaceRef, token: string) {
    const exports = (this.#ctx as unknown as { exports: Record<string, unknown> }).exports as {
      WorkspaceProxy: (opts: { props: WorkspaceRef & { egressToken: string } }) => Fetcher;
    };
    const proxy = exports.WorkspaceProxy({ props: { ...ref, egressToken: token } });
    await Promise.all([
      this.#container.interceptAllOutboundHttp(proxy),
      this.#container.interceptOutboundHttps("*", proxy),
    ]);
  }

  async interceptOutboundHttp(host: string, ref: WorkspaceRef) {
    // ctx.exports.WorkspaceProxy is bound by name in the
    // consumer's Worker (they re-export WorkspaceProxy from this
    // package). The cast keeps us independent of the consumer's
    // worker-configuration.d.ts.
    // ctx.exports is present at runtime but not on the public
    // DurableObjectState type; cast through unknown to reach it.
    const exports = (this.#ctx as unknown as { exports: Record<string, unknown> }).exports as {
      WorkspaceProxy: (opts: { props: WorkspaceRef }) => Fetcher;
    };
    try {
      await this.#container.interceptOutboundHttp(host, exports.WorkspaceProxy({ props: ref }));
    } catch (error) {
      // Nothing can ever reach this container, so none is left running.
      const runtime = await this.#runtimeIdentity.get();
      if (refusedByHost(error) && runtime !== null) await this.discardForRestart(runtime.id);
      throw error;
    }
  }

  fetchPort(port: number, input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
    // Short-circuit if the container is known to have exited.
    // WorkspaceTransportError is classified by
    // isWorkspaceTransportFailure, so the Workspace cache drops
    // the stale handle. The next dial starts from its durable Workspace and
    // carries the named exit into the replacement runtime notice.
    const exit = containerExitInfo(this.#ctx);
    if (!this.#container.running && exit !== null) {
      throw new WorkspaceTransportError(`container exited: ${exit.reason}`);
    }
    return this.#container.getTcpPort(port).fetch(input, init);
  }

  port(port: number) {
    return this.#container.getTcpPort(port);
  }
}

// TS requires a mixin class's constructor to take a single rest
// parameter, so we widen here. DurableObject's runtime signature
// is still (ctx, env); the rest tuple just makes TS happy. We
// don't constrain the instance shape because DurableObject's
// `ctx` is protected — visible inside the mixin's class body via
// `extends Base`, but not as a public structural property.
// biome-ignore lint/suspicious/noExplicitAny: mixin constructor shape requires any[]
type DOCtor = new (...args: any[]) => object;

// Mixin: add a single `getWorkspaceContainer()` method to a DO
// class. Returns a fresh WorkspaceContainerAPI bound to this DO's
// ctx. One name added to the consumer's class — nothing to
// forward to super, nothing else to override. A method (not a
// getter) so it crosses Workers RPC as a callable, and the
// long-form name keeps it from colliding with anything the
// consumer's base class might already expose.
//
// Same-DO usage (Agent owns the container):
//
//   export class Agent extends withWorkspaceContainer(
//     class extends DurableObject<Env> {},
//   ) {
//     #backend = new CloudflareContainerBackend({
//       container: () => this,
//       workspace: { binding: "Agent", id: this.ctx.id.toString() },
//     });
//   }
//
// Cross-DO usage (pool member owns the container):
//
//   export class ComputerdHost extends withWorkspaceContainer(
//     class extends DurableObject<Env> {},
//   ) {}
//
//   #backend = new CloudflareContainerBackend({
//     container: () => this.env.ComputerdHost.get(memberId),
//     workspace: { binding: "Agent", id: this.ctx.id.toString() },
//   });
//
// Constructor type the mixin returns. Written explicitly so
// rolldown-plugin-dts can emit a stable .d.ts (anonymous returned
// classes with method declarations trip its TS transformer).
export type WithWorkspaceContainerCtor<TBase extends DOCtor> = TBase &
  (new (
    // biome-ignore lint/suspicious/noExplicitAny: mirror mixin constructor shape
    ...args: any[]
  ) => InstanceType<TBase> & { getWorkspaceContainer(): WorkspaceContainerAPI });

export function withWorkspaceContainer<TBase extends DOCtor>(
  Base: TBase,
): WithWorkspaceContainerCtor<TBase> {
  class WithWorkspaceContainer extends Base {
    getWorkspaceContainer(): WorkspaceContainerAPI {
      return new WorkspaceContainerAPI((this as unknown as { ctx: DurableObjectState }).ctx);
    }
  }
  return WithWorkspaceContainer as WithWorkspaceContainerCtor<TBase>;
}
