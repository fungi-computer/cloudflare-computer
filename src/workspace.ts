// Host-side Workspace facade.
//
// Runs inside a Cloudflare Worker / Durable Object. Owns a local
// dofs Database (the host store) and a SyncRPC connection
// to computerd. Filesystem operations on Workspace.fs mutate the local
// store directly via the WorkspaceFilesystem class from
// @cloudflare/dofs; sync between the host store and computerd
// is driven explicitly via Workspace.push() / Workspace.pull().
// Command-backend pre-exec push / post-exec pull brackets are
// routed through Workspace.runtime.exec.

/** A checkpoint is usable only while its guest write barrier remains held. */
export interface WorkspaceWriteBarrier extends Disposable {
  assertHeld(): void;
}

import type { RpcStub } from "@fungi.computer/capnweb";
import type { ShellRPC, UnplacedFiles, UnsavedFiles } from "@cloudflare/computer-rpc";
import { type OnSyncProgress, pullOnce, pushOnce, reconcileWatermarks, waitForSync } from "@cloudflare/computer-rpc/driver";
import {
  type ApplyResult,
  Database,
  type DurableObjectStorageLike,
  initializeSchema,
  SQLiteWorkspaceProvider,
  WorkspaceFilesystem,
} from "@cloudflare/dofs";

import {
  type ArtifactClient,
  ArtifactError,
  createArtifact,
  runArtifactsCLI,
} from "./artifacts/index.js";
import type { AssetsClient } from "./assets/index.js";
import type { BackendHandle, WorkspaceBackend } from "./backend.js";
import { guestAnswers, type AnswerWithin, type GuestAnswer } from "./guest-answer.js";
import { ExecutionRuntimeTracker, SqlExecutionRuntimeStore } from "./execution-runtime-tracker.js";
import type { GitClient, GitClientFactory, GitIdentity } from "./git/index.js";
import { MountIndex } from "./mounts/index.js";
import { buildMountRegistry, type MountValue } from "./mounts/registry.js";
import type { Mount } from "./mounts/types.js";
import { noopObserver, safeErrorMessage, type WorkspaceObserver, withSpan } from "./observe.js";
import { WorkspaceRuntime } from "./runtime/runtime.js";
import {
  isModuleBackend,
  type WorkspaceModuleBackend,
  type WorkspaceModuleBackendHandle,
  type WorkspaceRegisteredBackend,
  type WorkspaceRuntimeEvent,
} from "./runtime/types.js";
import { CommandExecutor, maybeDispose, spawnShell } from "./shell.js";
import { WorkspaceStub } from "./stub.js";
import {
  isWorkspacePreDispatchTransportFailure,
  isWorkspaceTransportFailure,
  WorkspacePreDispatchTransportError,
  WorkspaceTransportError,
} from "./transport-failure.js";

export interface SyncRetryIntent {
  backend: string;
  // Container process whose post-command changes are pending. Durable
  // retries must not report success against an empty replacement.
  runtimeId?: string;
  attempt: number;
  notBefore: number;
}

/**
 * Durable storage boundary for pending post-command pulls.
 *
 * The host owns persistence and wake-up because the workspace library
 * cannot own a Durable Object alarm. Each backend has at most one intent.
 */
export interface SyncRetryScheduler {
  get(backend: string): Promise<SyncRetryIntent | undefined>;
  schedule(intent: SyncRetryIntent): Promise<void>;
  clear(backend: string): Promise<void>;
}

export interface SyncRetryOptions {
  initialDelayMs?: number;
  maxDelayMs?: number;
  maxAttempts?: number;
}

export type WorkspaceRetryPendingSyncResult =
  | { status: "idle"; backend: string }
  | { status: "complete"; backend: string; applied: number; skipped: ApplyResult["skipped"] }
  | {
      status: "pending";
      backend: string;
      runtimeId?: string;
      attempt: number;
      notBefore: number;
      error: string;
    }
  | {
      status: "exhausted";
      backend: string;
      runtimeId?: string;
      attempt: number;
      error: string;
    }
  | { status: "lost"; backend: string; runtimeId: string; error: string };

const DEFAULT_RETRY_INITIAL_DELAY_MS = 1_000;
const DEFAULT_RETRY_MAX_DELAY_MS = 60_000;
const DEFAULT_RETRY_MAX_ATTEMPTS = 5;

// When a backend RPC fails with a transport error, how much replay
// the operation tolerates. "always" suits idempotent calls; a
// "pre-dispatch" operation is replayed only when the failure proves
// no frame reached the peer.
type BackendRetryPolicy = "always" | "pre-dispatch";

/** What one completed pull left behind on its backend. */
export interface WorkspacePulled {
  backend: string;
  runtimeId: string | undefined;
  unsavedFiles: UnsavedFiles | undefined;
  /** Pulled whole, but missing from the backend's own disk. */
  unplacedFiles: UnplacedFiles | undefined;
}

/** One step of filling a backend that held none of the files. */
export interface WorkspaceRestore {
  backend: string;
  phase: "started" | "progress" | "finished" | "failed" | "stalled";
  doneBytes: number;
  totalBytes: number;
  elapsedMs: number;
}

interface WorkspaceRestoreState {
  doneBytes: number;
  totalBytes: number;
}

/** The slowest a sync may average before it is given up. */
const slowestBytesPerSecond = 512 * 1024;
const transferMs = (bytes: number) => (bytes / slowestBytesPerSecond) * 1000;

/**
 * The most one push or pull may take: 10 minutes, and 1s for each 512 KiB of it,
 * or longer where the wait for its apply ends later (see `applyLimitMs`).
 */
function syncLimitMs(totalBytes: number): number {
  return 600_000 + transferMs(totalBytes);
}

/**
 * How long a backend may be silent while it applies a full push: 5 minutes,
 * 1s for each 512 KiB and 20ms for each entry.
 */
function applyLimitMs(stallMs: number, applying: { bytes: number; entries: number }): number {
  return Math.max(stallMs, 300_000) + transferMs(applying.bytes) + applying.entries * 20;
}

/** A sync that stopped moving, or outlasted what its size allows. */
export class WorkspaceRestoreStalledError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkspaceRestoreStalledError";
  }
}

export interface WorkspaceOptions {
  /** Required for protocol work; filesystem-only Workspaces need no answer owner. */
  answerWithin?: AnswerWithin;
  // Local store backing this Workspace. In a Durable Object, pass
  // `ctx.storage`; in tests, pass a SQLiteTestStorage from
  // @cloudflare/dofs/testing. The constructor opens a
  // Database against it and runs initializeSchema (idempotent).
  storage: DurableObjectStorageLike;

  // Registered execution backends. The first is the default;
  // callers can select another by stable id.
  // Omit to construct a filesystem-only Workspace whose runtime
  // reports that no execution backend is configured.
  backends?: WorkspaceRegisteredBackend[];

  // Clock used for mtime / last_seen on local FS writes. Defaults
  // to Date.now. Override for deterministic tests.
  now?: () => number;

  // Identifier for this workspace / session. Forwarded to mount
  // factories via MountContext.sessionId. Optional; defaults to "".
  sessionId?: string;

  // Mounts to register against the workspace. Keys are absolute
  // mount roots (no trailing slash, no nesting). Values are either
  // bare Mount objects or factories that take a MountContext and
  // return one. Factories are called once at construction.
  mounts?: Record<string, MountValue>;

  // Observer that receives one span per workspace operation: a
  // `workspace.connect` per backend connect attempt,
  // `workspace.sync.push` / `workspace.sync.pull` per sync call,
  // command runtime spans per exec, and `workspace.fs.<op>` per
  // filesystem call routed through the stub. The default is a
  // no-op so the package has no observability cost when callers
  // do not opt in. See `./observe.ts` for the contract and the
  // adapter subpaths for the Cloudflare runtime and OpenTelemetry.
  observer?: WorkspaceObserver;

  // Optional durable retry boundary for failed post-command pulls.
  // The host persists one intent per backend and wakes the Durable
  // Object at intent.notBefore to call retryPendingSync(backend).
  retryScheduler?: SyncRetryScheduler;
  retry?: SyncRetryOptions;

  /**
   * Told after every completed pull, whoever asked for it, what the backend
   * could not include. `undefined` means it reported nothing left out. A throw
   * fails the pull.
   */
  onPulled?: (pull: WorkspacePulled) => void;

  /**
   * Told as a full push fills a backend that holds none of the files. A restore
   * that moves nothing for `restoreStallMs` is abandoned as `stalled` and fails
   * with {@link WorkspaceRestoreStalledError}. It must not throw.
   */
  onRestore?: (restore: WorkspaceRestore) => void;
  restoreStallMs?: number;
  /**
   * Which backends are ours to fill and to give up on. Another, such as a
   * member's own machine, is synced with no restore and no limit, and a pull
   * takes its version over a write not yet pushed to it. Default: all.
   */
  restorable?: (backend: string) => boolean;

  // Optional git client factory. Omit it to keep the default
  // Workspace graph free of isomorphic-git; pass createGitClient()
  // from @cloudflare/computer/git when the caller needs
  // workspace.git or the worker backend's built-in git command.
  git?: WorkspaceGitFactory;

  // Default identity used by commit-producing git subcommands
  // when neither the call site nor the relevant `GIT_AUTHOR_*` /
  // `GIT_COMMITTER_*` env vars supply one. Threaded through to
  // the configured git factory on first access to `workspace.git`.
  defaultGitIdentity?: GitIdentity;

  // Optional assets publisher used by WorkspaceStub and the worker
  // backend's `assets publish` shell command. Pass an AssetsClient
  // directly, or a factory when the publisher needs the Workspace
  // instance itself (for example, createAssets({ ws, ... })).
  assets?: AssetsClient | ((ws: Workspace) => AssetsClient);

  // Optional Cloudflare Artifacts binding. When configured,
  // `workspace.artifacts` is a session-scoped Artifacts client.
  // The session id defaults to WorkspaceOptions.sessionId; pass
  // `artifacts.sessionId` to override it. When omitted, accessing
  // the client is still possible but every operation fails with a
  // clear configuration error.
  artifacts?: {
    binding: Artifacts;
    sessionId?: string;
  };

  // Add Think's string-oriented WorkspaceLike filesystem methods
  // directly to the Workspace instance. This is off by default so
  // the primary Workspace API stays on the `workspace.fs` facade;
  // enable it when assigning a Workspace to `Think.workspace`.
  useThink?: boolean;
}

export interface ThinkFileInfo {
  path: string;
  name: string;
  type: "file" | "directory";
  mimeType: string;
  size: number;
  createdAt: number;
  updatedAt: number;
}

export interface ThinkWorkspaceCompatibility {
  readFile(path: string): Promise<string | null>;
  readFileBytes(path: string): Promise<Uint8Array | null>;
  writeFile(path: string, content: string): Promise<void>;
  readDir(dir: string, opts?: { limit?: number; offset?: number }): Promise<ThinkFileInfo[]>;
  rm(path: string, opts?: { recursive?: boolean; force?: boolean }): Promise<void>;
  glob(pattern: string): Promise<ThinkFileInfo[]>;
  mkdir(path: string, opts?: { recursive?: boolean }): Promise<void>;
  stat(path: string): Promise<ThinkFileInfo | null>;
}

export type ThinkWorkspaceFilesystem = Pick<
  WorkspaceFilesystem,
  "find" | "mkdir" | "readFile" | "readdir" | "rm" | "stat" | "writeFile"
>;

export type WorkspaceGitFactory = GitClientFactory;

const GIT_NOT_CONFIGURED_MESSAGE = "use bash for git";

const DISABLED_GIT_CLIENT = new Proxy(
  {},
  {
    get(_target, property) {
      if (property === "then") return undefined;
      return () => Promise.reject(new Error(GIT_NOT_CONFIGURED_MESSAGE));
    },
  },
) as GitClient;

export class Workspace {
  readonly #db: Database;
  readonly #fs: WorkspaceFilesystem;
  /**
   * Lazily-constructed dofs provider. Built on first `provider()`
   * call; cached so repeated callers share the same instance.
   */
  #provider: SQLiteWorkspaceProvider | undefined;
  readonly #backends: WorkspaceBackend[];
  readonly #backendsById: Map<string, WorkspaceBackend>;
  readonly #moduleBackendsById: Map<string, WorkspaceModuleBackend>;
  readonly #registeredBackendIds: Set<string>;
  readonly #callableBackendIds: Set<string>;
  readonly #defaultBackendId: string | undefined;
  readonly #observer: WorkspaceObserver;
  readonly #onPulled: WorkspaceOptions["onPulled"];
  readonly #onRestore: WorkspaceOptions["onRestore"];
  readonly #answerGuest: GuestAnswer;
  readonly #restoreStallMs: number;
  readonly #restorable: (backend: string) => boolean;
  readonly #applyingUntil = new Map<string, number>();
  readonly #restores = new Map<string, WorkspaceRestoreState>();
  readonly #restoreWaiters = new Map<string, Set<() => void>>();
  readonly #syncProgressedAt = new Map<string, number>();
  readonly #now: () => number;
  readonly #retryScheduler: SyncRetryScheduler | undefined;
  readonly #retryInitialDelayMs: number;
  readonly #retryMaxDelayMs: number;
  readonly #retryMaxAttempts: number;
  readonly #sessionId: string;
  readonly #gitFactory: WorkspaceGitFactory | undefined;
  readonly #defaultGitIdentity: GitIdentity | undefined;
  readonly #useThink: boolean;
  readonly #assets: AssetsClient | undefined;
  readonly #artifacts: ArtifactClient;
  // Lazily-constructed git client, cached so the dynamic
  // imports of isomorphic-git / diff land once per Workspace.
  #git: GitClient | undefined;
  readonly #mounts: Map<string, Mount>;
  readonly #mountIndex: MountIndex;
  // Per-backend handle cache. Filled lazily on first use of each
  // backend; a closed transport drops just that backend's entry,
  // leaving the others warm.
  readonly #handles = new Map<string, BackendHandle>();
  // In-flight connect promises keyed by backend id, so concurrent
  // callers for the same backend share one connect pass.
  readonly #connecting = new Map<string, Promise<BackendHandle>>();
  // A transport-failed handle must finish closing before connect()
  // runs again. This prevents a concurrent caller from reaching a
  // backend's own cache while it still points at the stale handle.
  readonly #disconnecting = new Map<string, Promise<void>>();
  // Per-backend CommandExecutor facades. Constructed alongside each
  // handle; reused for the life of the handle.
  readonly #shells = new Map<string, CommandExecutor>();
  // Cached command adapters presenting a CommandExecutor as the
  // unified backend handle. Cleared alongside #shells so an adapter
  // never outlives the shell it wraps.
  readonly #commandHandles = new Map<string, WorkspaceModuleBackendHandle>();
  // Last known container runtime for recent backend/execution ids.
  // Returned handles carry their own id; the bounded LRU supports
  // direct by-id lifecycle calls without growing for the DO lifetime.
  readonly #executionRuntimes: ExecutionRuntimeTracker;
  readonly #moduleHandles = new Map<string, WorkspaceModuleBackendHandle>();
  readonly #connectingModuleHandles = new Map<string, Promise<WorkspaceModuleBackendHandle>>();
  #connectionGeneration = 0;
  #connectionWait = new AbortController();
  #runtime: WorkspaceRuntime | undefined;
  #readyPromise: Promise<void> | undefined;
  // Per-backend FIFOs that serialize mutating entry points (push,
  // pull, and the shell exec bracket which goes through them) for
  // that backend. A push to backend A does not block exec on
  // backend B. Reads bypass the queue entirely — they hit the
  // local store directly through Workspace.fs. Each value is a
  // single tail-promise; each caller chains its work onto the tail
  // and updates it. See docs/02 "Concurrent mutators".
  readonly #mutationTails = new Map<string, Promise<unknown>>();

  declare readonly readFile?: ThinkWorkspaceCompatibility["readFile"];
  declare readonly readFileBytes?: ThinkWorkspaceCompatibility["readFileBytes"];
  declare readonly writeFile?: ThinkWorkspaceCompatibility["writeFile"];
  declare readonly readDir?: ThinkWorkspaceCompatibility["readDir"];
  declare readonly rm?: ThinkWorkspaceCompatibility["rm"];
  declare readonly glob?: ThinkWorkspaceCompatibility["glob"];
  declare readonly mkdir?: ThinkWorkspaceCompatibility["mkdir"];
  declare readonly stat?: ThinkWorkspaceCompatibility["stat"];

  constructor(options: WorkspaceOptions) {
    this.#answerGuest = guestAnswers(options.answerWithin);
    this.#now = options.now ?? Date.now;
    this.#retryScheduler = options.retryScheduler;
    this.#retryInitialDelayMs = positiveRetryOption(
      options.retry?.initialDelayMs,
      DEFAULT_RETRY_INITIAL_DELAY_MS,
      "initialDelayMs",
    );
    this.#retryMaxDelayMs = positiveRetryOption(
      options.retry?.maxDelayMs,
      DEFAULT_RETRY_MAX_DELAY_MS,
      "maxDelayMs",
    );
    this.#retryMaxAttempts = positiveRetryOption(
      options.retry?.maxAttempts,
      DEFAULT_RETRY_MAX_ATTEMPTS,
      "maxAttempts",
    );
    this.#sessionId = options.sessionId ?? "";
    this.#gitFactory = options.git;
    this.#defaultGitIdentity = options.defaultGitIdentity;
    this.#useThink = options.useThink ?? false;
    this.#artifacts = options.artifacts
      ? createArtifact(
          options.artifacts.binding,
          options.artifacts.sessionId ?? options.sessionId ?? "",
        )
      : createDisabledArtifactsClient();
    this.#db = new Database(options.storage);
    initializeSchema(this.#db, this.#now);
    this.#executionRuntimes = new ExecutionRuntimeTracker(
      1_024,
      new SqlExecutionRuntimeStore(this.#db),
    );
    this.#fs = new WorkspaceFilesystem(this.#db, { now: this.#now });
    const registered = (options.backends ?? []).slice();
    this.#backends = registered.filter(
      (backend): backend is WorkspaceBackend => !isModuleBackend(backend),
    );
    this.#backendsById = new Map(this.#backends.map((backend) => [backend.id, backend]));
    this.#moduleBackendsById = new Map(
      registered.filter(isModuleBackend).map((backend) => [backend.id, backend]),
    );
    this.#registeredBackendIds = new Set();
    this.#callableBackendIds = new Set(
      registered.filter((backend) => backend.callable === true).map((backend) => backend.id),
    );
    for (const backend of registered) {
      if (this.#registeredBackendIds.has(backend.id)) {
        throw new Error(
          `Workspace: duplicate backend id ${JSON.stringify(backend.id)}. ` +
            "Pass an explicit `id` on each backend's constructor options to " +
            "distinguish them.",
        );
      }
      this.#registeredBackendIds.add(backend.id);
    }
    this.#defaultBackendId = registered[0]?.id;
    this.#observer = options.observer ?? noopObserver;
    this.#onPulled = options.onPulled;
    this.#onRestore = options.onRestore;
    this.#restoreStallMs = options.restoreStallMs ?? 120_000;
    this.#restorable = options.restorable ?? (() => true);
    this.#mounts = buildMountRegistry(options.mounts, {
      sessionId: options.sessionId,
      vfs: () => this.provider(),
    });
    this.#mountIndex = new MountIndex({
      db: this.#db,
      fs: this.#fs,
      mounts: this.#mounts,
    });
    this.#assets = typeof options.assets === "function" ? options.assets(this) : options.assets;
    if (this.#useThink) {
      const think = createThinkCompatibility(this.fs);
      Object.assign(this, think);
    }
  }

  // Force every registered mount to materialize. Idempotent; safe to
  // call from multiple places (ready(), tests, future fs/shell
  // entry points). Concurrent callers share one materialize() pass
  // per mount.
  ensureMountsIndexed(): Promise<void> {
    return this.#mountIndex.ensureIndexed();
  }

  // Resolved mount registry, keyed by absolute mount root. Returned
  // as a defensive copy so callers can't mutate the internal map.
  mounts(): Map<string, Mount> {
    return new Map(this.#mounts);
  }

  // Local store. Exposed for tests / diagnostics and for the
  // sync helpers that take a Database directly.
  get db(): Database {
    return this.#db;
  }

  // Observer used to wrap workspace operations in spans. Exposed for the
  // stub and shell facades, which need to wrap their own entry points in
  // spans named after the boundary the caller crossed. Defaults to a
  // no-op when the constructor did not receive one.
  get observer(): WorkspaceObserver {
    return this.#observer;
  }

  // Filesystem facade — the documented Workspace.fs surface from
  // docs/04. Available immediately; doesn't need ready() because
  // reads and writes hit the local store, not the wire.
  //
  // Read-only mount enforcement lives at the data layer in
  // @cloudflare/dofs: writeFile / mkdir / rm consult the registered
  // mount roots and reject EROFS without needing a workspace-side
  // wrapper. The same check fires on the apply path used by
  // pullOnce, so container-side writes under a read-only mount are
  // also rejected (and surfaced via Workspace.pull's skipped[]).
  get fs(): WorkspaceFilesystem {
    return this.#fs;
  }

  get useThink(): boolean {
    return this.#useThink;
  }

  // Identifier for this workspace / session, as passed to the
  // constructor. Empty string when the caller did not supply one.
  // Forwarded to mount factories and used by the assets module to
  // tag shared objects with their originating session.
  get sessionId(): string {
    return this.#sessionId;
  }

  // Optional assets publisher. Exposed through WorkspaceStub so
  // the worker backend's shell can run `assets publish` without
  // receiving R2 bindings or signing secrets in the Dynamic Worker.
  get assets(): AssetsClient | undefined {
    return this.#assets;
  }

  // Git facade. Opt-in so the default Workspace graph does not
  // carry isomorphic-git. When configured, it does not require a
  // backend — every supported subcommand reads and writes through
  // the local SQLite-backed VFS. The configured factory decides
  // how the heavy git implementation is loaded.
  //
  // Memoised on a private field so repeated callers share the
  // pack/index cache and resolved modules from the configured
  // implementation.
  get git(): GitClient {
    if (!this.#gitFactory) {
      throw new Error(GIT_NOT_CONFIGURED_MESSAGE);
    }
    if (!this.#git) {
      this.#git = this.#gitFactory({
        ws: this,
        defaultIdentity: this.#defaultGitIdentity,
      });
    }
    return this.#git;
  }

  get artifacts(): ArtifactClient {
    return this.#artifacts;
  }

  get runtime(): WorkspaceRuntime {
    if (!this.#runtime) {
      this.#runtime = new WorkspaceRuntime({
        callableBackendIds: this.#callableBackendIds,
        backendHandle: (id) => this.#backendHandleFor(id),
        resolveBackendId: (id) => this.#resolveBackendId(id) ?? "",
      });
    }
    return this.#runtime;
  }

  /**
   * Underlying dofs `SQLiteWorkspaceProvider` over the local store.
   *
   * This is the `@platformatic/vfs`-shaped provider — a node:fs
   * surface with full symlink support. Callers that want a
   * `VirtualFileSystem` (e.g. to hand to isomorphic-git) wrap it
   * themselves to keep `@platformatic/vfs` out of this package's
   * dependency tree:
   *
   * ```ts
   * import { create, VirtualProvider } from "@platformatic/vfs";
   * import type { SQLiteWorkspaceProvider } from "@cloudflare/dofs";
   *
   * class Glue extends VirtualProvider {
   *   constructor(private inner: SQLiteWorkspaceProvider) { super(); }
   *   override get readonly()         { return this.inner.readonly; }
   *   override get supportsSymlinks() { return this.inner.supportsSymlinks; }
   *   override get supportsWatch()    { return this.inner.supportsWatch; }
   * }
   * // Forward every node:fs method to `inner` via a
   * // `for (const name of [...]) Object.defineProperty(...)` loop.
   * const vfs = create(new Glue(workspace.provider()));
   * ```
   *
   * Available immediately; doesn't need `ready()` because the
   * provider only reads/writes the local store, not the wire.
   */
  provider(): SQLiteWorkspaceProvider {
    if (!this.#provider) {
      this.#provider = new SQLiteWorkspaceProvider(this.#db, { now: this.#now });
    }
    return this.#provider;
  }

  // ensureMountsIndexed() is the only thing ready() does today;
  // backends connect lazily on first use. The promise is still
  // cached so concurrent ready() calls share one index pass; a
  // failed pass is uncached so the next call retries.
  //
  // Pass an explicit backend id to pre-warm one. Pass
  // `{ all: true }` to dial every backend in parallel — useful
  // from an agent's `onStart` hook.
  ready(options?: string | { all?: boolean }): Promise<void> {
    if (this.#readyPromise === undefined) {
      const pass = this.#mountIndex.ensureIndexed();
      this.#readyPromise = pass;
      pass.catch(() => {
        // A failed mount-index pass must not poison this
        // Workspace forever. The next ready() should re-enter
        // ensureIndexed() and try again.
        if (this.#readyPromise === pass) this.#readyPromise = undefined;
      });
    }
    const indexPromise = this.#readyPromise;
    if (options === undefined) return indexPromise;
    if (typeof options === "string") {
      const id = this.#resolveBackendId(options);
      return (async () => {
        await indexPromise;
        if (!id) return;
        if (this.#moduleBackendsById.has(id)) await this.#moduleHandleFor(id);
        else await this.#handleFor(id);
      })();
    }
    if (options.all) {
      return (async () => {
        await indexPromise;
        await Promise.all([
          ...this.#backends.map((backend) => this.#handleFor(backend.id)),
          ...[...this.#moduleBackendsById.keys()].map((id) => this.#moduleHandleFor(id)),
        ]);
      })();
    }
    return indexPromise;
  }

  // Wrap this workspace in a WorkspaceStub so it can be handed
  // across the Workers-RPC boundary (e.g. returned from a DO RPC
  // method). The stub is a lazy RpcTarget — it doesn't own any
  // resources itself; it just delegates back to this workspace.
  stub(): WorkspaceStub {
    return new WorkspaceStub(this);
  }

  /** A protocol answer, not the host's assertion that its VM is running. */
  async check(id: string, options: { signal?: AbortSignal } = {}): Promise<void> {
    const signal = options.signal === undefined
      ? this.#connectionWait.signal
      : AbortSignal.any([options.signal, this.#connectionWait.signal]);
    await this.#runWithReconnect(id, "check", async (handle) => {
      await this.#answerGuest(
        () => handle.rpc.sync.watermarks(),
        signal,
      );
    }, "always", signal);
  }

  // Sync the local store with a configured backend.
  //
  // push() ships everything the host has written since the last
  // push to that backend; pull() applies everything the backend
  // has produced since the last pull. Both are explicit — the
  // package doesn't run a background loop. CommandExecutor.exec
  // brackets each call automatically against the backend it
  // selects; reach for push() / pull() directly only when an
  // FS-only flow needs the bracket without an exec.
  //
  // `id` selects which backend to push to / pull from. Omitting
  // it picks the default (the first backend in the list).
  //
  // push() returns the number of entries shipped to the backend.
  // pull() returns the dofs ApplyResult { applied, skipped } —
  // `applied` is the number of entries written into the local
  // store, `skipped` surfaces remote-side writes the apply path
  // rejected because they targeted a read-only mount root.
  //
  // Both methods emit a `workspace.sync.push` / `workspace.sync.pull`
  // span on the configured observer, tagged with the resolved
  // backend id and the entry count.
  push(id?: string, options: { signal?: AbortSignal } = {}): Promise<number> {
    options.signal?.throwIfAborted();
    return this.#serialize(id, (resolvedId) =>
      withSpan(
        this.#observer,
        "workspace.sync.push",
        { "workspace.sync.backend": resolvedId },
        async () => {
          if (resolvedId === undefined || this.#moduleBackendsById.has(resolvedId)) return 0;
          return this.#runWithReconnect(resolvedId, "push", async (handle) => {
            // A backend that reuses the host store as its sole
            // source of truth has nothing to ship and no remote to
            // ship to. Short-circuit so the shell exec bracket can
            // keep calling push() unconditionally without paying
            // for it.
            if (handle.sync === "none") return 0;
            return this.#watchSync(resolvedId, handle, options.signal, (watched) =>
              pushOnce(this.#db, handle.rpc.sync, resolvedId, watched));
          }, "always", options.signal);
        },
        (span, outcome) => {
          if (outcome.ok) span.setAttribute("workspace.sync.pushed", outcome.value);
        },
      ),
      options.signal,
    );
  }

  /** How far the restore of backend `id` is; null when none runs. */
  restoring(id: string): Readonly<{ doneBytes: number; totalBytes: number }> | null {
    const restore = this.#restores.get(id);
    return restore === undefined ? null : { ...restore };
  }

  /**
   * Resolves once a restore of `id` runs, at once when one already does. A
   * caller that only wants the saved files races its sync against this: a
   * backend being filled from them holds nothing newer. `waited` ends the
   * caller's interest, after which the promise never settles.
   */
  whenRestoring(id: string, waited: AbortSignal): Promise<void> {
    if (this.#restores.has(id)) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const waiters = this.#restoreWaiters.get(id) ?? new Set<() => void>();
      this.#restoreWaiters.set(id, waiters.add(resolve));
      waited.addEventListener("abort", () => waiters.delete(resolve), {
        once: true,
      });
    });
  }

  /**
   * When a sync with `id` last moved anything; 0 if none has. While the backend
   * applies what it was given, and within the time that may take, it is now.
   */
  syncProgressedAt(id: string): number {
    const now = this.#now();
    return (this.#applyingUntil.get(id) ?? 0) > now ? now : (this.#syncProgressedAt.get(id) ?? 0);
  }

  #storeSize(): { bytes: number; entries: number } {
    return this.#db.one<{ bytes: number; entries: number }>(
      "SELECT COALESCE(SUM(size), 0) AS bytes, COUNT(*) AS entries FROM vfs_nodes",
    ) ?? { bytes: 0, entries: 0 };
  }

  /** Resolves once every sync already asked of `id` has ended. */
  settled(id: string): Promise<void> {
    return Promise.resolve(this.#mutationTails.get(id)).then(() => undefined);
  }

  // Run one push or pull, recording what it moves. It ends after the stall
  // time without moving, and on a restorable backend it may also take no longer
  // than its size allows (see `syncLimitMs`). Either ends the call and drops
  // the connection, so the next one reconciles with what the backend really
  // holds and sends only what it lacks.
  async #watchSync<T>(
    id: string,
    handle: BackendHandle,
    signal: AbortSignal | undefined,
    run: (watched: { signal?: AbortSignal; onProgress?: OnSyncProgress }) => Promise<T>,
  ): Promise<T> {
    signal = signal === undefined
      ? this.#connectionWait.signal
      : AbortSignal.any([signal, this.#connectionWait.signal]);
    const restorable = this.#restorable(id);
    const stall = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let restore: WorkspaceRestoreState | undefined;
    let finished = false;
    const startedAt = this.#now();
    let ceiling: ReturnType<typeof setTimeout> | undefined;
    let ceilingAt = 0;
    let promisedUntil = 0;
    // Re-armed as the size becomes known. It never ends the wait already
    // promised to an applying backend, which also counts its entries.
    const limit = (totalBytes: number) => {
      const at = Math.max(startedAt + syncLimitMs(totalBytes), promisedUntil);
      if (at === ceilingAt) return;
      ceilingAt = at;
      clearTimeout(ceiling);
      const allowed = at - startedAt;
      ceiling = setTimeout(() => {
        stall.abort(new WorkspaceRestoreStalledError(
          `syncing files with the Computer took longer than ${String(Math.round(allowed / 60_000))} minutes`,
        ));
      }, Math.max(0, at - this.#now()));
    };
    if (restorable) limit(0);
    let quiet = this.#restoreStallMs;
    // A member's own machine is only dropped for going quiet.
    const watch = () => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        stall.abort(new WorkspaceRestoreStalledError(
          `${restore === undefined ? "syncing files with" : "restoring files to"} the Computer made no progress for ${String(Math.round(quiet / 1000))}s`,
        ));
      }, quiet);
    };
    const report = (phase: WorkspaceRestore["phase"]) => {
      if (restore === undefined) return;
      this.#onRestore?.({
        backend: id,
        phase,
        doneBytes: restore.doneBytes,
        totalBytes: restore.totalBytes,
        elapsedMs: this.#now() - startedAt,
      });
    };
    const end = (phase: "finished" | "failed" | "stalled") => {
      clearTimeout(timer);
      this.#applyingUntil.delete(id);
      if (restore === undefined) return;
      if (this.#restores.get(id) === restore) this.#restores.delete(id);
      report(phase);
      restore = undefined;
    };
    const onProgress: OnSyncProgress = (progress) => {
      if (finished || signal?.aborted || stall.signal.aborted) return;
      this.#syncProgressedAt.set(id, this.#now());
      // A silent step is sized by what was sent, or by all we hold while the
      // backend walks its folder, as a member's machine and an on-box VM do.
      const scanning = progress.scanning === true;
      const applying = scanning ? this.#storeSize() : progress.applying;
      quiet = applying === undefined
        ? this.#restoreStallMs
        : applyLimitMs(this.#restoreStallMs, applying);
      // A hosted backend's walk is waited for but is not progress: a save of a
      // frozen one still ends in its own time.
      if (applying === undefined || (scanning && restorable)) this.#applyingUntil.delete(id);
      else this.#applyingUntil.set(id, this.#now() + quiet);
      if (applying !== undefined) promisedUntil = this.#now() + quiet;
      watch();
      if (restorable) limit(progress.totalBytes);
      if (!restorable || !progress.full) return;
      const begins = restore === undefined;
      if (restore === undefined) {
        if (progress.complete === true) return;
        restore = { doneBytes: 0, totalBytes: 0 };
        this.#restores.set(id, restore);
      }
      restore.doneBytes = progress.doneBytes;
      restore.totalBytes = progress.totalBytes;
      if (progress.complete === true) return end("finished");
      report(begins ? "started" : "progress");
      if (begins) {
        for (const begun of this.#restoreWaiters.get(id) ?? []) begun();
        this.#restoreWaiters.delete(id);
      }
    };
    try {
      watch();
      const watched = signal === undefined
        ? stall.signal
        : AbortSignal.any([signal, stall.signal]);
      return await waitForSync(run({ signal: watched, onProgress }), watched);
    } catch (cause) {
      if (stall.signal.aborted) {
        end("stalled");
        await this.#invalidateHandle(id, handle);
      } else end("failed");
      throw cause;
    } finally {
      finished = true;
      clearTimeout(timer);
      clearTimeout(ceiling);
      this.#applyingUntil.delete(id);
    }
  }

  /** Hold guest filesystem mutations until teardown or a refused checkpoint releases the capability. */
  async blockWrites(id: string, signal: AbortSignal): Promise<WorkspaceWriteBarrier> {
    signal.throwIfAborted();
    const handle = await this.#handleFor(id, signal);
    signal.throwIfAborted();
    if (handle.sync === "none") throw new Error("This Computer cannot pause file writes safely");
    const disconnect = () => {
      void handle.close?.().catch((cause) => {
        console.error("Could not close the timed-out Computer save connection", cause);
      });
    };
    signal.addEventListener("abort", disconnect, { once: true });
    let barrier: RpcStub<Disposable> | undefined;
    try {
      const snapshot = await this.#answerGuest(
        () => handle.rpc.sync.fetchChanges({ holdWrites: true }),
        signal,
        undefined,
        (late) => {
          late.writeBarrier?.[Symbol.dispose]();
          void late.stream.cancel().catch(() => undefined);
        },
      );
      barrier = snapshot.writeBarrier;
      await this.#answerGuest(() => snapshot.stream.cancel(), signal);
      if (barrier === undefined)
        throw new Error("This Computer did not confirm that file writes are paused; Restart was refused");
      signal.throwIfAborted();
      const held = barrier;
      let valid = true;
      const invalidate = () => { valid = false; };
      held.onRpcBroken(invalidate);
      void handle.closed?.then(invalidate, invalidate);
      return {
        assertHeld() {
          signal.throwIfAborted();
          if (!valid) throw new Error("The Computer connection closed before Restart could protect its saved files");
        },
        [Symbol.dispose]() {
        valid = false;
        signal.removeEventListener("abort", disconnect);
        held[Symbol.dispose]();
      } };
    } catch (cause) {
      signal.removeEventListener("abort", disconnect);
      barrier?.[Symbol.dispose]();
      throw cause;
    }
  }

  /** A teardown checkpoint requests confirmation that open-file buffers were flushed. */
  pull(id?: string, options: { flushOpenFiles?: true; signal?: AbortSignal } = {}): Promise<ApplyResult> {
    return this.#serialize(id, (resolvedId) => this.#pullResolved(resolvedId, undefined, options), options.signal);
  }

  /**
   * Run a host-scheduled pending pull from its persisted cursor.
   *
   * The call shares the backend's mutation FIFO with push, pull, and
   * command brackets. A successful pull clears the host's durable
   * intent. A failed pull advances bounded exponential backoff; the
   * last failed attempt remains stored and is reported as exhausted.
   */
  retryPendingSync(id?: string): Promise<WorkspaceRetryPendingSyncResult> {
    return this.#serialize(id, async (resolvedId) => {
      if (resolvedId === undefined) {
        throw new Error("Workspace has no backend configured for pending sync retry");
      }
      const scheduler = this.#retryScheduler;
      if (scheduler === undefined) {
        throw new Error("Workspace has no retryScheduler configured");
      }
      const intent = await scheduler.get(resolvedId);
      if (intent === undefined) return { status: "idle", backend: resolvedId };
      if (intent.attempt > this.#retryMaxAttempts) {
        return {
          status: "exhausted",
          backend: resolvedId,
          ...(intent.runtimeId === undefined ? {} : { runtimeId: intent.runtimeId }),
          attempt: intent.attempt,
          error: "pending sync retry attempts exhausted",
        };
      }
      try {
        const result = await this.#pullResolved(resolvedId, intent.runtimeId);
        await scheduler.clear(resolvedId);
        return {
          status: "complete",
          backend: resolvedId,
          applied: result.applied,
          skipped: result.skipped,
        };
      } catch (error) {
        const message = safeErrorMessage(error);
        if (
          intent.runtimeId !== undefined &&
          (error as { code?: unknown } | null)?.code === "EEXEC_LOST"
        ) {
          await scheduler.clear(resolvedId);
          return {
            status: "lost",
            backend: resolvedId,
            runtimeId: intent.runtimeId,
            error: message,
          };
        }
        if (intent.attempt >= this.#retryMaxAttempts) {
          return {
            status: "exhausted",
            backend: resolvedId,
            ...(intent.runtimeId === undefined ? {} : { runtimeId: intent.runtimeId }),
            attempt: intent.attempt,
            error: message,
          };
        }
        const next = this.#retryIntent(resolvedId, intent.attempt + 1, intent.runtimeId);
        await scheduler.schedule(next);
        return { status: "pending", ...next, error: message };
      }
    });
  }

  #pullResolved(resolvedId: string | undefined, expectedRuntimeId?: string, options: { flushOpenFiles?: true; signal?: AbortSignal } = {}): Promise<ApplyResult> {
    return withSpan(
      this.#observer,
      "workspace.sync.pull",
      { "workspace.sync.backend": resolvedId },
      async () => {
        if (resolvedId === undefined || this.#moduleBackendsById.has(resolvedId)) {
          return { applied: 0, skipped: [] };
        }
        return this.#runWithReconnect(resolvedId, "pull", async (handle) => {
          if (expectedRuntimeId !== undefined) {
            assertExecutionRuntime("post-command sync", expectedRuntimeId, handle.runtimeId);
          }
          if (handle.sync === "none") return { applied: 0, skipped: [] };
          const result = await this.#watchSync(resolvedId, handle, options.signal, (watched) =>
            pullOnce(this.#db, handle.rpc.sync, resolvedId, {
              ...options,
              ...watched,
              // A member's own machine wins a file changed on both sides.
              keepUnpushed: this.#restorable(resolvedId),
            }));
          this.#onPulled?.({
            backend: resolvedId,
            runtimeId: handle.runtimeId,
            unsavedFiles: result.unsavedFiles,
            unplacedFiles: result.unplacedFiles,
          });
          return result;
        }, "always", options.signal);
      },
      (span, outcome) => {
        if (!outcome.ok) return;
        span.setAttribute("workspace.sync.applied", outcome.value.applied);
        span.setAttribute("workspace.sync.skipped", outcome.value.skipped.length);
      },
    );
  }

  async #schedulePendingSync(id: string, runtimeId?: string): Promise<void> {
    const scheduler = this.#retryScheduler;
    if (scheduler === undefined) return;
    await this.#serialize(id, async (resolvedId) => {
      if (resolvedId === undefined) return;
      const existing = await scheduler.get(resolvedId);
      if (existing !== undefined && (runtimeId === undefined || existing.runtimeId === runtimeId)) {
        return;
      }
      await scheduler.schedule(this.#retryIntent(resolvedId, 1, runtimeId));
    });
  }

  #retryIntent(backend: string, attempt: number, runtimeId?: string): SyncRetryIntent {
    const delay = Math.min(
      this.#retryMaxDelayMs,
      this.#retryInitialDelayMs * 2 ** Math.max(0, attempt - 1),
    );
    return {
      backend,
      ...(runtimeId === undefined ? {} : { runtimeId }),
      attempt,
      notBefore: this.#now() + delay,
    };
  }

  // Drop and close a cached handle after a transport failure.
  // Matches by identity so a late error from an old operation cannot
  // tear down a replacement that another caller already installed.
  // Cache deletion is synchronous; close() is awaited before retrying
  // so backends with their own handle cache cannot return the same
  // broken session from connect().
  async #invalidateHandle(id: string, handle: BackendHandle): Promise<boolean> {
    if (this.#handles.get(id) !== handle) return false;
    this.#handles.delete(id);
    this.#shells.delete(id);
    this.#commandHandles.delete(id);
    const closing = this.#answerGuest(() => handle.close()).catch(() => undefined);
    this.#disconnecting.set(id, closing);
    try {
      await closing;
    } finally {
      if (this.#disconnecting.get(id) === closing) this.#disconnecting.delete(id);
    }
    return true;
  }

  // Run a backend operation with one reconnect retry. Handle
  // acquisition is inside the loop so a readiness failure and an RPC
  // failure follow the same bounded policy. The default "always"
  // policy assumes an idempotent operation: pushOnce and pullOnce are
  // safe replay boundaries because their durable watermarks advance
  // only after committed work and their apply paths absorb duplicates.
  async #runWithReconnect<T>(
    id: string,
    operation: string,
    op: (handle: BackendHandle) => Promise<T>,
    policy: BackendRetryPolicy = "always",
    signal?: AbortSignal,
  ): Promise<T> {
    signal = signal === undefined
      ? this.#connectionWait.signal
      : AbortSignal.any([signal, this.#connectionWait.signal]);
    let firstError: unknown;
    for (let attempt = 0; attempt < 2; attempt++) {
      let handle: BackendHandle | undefined;
      try {
        signal?.throwIfAborted();
        handle = await this.#handleFor(id, signal);
        signal.throwIfAborted();
        return await waitForSync(op(handle), signal);
      } catch (error) {
        signal?.throwIfAborted();
        if (this.#answerGuest.timedOut(error)) {
          if (handle !== undefined) void this.#invalidateHandle(id, handle);
          // A missing acknowledgement does not prove a command did not run.
          throw error;
        }
        if (!isWorkspaceTransportFailure(error)) {
          if (firstError !== undefined && (error as { code?: unknown })?.code === "EEXEC_LOST") {
            throw Object.assign(
              new Error(
                `${safeErrorMessage(error)} Original transport failure: ${safeErrorMessage(firstError)}`,
                { cause: firstError },
              ),
              { name: "WorkspaceExecutionLostError", code: "EEXEC_LOST" },
            );
          }
          throw error;
        }
        if (handle !== undefined) await this.#invalidateHandle(id, handle);

        // A failed connection is always before dispatch. Once an
        // operation reached a handle, only an "always" policy or a
        // local disposed-stub failure makes replay safe.
        const canRetry =
          handle === undefined ||
          policy === "always" ||
          isWorkspacePreDispatchTransportFailure(error);
        if (!canRetry) {
          throw new WorkspaceTransportError(
            `Workspace backend ${JSON.stringify(id)}: ${operation} transport failed; the command may have started and was not replayed: ${safeErrorMessage(error).slice(0, 240)}`,
            { cause: error },
          );
        }
        if (attempt === 0) {
          firstError = error;
          continue;
        }
        const initial = safeErrorMessage(firstError).slice(0, 160);
        const terminal = safeErrorMessage(error).slice(0, 240);
        throw new WorkspaceTransportError(
          `Workspace backend ${JSON.stringify(id)}: ${operation} failed after 1 reconnect retry: initial=${initial}; last=${terminal}`,
          { cause: error },
        );
      }
    }
    throw new Error("unreachable reconnect state");
  }

  // Per-backend mutation FIFO. Public push() / pull() calls and each
  // command's pre-exec push and post-stream pull route through this;
  // the FIFO is not held for the command's lifetime. Reads bypass it
  // entirely. A push to backend A does not block sync on backend B
  // because each id gets its own tail-promise. The undefined id (filesystem-only
  // path through push/pull) shares one slot.
  //
  // Rejections are not contagious: the catch arm here swallows
  // failures so a failing mutation doesn't poison the rest of
  // the queue — the caller still sees the original rejection
  // through the returned promise.
  #serialize<T>(
    id: string | undefined,
    fn: (resolvedId: string | undefined) => Promise<T>,
    signal?: AbortSignal,
  ): Promise<T> {
    signal = signal === undefined
      ? this.#connectionWait.signal
      : AbortSignal.any([signal, this.#connectionWait.signal]);
    const resolved = this.#resolveBackendId(id);
    const slot = resolved ?? "";
    const tail = this.#mutationTails.get(slot) ?? Promise.resolve();
    const start = () => { signal?.throwIfAborted(); return fn(resolved); };
    const run = tail.then(start, start);
    this.#mutationTails.set(
      slot,
      run.then(
        () => undefined,
        () => undefined,
      ),
    );
    return waitForSync(run, signal);
  }

  // Resolve an exec / push / pull caller's id argument to a
  // concrete backend id. Returns undefined for a filesystem-only
  // workspace; throws on an unknown id. Omitted ids fall through
  // to the first backend in the list (the default).
  #resolveBackendId(id: string | undefined): string | undefined {
    if (this.#registeredBackendIds.size === 0) return undefined;
    const target = id ?? this.#defaultBackendId;
    if (target === undefined) return undefined;
    if (!this.#registeredBackendIds.has(target)) {
      throw new Error(
        `Workspace: no backend with id ${JSON.stringify(target)}. ` +
          `Configured backends: ${[...this.#registeredBackendIds].map((key) => JSON.stringify(key)).join(", ") || "<none>"}.`,
      );
    }
    return target;
  }

  async close(): Promise<void> {
    // Close every cached handle in parallel. Drop caches before
    // awaiting so a subsequent ready() / exec sees an empty slate
    // and rebuilds against fresh handles.
    this.#connectionGeneration += 1;
    this.#connectionWait.abort(new Error("Workspace connection closed."));
    this.#connectionWait = new AbortController();
    const handles = [...this.#handles.values()];
    const moduleHandles = [...this.#moduleHandles.values()];
    this.#handles.clear();
    this.#shells.clear();
    this.#commandHandles.clear();
    this.#connecting.clear();
    const disconnecting = [...this.#disconnecting.values()];
    this.#moduleHandles.clear();
    this.#connectingModuleHandles.clear();
    this.#readyPromise = undefined;
    await Promise.all([
      ...disconnecting,
      ...[...handles, ...moduleHandles].map(async (h) => {
        try {
          await this.#answerGuest(async () => { await h.close?.(); });
        } catch {
          // close() is best-effort; a transport that's already
          // gone shouldn't take the workspace down with it.
        }
      }),
    ]);
  }

  // Unified backend handle used by the runtime. Module backends
  // return their native handle; command backends are presented
  // through the same interface by an adapter over their
  // CommandExecutor, so the runtime has a single execution path.
  async #backendHandleFor(id: string): Promise<WorkspaceModuleBackendHandle> {
    if (this.#moduleBackendsById.has(id)) return this.#moduleHandleFor(id);
    return this.#commandHandleFor(id);
  }

  // Command adapters are cached per backend, but the CommandExecutor
  // they contain resolves the current ShellRPC for every operation.
  // A pre-exec push can replace the connection, so binding the adapter
  // to the handle that existed before that push would dispatch the
  // command on a stale session.
  async #commandHandleFor(id: string): Promise<WorkspaceModuleBackendHandle> {
    const cached = this.#commandHandles.get(id);
    if (cached) return cached;
    const shell = this.#shellFor(id);
    const adapter: WorkspaceModuleBackendHandle = {
      exec: async (input) => {
        const envelope = await shell.exec(input.source, {
          id: input.id,
          cwd: input.cwd,
          timeoutMs: input.timeoutMs,
          env: input.env,
          stdin: input.stdin,
        });
        this.#rememberExecutionRuntime(id, envelope.id, envelope.runtimeId);
        return {
          id: envelope.id,
          runtimeId: envelope.runtimeId,
          events: envelope.events as ReadableStream<WorkspaceRuntimeEvent>,
          sync: envelope.sync,
        };
      },
      getExec: async ({ id: execId, after, runtimeId }) => {
        const resume = after === undefined ? "full" : after;
        const expectedRuntimeId =
          runtimeId ?? this.#executionRuntimes.get(this.#executionRuntimeKey(id, execId));
        const envelope = await shell.get(execId, { resume, runtimeId: expectedRuntimeId });
        this.#rememberExecutionRuntime(id, envelope.id, envelope.runtimeId);
        return {
          id: envelope.id,
          runtimeId: envelope.runtimeId,
          events: envelope.events as ReadableStream<WorkspaceRuntimeEvent>,
          sync: envelope.sync,
        };
      },
      killExec: ({ id: execId, signal, runtimeId }) =>
        this.#runExecutionOperation(
          id,
          "shell.killExec",
          execId,
          runtimeId ?? this.#executionRuntimes.get(this.#executionRuntimeKey(id, execId)),
          (shellRpc) => shellRpc.killExec({ id: execId, signal }),
        ),
      disposeExec: async ({ id: execId, runtimeId }) => {
        const key = this.#executionRuntimeKey(id, execId);
        const expectedRuntimeId = runtimeId ?? this.#executionRuntimes.get(key);
        await this.#runExecutionOperation(
          id,
          "shell.disposeExec",
          execId,
          expectedRuntimeId,
          (shellRpc) => shellRpc.disposeExec({ id: execId }),
        );
        this.#executionRuntimes.delete(key, expectedRuntimeId);
      },
    };
    this.#commandHandles.set(id, adapter);
    return adapter;
  }

  #moduleHandleFor(id: string): Promise<WorkspaceModuleBackendHandle> {
    const cached = this.#moduleHandles.get(id);
    if (cached) return Promise.resolve(cached);
    const inflight = this.#connectingModuleHandles.get(id);
    if (inflight) return inflight;
    const backend = this.#moduleBackendsById.get(id);
    if (!backend) {
      return Promise.reject(
        new Error(`Workspace backend ${JSON.stringify(id)} does not execute modules.`),
      );
    }
    const generation = this.#connectionGeneration;
    let promise!: Promise<WorkspaceModuleBackendHandle>;
    promise = withSpan(
      this.#observer,
      "workspace.connect",
      { "workspace.backend.id": id, "workspace.backend.type": backend.type },
      () =>
        backend.connect({
          db: this.#db,
          fs: this.#fs,
          git: this.#gitFactory ? this.git : DISABLED_GIT_CLIENT,
          artifacts: this.#artifacts,
        }),
    )
      .then(async (handle) => {
        if (generation !== this.#connectionGeneration) {
          await handle.close?.().catch(() => undefined);
          throw new Error(`Workspace closed while backend ${JSON.stringify(id)} was connecting.`);
        }
        this.#moduleHandles.set(id, handle);
        return handle;
      })
      .finally(() => {
        if (this.#connectingModuleHandles.get(id) === promise) {
          this.#connectingModuleHandles.delete(id);
        }
      });
    this.#connectingModuleHandles.set(id, promise);
    return promise;
  }

  // Lazy backend connect. Concurrent callers for the same id
  // share one in-flight promise. The resolved handle is cached
  // until close() or the backend's `closed` promise fires.
  #handleFor(id: string, signal?: AbortSignal): Promise<BackendHandle> {
    signal?.throwIfAborted();
    const cached = this.#handles.get(id);
    if (cached !== undefined) return Promise.resolve(cached);
    const disconnecting = this.#disconnecting.get(id);
    if (disconnecting !== undefined) {
      return waitForSync(disconnecting, signal).then(() => this.#handleFor(id, signal));
    }
    const inflight = this.#connecting.get(id);
    if (inflight !== undefined) return waitForSync(inflight, signal);
    const backend = this.#backendsById.get(id);
    if (backend === undefined) {
      return Promise.reject(new Error(`Workspace: no backend with id ${JSON.stringify(id)}`));
    }
    const generation = this.#connectionGeneration;
    let promise!: Promise<BackendHandle>;
    promise = this.#answerGuest(async (setupSignal) => {
      let handle: BackendHandle | undefined;
      try {
        // The Workspace owns this shared connect; a caller owns only its wait.
        handle = await withSpan(
          this.#observer,
          "workspace.connect",
          { "workspace.backend.id": id, "workspace.backend.type": backend.type },
          () => waitForSync(backend.connect({ db: this.#db, fs: this.#fs,
            git: this.#gitFactory ? this.git : DISABLED_GIT_CLIENT,
            artifacts: this.#artifacts }), setupSignal, (late) => {
              void this.#answerGuest(() => late.close()).catch(() => undefined);
            }),
        );
        if (generation !== this.#connectionGeneration) {
          throw new Error(`Workspace closed while backend ${JSON.stringify(id)} was connecting.`);
        }
        // Reconcile watermarks before publishing the handle. If the
        // remote restarted between our pushes / fetches it has lost
        // state we thought it had; reset the local cursors so the
        // next tick rebaselines.
        //
        // A backend that declares sync: "none" has no remote store
        // to reconcile against; skip the pass entirely.
        if (handle.sync !== "none") {
          await reconcileWatermarks(this.#db, handle.rpc.sync, id, setupSignal);
        }
        if (generation !== this.#connectionGeneration) {
          throw new Error(`Workspace closed while backend ${JSON.stringify(id)} was connecting.`);
        }
        this.#handles.set(id, handle);
        // Watch the transport for mid-session loss. Backends without
        // a `closed` promise (in-process fakes) opt out by omitting
        // it; we only react when it's wired.
        if (handle.closed) {
          handle.closed
            .catch(() => {})
            .then(() => {
              // Only clear if this handle is still the current one
              // for this id. A close() that already ran will have
              // dropped the entry; a subsequent #handleFor may have
              // installed a new one.
              if (this.#handles.get(id) === handle) {
                this.#handles.delete(id);
                this.#shells.delete(id);
                this.#commandHandles.delete(id);
              }
            });
        }
        return handle;
      } catch (error) {
        // A handle that fails setup was never published, but the
        // backend may still cache it internally. Close it so the next
        // connect attempt cannot return the same broken session.
        if (handle !== undefined && this.#handles.get(id) !== handle) {
          await this.#answerGuest(() => handle!.close()).catch(() => undefined);
        }
        throw error;
      }
    }, this.#connectionWait.signal, this.#restoreStallMs).finally(() => {
      // Always drop this in-flight entry so a failed connect can be
      // retried, without deleting a newer connection started after close().
      if (this.#connecting.get(id) === promise) this.#connecting.delete(id);
    });
    this.#connecting.set(id, promise);
    return waitForSync(promise, signal);
  }

  // Per-backend CommandExecutor, constructed on demand. Exec keeps
  // its pre-command push and spawn on one BackendHandle. If that
  // handle fails before dispatch, the reconnect retry repeats both
  // steps on the replacement so the command cannot skip its push.
  // Other shell operations resolve a handle at call time and bind
  // stream failures to the handle that produced the envelope.
  #shellFor(id: string): CommandExecutor {
    const cached = this.#shells.get(id);
    if (cached !== undefined) return cached;
    const lifetime = this.#connectionWait.signal;
    const dispatch = (input: Parameters<ShellRPC["exec"]>[0]) =>
      this.#runWithReconnect(
        id,
        "shell.exec",
        async (handle) => {
          let pushed: number;
          try {
            pushed = await this.#pushForExec(id, handle);
          } catch (error) {
            if (!isWorkspaceTransportFailure(error)) throw error;
            throw new WorkspacePreDispatchTransportError(
              `pre-exec push failed: ${safeErrorMessage(error)}`,
              { cause: error },
            );
          }
          lifetime.throwIfAborted();
          const envelope = await this.#answerGuest(
            () => spawnShell(handle.rpc.shell, input, this.#observer),
            lifetime,
            undefined,
            maybeDispose,
          );
          return {
            pushed,
            envelope: wrapShellEnvelope(
              this.#answerGuest,
              envelope,
              (error) => this.#onShellError(id, handle, error),
              handle.runtimeId,
              input.timeoutMs,
              this.#connectionWait.signal,
            ),
          };
        },
        "pre-dispatch",
        lifetime,
      );
    const getDispatch = (input: Parameters<ShellRPC["getExec"]>[0] & { runtimeId?: string }) => {
      lifetime.throwIfAborted();
      return this.#runShellEnvelope(
        id,
        "shell.getExec",
        (shell) => shell.getExec({ id: input.id, after: input.after }),
        "always",
        { executionId: input.id, runtimeId: input.runtimeId },
      );
    };
    const rpc: ShellRPC = {
      exec: async (input) => (await dispatch(input)).envelope,
      getExec: (input) => getDispatch(input),
      killExec: (input) =>
        this.#runWithReconnect(id, "shell.killExec", (handle) =>
          this.#answerGuest(() => handle.rpc.shell.killExec(input), lifetime), "always", lifetime),
      disposeExec: (input) =>
        this.#runWithReconnect(id, "shell.disposeExec", (handle) =>
          this.#answerGuest(() => handle.rpc.shell.disposeExec(input), lifetime),
        "always", lifetime),
    };
    const shell = new CommandExecutor(
      rpc,
      {
        push: () => { lifetime.throwIfAborted(); return this.push(id); },
        pull: (runtimeId) => { lifetime.throwIfAborted(); return this.#pullForExec(id, runtimeId); },
        onPullPending: (_error, runtimeId) => this.#schedulePendingSync(id, runtimeId),
      },
      this.#observer,
      dispatch,
      getDispatch,
    );
    this.#shells.set(id, shell);
    return shell;
  }

  #pullForExec(id: string, runtimeId?: string): Promise<ApplyResult> {
    return this.#serialize(id, (resolvedId) => this.#pullResolved(resolvedId, runtimeId));
  }

  #pushForExec(id: string, handle: BackendHandle): Promise<number> {
    return this.#serialize(id, (resolvedId) =>
      withSpan(
        this.#observer,
        "workspace.sync.push",
        { "workspace.sync.backend": resolvedId },
        async () => {
          if (resolvedId === undefined || this.#moduleBackendsById.has(resolvedId)) return 0;
          if (handle.sync === "none") return 0;
          return this.#watchSync(resolvedId, handle, undefined, (watched) =>
            pushOnce(this.#db, handle.rpc.sync, resolvedId, watched));
        },
        (span, outcome) => {
          if (outcome.ok) span.setAttribute("workspace.sync.pushed", outcome.value);
        },
      ),
    );
  }

  #runShellEnvelope(
    id: string,
    operation: string,
    op: (shell: ShellRPC) => ReturnType<ShellRPC["exec"]>,
    policy: BackendRetryPolicy = "always",
    expected?: { executionId: string; runtimeId?: string },
  ): ReturnType<ShellRPC["exec"]> {
    return this.#runWithReconnect(
      id,
      operation,
      async (handle) => {
        if (expected !== undefined) {
          assertExecutionRuntime(expected.executionId, expected.runtimeId, handle.runtimeId);
        }
        const envelope = await this.#answerGuest(() => op(handle.rpc.shell), this.#connectionWait.signal, undefined, maybeDispose);
        return wrapShellEnvelope(
          this.#answerGuest,
          envelope,
          (error) => this.#onShellError(id, handle, error),
          handle.runtimeId,
          undefined,
          this.#connectionWait.signal,
        );
      },
      policy,
    );
  }

  #runExecutionOperation(
    id: string,
    operation: string,
    executionId: string,
    runtimeId: string | undefined,
    op: (shell: ShellRPC) => Promise<void>,
  ): Promise<void> {
    return this.#runWithReconnect(id, operation, async (handle) => {
      assertExecutionRuntime(executionId, runtimeId, handle.runtimeId);
      await this.#answerGuest(() => op(handle.rpc.shell), this.#connectionWait.signal);
    });
  }

  #executionRuntimeKey(backendId: string, executionId: string): string {
    return JSON.stringify([backendId, executionId]);
  }

  #rememberExecutionRuntime(
    backendId: string,
    executionId: string,
    runtimeId: string | undefined,
  ): void {
    if (runtimeId !== undefined) {
      this.#executionRuntimes.remember(
        this.#executionRuntimeKey(backendId, executionId),
        runtimeId,
      );
    }
  }

  // Invalidate the cached handle for `id` when a shell-routed RPC
  // fails with a known transport error. Compares the caller's
  // captured handle against the live cache entry so a late-failing
  // operation against an old handle can't clobber a newer one that
  // a concurrent reconnect already installed.
  #onShellError(id: string, handle: BackendHandle, error: unknown): void {
    if (!isWorkspaceTransportFailure(error) && !this.#answerGuest.timedOut(error)) return;
    void this.#invalidateHandle(id, handle);
  }
}

function assertExecutionRuntime(
  executionId: string,
  expectedRuntimeId: string | undefined,
  currentRuntimeId: string | undefined,
): void {
  if (expectedRuntimeId === undefined || currentRuntimeId === expectedRuntimeId) return;
  throw Object.assign(
    new Error(
      `Execution ${JSON.stringify(executionId)} was lost when its container runtime was replaced.`,
    ),
    { name: "WorkspaceExecutionLostError", code: "EEXEC_LOST" },
  );
}

// Keep ownership of the original capnweb result envelope while
// replacing its event stream with a transport-aware wrapper. The
// CommandExecutor disposes this local envelope when the stream ends;
// forwarding that disposal releases the real remote envelope exactly
// once.
function wrapShellEnvelope(
  answerGuest: GuestAnswer,
  envelope: Awaited<ReturnType<ShellRPC["exec"]>>,
  onError: (error: unknown) => void,
  runtimeId?: string,
  timeoutMs = 600_000,
  signal?: AbortSignal,
): Awaited<ReturnType<ShellRPC["exec"]>> & { runtimeId?: string } {
  let disposed = false;
  const lifetime = new AbortController();
  const ended = signal ? AbortSignal.any([signal, lifetime.signal]) : lifetime.signal;
  const wrapped = {
    id: envelope.id,
    runtimeId,
    events: watchStreamForTransportError(answerGuest, envelope.events, onError, Math.max(30_000, timeoutMs), ended),
    [Symbol.dispose]() {
      if (disposed) return;
      disposed = true;
      lifetime.abort(new Error("Command stream disposed."));
      maybeDispose(envelope);
    },
  };
  return wrapped;
}

// Pass an execution event stream through unchanged, but classify any
// error that tears it down. A transport-classified mid-stream failure
// invalidates the cached backend handle so the next call reconnects,
// matching the invalidation the shell router used to install around a
// command handle's result().
function watchStreamForTransportError<T>(
  answerGuest: GuestAnswer,
  events: ReadableStream<T>,
  onError: (error: unknown) => void,
  timeoutMs: number,
  signal: AbortSignal,
): ReadableStream<T> {
  const reader = events.getReader();
  return new ReadableStream<T>({
    async pull(controller) {
      try {
        const { value, done } = await answerGuest(() => reader.read(), signal, timeoutMs);
        if (done) {
          controller.close();
          return;
        }
        controller.enqueue(value);
      } catch (error) {
        void answerGuest(() => reader.cancel(error)).catch(() => undefined);
        onError(error);
        controller.error(error);
      }
    },
    async cancel(reason) {
      await answerGuest(() => reader.cancel(reason));
    },
  });
}

function positiveRetryOption(value: number | undefined, fallback: number, name: string): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved <= 0) {
    throw new Error(`Workspace retry.${name} must be a positive integer`);
  }
  return resolved;
}

function createDisabledArtifactsClient(): ArtifactClient {
  const fail = () => {
    throw new ArtifactError("ENOCONFIG", "Workspace Artifacts binding is not configured");
  };
  return {
    sessionId: "",
    create: fail,
    get: fail,
    list: fail,
    import: fail,
    delete: fail,
    createToken: fail,
    listTokens: fail,
    getToken: fail,
    revokeToken: fail,
    async cli(input) {
      return runArtifactsCLI(this, input);
    },
  } as ArtifactClient;
}

export function createThinkCompatibility(
  fs: ThinkWorkspaceFilesystem,
): ThinkWorkspaceCompatibility {
  return {
    async readFile(path) {
      try {
        return await fs.readFile(path, "utf8");
      } catch (err) {
        if (isEnoent(err)) return null;
        throw err;
      }
    },
    async readFileBytes(path) {
      try {
        return await drainBytes(await fs.readFile(path));
      } catch (err) {
        if (isEnoent(err)) return null;
        throw err;
      }
    },
    async writeFile(path, content) {
      await fs.writeFile(path, content);
    },
    async readDir(dir, opts) {
      const entries = await fs.readdir(dir);
      const offset = opts?.offset ?? 0;
      const limit = opts?.limit ?? entries.length;
      return entries.slice(offset, offset + limit).map((entry) =>
        toThinkFileInfo({
          path: joinPath(dir, entry.name),
          name: entry.name,
          size: 0,
          mtime: 0,
          isDirectory: entry.isDirectory,
          isFile: entry.isFile,
        }),
      );
    },
    async rm(path, opts) {
      await fs.rm(path, opts);
    },
    async glob(pattern) {
      const { directory, relativePattern } = splitGlobPattern(pattern);
      const matches = await fs.find(directory, relativePattern);
      return matches.map((match) =>
        toThinkFileInfo({
          path: match.path,
          name: basename(match.path),
          size: 0,
          mtime: 0,
          isDirectory: match.type === "dir",
          isFile: match.type === "file",
        }),
      );
    },
    async mkdir(path, opts) {
      await fs.mkdir(path, opts);
    },
    async stat(path) {
      try {
        const stat = await fs.stat(path);
        return toThinkFileInfo({ ...stat, path, name: basename(path) });
      } catch (err) {
        if (isEnoent(err)) return null;
        throw err;
      }
    },
  };
}

async function drainBytes(stream: ReadableStream<Uint8Array>): Promise<Uint8Array> {
  const reader = stream.getReader();
  const parts: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (!value) continue;
      parts.push(value);
      total += value.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
  if (parts.length === 1) return parts[0];
  const out = new Uint8Array(total);
  let offset = 0;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.byteLength;
  }
  return out;
}

function toThinkFileInfo(input: {
  path: string;
  name: string;
  size: number;
  mtime: number;
  isDirectory: boolean;
  isFile: boolean;
}): ThinkFileInfo {
  const type = input.isDirectory ? "directory" : "file";
  return {
    path: input.path,
    name: input.name,
    type,
    mimeType: type === "directory" ? "inode/directory" : "application/octet-stream",
    size: input.size,
    createdAt: input.mtime,
    updatedAt: input.mtime,
  };
}

function splitGlobPattern(pattern: string): { directory: string; relativePattern?: string } {
  const normalized = pattern.startsWith("/") ? pattern : `/workspace/${pattern}`;
  const wildcard = firstWildcardIndex(normalized);
  if (wildcard === -1) {
    return { directory: dirname(normalized), relativePattern: basename(normalized) };
  }
  const slash = normalized.lastIndexOf("/", wildcard);
  const directory = slash <= 0 ? "/" : normalized.slice(0, slash);
  const relativePattern = normalized.slice(slash + 1);
  return { directory, relativePattern };
}

function firstWildcardIndex(pattern: string): number {
  const star = pattern.indexOf("*");
  const question = pattern.indexOf("?");
  if (star === -1) return question;
  if (question === -1) return star;
  return Math.min(star, question);
}

function joinPath(dir: string, name: string): string {
  return dir === "/" ? `/${name}` : `${dir}/${name}`;
}

function dirname(path: string): string {
  const index = path.lastIndexOf("/");
  if (index <= 0) return "/";
  return path.slice(0, index);
}

function basename(path: string): string {
  const trimmed = path.endsWith("/") && path !== "/" ? path.slice(0, -1) : path;
  const index = trimmed.lastIndexOf("/");
  return index === -1 ? trimmed : trimmed.slice(index + 1);
}

function isEnoent(err: unknown): boolean {
  if (!err || typeof err !== "object") return false;
  const e = err as { code?: string; message?: string };
  if (e.code === "ENOENT") return true;
  return typeof e.message === "string" && /ENOENT|no such/i.test(e.message);
}
