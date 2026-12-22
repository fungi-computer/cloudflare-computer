import type { ContainerExitInfo } from "./container-lifecycle.js";

// Durable identity for the currently-running container process.
//
// A WebSocket reconnect keeps this id. Starting a replacement process
// writes a new UUID. Execution-scoped operations use it to distinguish
// reconnecting to the same computerd from reaching an empty replacement.

export interface ContainerRuntimeIdentity {
  id: string;
  healthy: boolean;
  recoveredFrom?: ContainerExitInfo;
  exit?: { reason: string; exitedAt: number };
}

interface RuntimeIdentityStorage {
  get<T>(key: string): Promise<T | undefined>;
  put(key: string, value: unknown): Promise<void>;
  delete(key: string): Promise<boolean>;
}

const STORAGE_KEY = "computer:container-runtime-identity";

export class CurrentContainerRuntimeIdentity {
  constructor(private readonly storage: RuntimeIdentityStorage) {}

  async get(): Promise<ContainerRuntimeIdentity | null> {
    return (await this.storage.get<ContainerRuntimeIdentity>(STORAGE_KEY)) ?? null;
  }

  async markStarted(healthy = false, recoveredFrom?: ContainerExitInfo): Promise<ContainerRuntimeIdentity> {
    const runtime: ContainerRuntimeIdentity = { id: crypto.randomUUID(), healthy };
    if (recoveredFrom) runtime.recoveredFrom = recoveredFrom;
    await this.storage.put(STORAGE_KEY, runtime);
    return runtime;
  }

  async markHealthy(runtime: ContainerRuntimeIdentity): Promise<void> {
    if (runtime.healthy === false) await this.storage.put(STORAGE_KEY, { ...runtime, healthy: true });
  }

  async markExited(runtime: ContainerRuntimeIdentity, exit: NonNullable<ContainerRuntimeIdentity["exit"]>): Promise<void> {
    const current = await this.get();
    if (current?.id === runtime.id) await this.storage.put(STORAGE_KEY, { ...current, exit });
  }

  async clearExit(runtime: ContainerRuntimeIdentity): Promise<void> {
    const current = await this.get();
    if (current?.id !== runtime.id || !current.exit) return;
    delete current.exit;
    await this.storage.put(STORAGE_KEY, current);
  }

  async clear(runtime: ContainerRuntimeIdentity): Promise<void> {
    const current = await this.get();
    if (current?.id === runtime.id) await this.storage.delete(STORAGE_KEY);
  }
}
