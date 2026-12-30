// Bidirectional sync driver. Pairs a local Database with a remote
// SyncRPC stub and runs pull + push ticks against the wire.
//
// Both sides of the prototype use the same driver: the container
// (computerd) drives an upstream DO stub, and once the DO has a real
// runtime it'll drive a container stub the same way.
//
// The driver doesn't own a timer. The caller decides when to call
// `pullOnce()` and `pushOnce()` \u2014 a polling loop in production,
// a manual `tick()` in tests so convergence is deterministic.

import {
  type ApplyResult,
  applyChangesSync,
  assertAppliedPushCursor,
  type ChangeCursor,
  type ChangeEntry,
  coalesceChanges,
  compareChangeCursors,
  currentRev,
  type Database,
  forgetUpstreamOrigin,
  hasObjects,
  isUpstreamEcho,
  materialiseChange,
  readFetchCursor,
  readWatermark,
  type SkippedEntry,
  stageBlob,
  writeFetchCursor,
  writeWatermark,
} from "@cloudflare/dofs";

import type { SyncRPC, UnplacedFiles, UnsavedFiles } from "./interface.js";

/** One pull: what was applied, and what the remote could not include. */
export interface PullResult extends ApplyResult {
  unsavedFiles?: UnsavedFiles;
  /** Pulled whole, but missing from the remote's own disk. */
  unplacedFiles?: UnplacedFiles;
}

/**
 * Fungi local change: one step a sync made. A `full` push fills a remote that
 * holds none of our files; its sizes are known after the remote said which
 * chunks it already has. `complete` ends a push.
 */
export interface SyncProgress {
  full: boolean;
  doneBytes: number;
  totalBytes: number;
  complete?: true;
  /**
   * The remote now has everything and is applying it. It cannot report while
   * it does, so the wait is sized by what it was given.
   */
  applying?: { bytes: number; entries: number };
  /**
   * The remote was asked what changed. It may walk its whole folder before it
   * answers, and cannot report while it does.
   */
  scanning?: true;
}

export type OnSyncProgress = (progress: SyncProgress) => void;

function hex(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.byteLength; i++) s += bytes[i].toString(16).padStart(2, "0");
  return s;
}

// Best-effort dispose of a capnweb result envelope. Real envelopes
// expose [Symbol.dispose]; the test fakes return plain objects, so
// the symbol may be absent.
function maybeDispose(value: unknown): void {
  const d = (value as { [Symbol.dispose]?: () => void } | null | undefined)?.[Symbol.dispose];
  if (typeof d === "function") d.call(value);
}

/** Cancel local sync waits without leaving a late RPC result owned by nobody. */
export function waitForSync<T>(
  pending: T | PromiseLike<T>,
  signal?: AbortSignal,
  releaseLate: (value: T) => void = maybeDispose,
): Promise<T> {
  if (signal === undefined) return Promise.resolve(pending);
  return new Promise<T>((resolve, reject) => {
    let cancelled = false;
    const abort = () => {
      cancelled = true;
      signal.removeEventListener("abort", abort);
      reject(signal.reason);
      try { maybeDispose(pending); }
      catch (cause) { console.error("Could not release a cancelled sync RPC", cause); }
    };
    signal.addEventListener("abort", abort, { once: true });
    if (signal.aborted) abort();
    void Promise.resolve(pending).then((value) => {
      signal.removeEventListener("abort", abort);
      if (cancelled) {
        try { releaseLate(value); }
        catch (cause) { console.error("Could not release a late cancelled sync result", cause); }
      } else resolve(value);
    }, (cause) => {
      signal.removeEventListener("abort", abort);
      if (!cancelled) reject(cause);
    });
  });
}

function cancelSyncStream(stream: ReadableStream<unknown>, reason: unknown): void {
  void stream.cancel(reason).catch((cause) => {
    console.error("Could not cancel an abandoned sync stream", cause);
  });
}

async function readSync<T>(reader: ReadableStreamDefaultReader<T>, signal?: AbortSignal): Promise<ReadableStreamReadResult<T>> {
  const abort = () => {
    void reader.cancel(signal?.reason).catch((cause) => {
      console.error("Could not cancel a sync reader", cause);
    });
  };
  signal?.addEventListener("abort", abort, { once: true });
  if (signal?.aborted) abort();
  try { return await waitForSync(reader.read(), signal); }
  finally { signal?.removeEventListener("abort", abort); }
}

// Soft cap on entries processed per batch in pullOnce. Each batch
// runs hasObjects + fetchObjects + applyChanges against the entries
// it just buffered, then releases them before reading the next.
// Peak memory in pullOnce is O(PULL_BATCH_SIZE), not O(stream).
const PULL_BATCH_SIZE = 256;

// Pull every entry the remote has produced since the last successful
// pull, apply locally, advance the fetch cursor. Returns an `ApplyResult`
// folded across every batch so callers see both the applied count
// (decide whether to tick again) and any entries skipped because
// they targeted a read-only mount root (surface to the user).
//
// Bytes the receiver already holds (vfs_blobs.hash present) are
// skipped on the wire; the hasObjects probe is what makes that
// dedup work without per-chunk round-trips.
//
// The entry stream is drained in batches of PULL_BATCH_SIZE so peak
// memory stays bounded on a large tree. The durable fetch cursor
// advances after each committed batch to the last streamed entry's
// (rev, path), so a retry can resume inside a single large rev. The
// cursor is read and written per backend so concurrent backends keep
// independent resume points.
export async function pullOnce(
  db: Database,
  remote: SyncRPC,
  backend?: string,
  options: {
    flushOpenFiles?: true;
    signal?: AbortSignal;
    onProgress?: OnSyncProgress;
    keepUnpushed?: boolean;
  } = {},
): Promise<PullResult> {
  // Delegate to the inner implementation with retried=false. See
  // pullOnceImpl for the fetchChanges round trip, invariant check,
  // reset-and-retry path, and batched apply loop.
  return pullOnceImpl(db, remote, backend, false, options);
}

// Inner pullOnce that knows whether it is already a retry. The
// outer pullOnce always enters with retried=false; on a watermark
// divergence we reset cursors and recurse once with retried=true.
// A second divergence after the reset is a real protocol break,
// not a recoverable race, so we throw to surface it.
async function pullOnceImpl(
  db: Database,
  remote: SyncRPC,
  backend: string | undefined,
  retried: boolean,
  options: Parameters<typeof pullOnce>[3] & object,
): Promise<PullResult> {
  const signal = options.signal;
  let announced = 0;
  const moved = () => options.onProgress?.({ full: false, doneBytes: 0, totalBytes: announced });
  signal?.throwIfAborted();
  await pushWhatIsOwed(db, remote, backend, options);
  const after = readFetchCursor(db, backend);
  const localPushRev = readWatermark(db, "pushRev", backend);
  // fetchChanges hands back the remote's currentCursor (cursor we
  // advance to after a clean drain), its appliedPushCursor (cross-side
  // invariant check on the pull path), and the entry stream itself.
  // One round-trip instead of the previous currentRev() +
  // fetchChanges() pair.
  //
  // pullOnce owns the fetchChanges result envelope: it wraps a stream
  // stub that sits in the exports table until disposed. The stream is
  // fully consumed within this call (drained, cancelled, or abandoned
  // on a throw), so a try/finally disposing the envelope covers every
  // exit — the clean drain, the early-complete return, the cross-side
  // invariant trip, and any throw inside the batch loop. Disposing the
  // envelope tears down the contained stream stub, releasing the
  // remote iterator.
  const input: Parameters<SyncRPC["fetchChanges"]>[0] = { after };
  if (options.flushOpenFiles === true) input.flushOpenFiles = true;
  options.onProgress?.({ full: false, doneBytes: 0, totalBytes: 0, scanning: true });
  const fetchResult = await waitForSync(remote.fetchChanges(input), signal, (late) => {
    cancelSyncStream(late.stream, signal?.reason);
    maybeDispose(late);
  });
  try {
    if (options.flushOpenFiles === true && fetchResult.openFilesFlushed !== true) {
      const failure = new Error("The Computer could not confirm that its open files were saved");
      await waitForSync(fetchResult.stream.cancel(failure), signal);
      throw failure;
    }
    const { currentCursor, appliedPushCursor } = fetchResult;
    // Cross-side watermark divergence. Two shapes are recoverable:
    //   * appliedPushCursor.rev < localPushRev: the remote forgot
    //     what we pushed (typically a process-lifetime computerd restart
    //     while the WebSocket survived, so reconcileWatermarks on
    //     connect never re-ran).
    //   * currentCursor < after: the remote's log is shorter than we
    //     remember — same root cause, different symptom.
    // Both are the inline equivalent of reconcileWatermarks: reset
    // the divergent cursor to 0, cancel the in-flight stream, and
    // retry once. The rev-0 baseline path in fetchChanges + pushOnce
    // re-ships everything incrementally and the receiver's
    // alreadyApplied() check absorbs the redundant work.
    //
    // The divergence test is rev-only on purpose. A same-rev partial
    // appliedPushCursor (the remote applied part of the rev we
    // pushed, then tore down mid-apply) is not a recoverable race —
    // it means the receiver lost state inside a rev it told us it
    // had. Resetting and replaying cannot mend that, so we let the
    // assertion below surface it instead of looping.
    //
    // A second divergence after a reset is a real protocol break:
    // surface it via the assertion below rather than loop.
    const pushDiverged = appliedPushCursor.rev < localPushRev;
    const fetchDiverged = compareChangeCursors(currentCursor, after) < 0;
    if (!retried && (pushDiverged || fetchDiverged)) {
      // Cancel the stream before disposing the envelope. For a real
      // capnweb envelope the dispose alone is enough to tear down the
      // backing stub, but the in-process server returns a plain
      // ReadableStream wired to an async generator; without an
      // explicit cancel the generator stays advanced (queue size 0
      // plus high-water mark 1 means pull() has already been called)
      // and its query results sit in memory until GC. Cancel is
      // best-effort: a real envelope may have already torn the stream
      // down before we get here.
      await waitForSync(fetchResult.stream.cancel().catch(() => {}), signal);
      // Surface the divergence at debug level so an operator with
      // log access can spot a persistently broken remote. We do not
      // throw: a one-shot divergence is normal after a computerd restart
      // under the same WebSocket, and the inline reset + retry is
      // the intended recovery. A persistently-lying remote will log
      // this on every pull, which is the operational signal that
      // something upstream is wedged.
      console.debug("[pullOnce] cross-side watermark divergence; resetting and retrying", {
        backend,
        appliedPushCursor,
        localPushRev,
        currentCursor,
        after,
        resetPushRev: pushDiverged,
        resetFetchCursor: fetchDiverged,
      });
      if (pushDiverged) {
        writeWatermark(db, "pushRev", 0, backend);
        writeWatermark(db, "pushOwed", 1, backend);
      }
      if (fetchDiverged) {
        writeFetchCursor(db, { rev: 0, path: null }, backend);
      }
      // The remote lost state it produced, so the re-baselining push
      // must ship those paths too.
      forgetUpstreamOrigin(db, backend);
      return pullOnceImpl(db, remote, backend, true, options);
    }
    // After the retry path above, this assertion guards a
    // divergence that survived a reset. Tear down rather than loop.
    //
    // Cross-side invariant, symmetric to the push response check: the
    // remote must have applied at least everything we claimed to push.
    // A gap means apply lost state on the receiver; tear down and
    // rebuild rather than corrupt watermarks. Runs inside the try so a
    // trip still disposes the envelope.
    assertAppliedPushCursor(appliedPushCursor, { rev: localPushRev, path: null });
    if (cursorComplete(after, currentCursor)) {
      return withLeftBehind({ applied: 0, skipped: [] }, fetchResult);
    }

    const reader = fetchResult.stream.getReader();
    let totalApplied = 0;
    const totalSkipped: SkippedEntry[] = [];
    let streamDone = false;
    try {
      while (!streamDone) {
        // Read up to PULL_BATCH_SIZE entries before processing the batch.
        const batch: ChangeEntry[] = [];
        const wantedHashes: Uint8Array[] = [];
        const seenHash = new Set<string>();
        while (batch.length < PULL_BATCH_SIZE) {
          const { value, done } = await readSync(reader, signal);
          if (done) {
            streamDone = true;
            break;
          }
          batch.push(value);
          if (value.kind === "file") {
            for (const c of value.chunks) {
              announced += c.size;
              const k = hex(c.hash);
              if (!seenHash.has(k)) {
                seenHash.add(k);
                wantedHashes.push(c.hash);
              }
            }
          }
        }
        if (batch.length === 0) break;

        // Probe + fetch missing chunk bytes for just this batch. Bytes
        // the receiver already holds (or the remote doesn't have) are
        // skipped, so the per-batch network cost is bounded.
        if (wantedHashes.length > 0) {
          const haveSubset = await waitForSync(remote.hasObjects(wantedHashes), signal);
          const remoteHasLocally = new Set<string>();
          for (const h of haveSubset) remoteHasLocally.add(hex(h));
          const localHave = new Set(hasObjects(db, wantedHashes).map(hex));
          const missing = wantedHashes.filter((h) => {
            const k = hex(h);
            return remoteHasLocally.has(k) && !localHave.has(k);
          });
          if (missing.length > 0) {
            // Bare ReadableStream return — no envelope to dispose,
            // capnweb releases the stream stub when the stream itself
            // closes. The reader-loop below drains to completion.
            const bytesStream = await waitForSync(remote.fetchObjects(missing), signal, (late) => cancelSyncStream(late, signal?.reason));
            const bytesReader = bytesStream.getReader();
            try {
              while (true) {
                const { value, done } = await readSync(bytesReader, signal);
                if (done) break;
                stageBlob(db, value.hash, value.bytes, Date.now());
                moved();
              }
            } finally {
              bytesReader.releaseLock();
            }
          }
        }

        signal?.throwIfAborted();
        const batchResult = applyChangesSync(db, batch, new Map(), {
          source: "upstream",
          backend,
          keepUnpushed: options.keepUnpushed ?? true,
        });
        const last = batch[batch.length - 1];
        // Cursor advancement intentionally happens after applyChanges()
        // and is not atomic with it. A crash between apply and this
        // checkpoint re-fetches the batch; upstream apply is idempotent
        // because alreadyApplied() drops entries whose live state
        // already matches.
        writeFetchCursorIfAhead(db, { rev: last.rev, path: last.path }, backend);
        moved();
        totalApplied += batchResult.applied;
        if (batchResult.skipped.length > 0) {
          for (const s of batchResult.skipped) totalSkipped.push(s);
        }
      }
    } finally {
      reader.releaseLock();
    }

    // Mark the receiver's captured current rev as fully drained. This
    // preserves the ignored/no-op window behavior: if the stream had no
    // entries because every path was filtered out, the next pull still
    // starts after that rev.
    // fetchChanges() is snapshot-bounded by currentCursor, so this
    // final drain marker cannot skip beyond any per-batch cursor written
    // above.
    signal?.throwIfAborted();
    writeFetchCursorIfAhead(db, currentCursor, backend);
    return withLeftBehind({ applied: totalApplied, skipped: totalSkipped }, fetchResult);
  } finally {
    maybeDispose(fetchResult);
  }
}

// Fungi local change: a remote that lost what we pushed fills its new store from
// its disk, which may hold half of a file its predecessor was writing. Our whole
// version goes there first. While that fails nothing is pulled, and every later
// pull tries it again. A remote that never had our changes is not such a one:
// what it made since is its own newer work.
async function pushWhatIsOwed(
  db: Database,
  remote: SyncRPC,
  backend: string | undefined,
  options: { signal?: AbortSignal; onProgress?: OnSyncProgress },
): Promise<void> {
  if (readWatermark(db, "pushOwed", backend) === 0) return;
  const { signal, onProgress } = options;
  try {
    await pushOnce(db, remote, backend, { signal, onProgress });
  } catch (error) {
    signal?.throwIfAborted();
    const reason = error instanceof Error ? error.message : String(error);
    throw new Error(
      `Nothing was saved from this folder, because the saved files could not be put back in it first: ${reason}`,
      { cause: error },
    );
  }
}

// Copied out of the RPC envelope, which is disposed when the pull returns.
function withLeftBehind(
  result: ApplyResult,
  left: { unsavedFiles?: UnsavedFiles; unplacedFiles?: UnplacedFiles },
): PullResult {
  const pulled: PullResult = { ...result };
  if (left.unsavedFiles !== undefined) {
    const { paths, total, failed } = left.unsavedFiles;
    pulled.unsavedFiles = { paths: [...paths], total };
    if (failed !== undefined) pulled.unsavedFiles.failed = failed;
  }
  if (left.unplacedFiles !== undefined) {
    const { paths, total } = left.unplacedFiles;
    pulled.unplacedFiles = { paths: [...paths], total };
  }
  return pulled;
}

function cursorComplete(after: ChangeCursor, current: ChangeCursor): boolean {
  if (current.rev < after.rev) return true;
  return current.rev === after.rev && after.path === null;
}

function writeFetchCursorIfAhead(db: Database, cursor: ChangeCursor, backend?: string): void {
  // Overlapping pulls can complete out of order, so checkpoint writes
  // compare against the latest persisted cursor instead of the value
  // observed when this pull started.
  if (compareChangeCursors(cursor, readFetchCursor(db, backend)) > 0) {
    writeFetchCursor(db, cursor, backend);
  }
}

// Fungi local change: a file is sent with every folder above it, and the folders
// go first. The remote may have removed or renamed one since we last pulled, and
// would then refuse the file on every later push. A folder it still holds is
// dropped there, unchanged.
function withFolders(db: Database, entries: ChangeEntry[]): ChangeEntry[] {
  const folders = new Map<string, ChangeEntry>();
  for (const entry of entries) {
    if (entry.kind === "delete") continue;
    const parts = entry.path.split("/");
    for (let end = 2; end < parts.length; end++) {
      const path = parts.slice(0, end).join("/");
      if (folders.has(path)) continue;
      const folder = materialiseChange(db, path);
      if (folder?.kind === "dir") folders.set(path, folder);
    }
  }
  // A parent's path is a prefix of its child's, so path order puts it first.
  const ahead = [...folders.keys()].sort().map((path) => folders.get(path)!);
  return [...ahead, ...entries.filter((entry) => !folders.has(entry.path))];
}

// Push every entry the local store has produced since the last
// successful push. The wire shape mirrors pullOnce in reverse:
// stage bytes the remote lacks, then push the entry stream.
export async function pushOnce(db: Database, remote: SyncRPC, backend?: string, options: { signal?: AbortSignal; onProgress?: OnSyncProgress } = {}): Promise<number> {
  const signal = options.signal;
  signal?.throwIfAborted();
  const sincePush = readWatermark(db, "pushRev", backend);
  const localRev = currentRev(db);
  if (localRev <= sincePush) return 0;
  const progress: SyncProgress = { full: sincePush === 0, doneBytes: 0, totalBytes: 0 };
  const moved = () => options.onProgress?.({ ...progress });
  moved();

  const entries: ChangeEntry[] = [];
  const wantedHashes: Uint8Array[] = [];
  const seenHash = new Set<string>();
  let coalesced = 0;
  for await (const e of coalesceChanges(db, { rev: sincePush, path: null })) {
    signal?.throwIfAborted();
    coalesced++;
    // A path this remote produced and nothing changed since: shipping it
    // back could replace a newer write the remote made after we pulled.
    if (isUpstreamEcho(db, e, backend)) continue;
    entries.push(e);
    if (e.kind === "file") {
      for (const c of e.chunks) {
        const k = hex(c.hash);
        if (!seenHash.has(k)) {
          seenHash.add(k);
          wantedHashes.push(c.hash);
        }
      }
    }
  }
  if (coalesced === 0) {
    options.onProgress?.({ ...progress, complete: true });
    return 0;
  }
  const changes = withFolders(db, entries);

  // An echo-only round still pushes, with no entries, so the remote's
  // applied push cursor keeps pace with pushRev and a remote that later
  // loses its store is still detected by reconcileWatermarks.

  // Probe the remote for the chunks it already holds; ship the
  // complement.
  const remoteHas = new Set<string>();
  if (wantedHashes.length > 0) {
    const have = await waitForSync(remote.hasObjects(wantedHashes), signal);
    for (const h of have) remoteHas.add(hex(h));
  }
  const missing = wantedHashes.filter((h) => !remoteHas.has(hex(h)));
  if (progress.full && options.onProgress !== undefined) {
    for (const h of wantedHashes) {
      const size = db.one<{ size: number }>(
        "SELECT length(bytes) AS size FROM vfs_blob_bytes WHERE hash = ?",
        h,
      )?.size ?? 0;
      progress.totalBytes += size;
      if (remoteHas.has(hex(h))) progress.doneBytes += size;
    }
    moved();
  }

  if (missing.length > 0) {
    const local = (function* () {
      for (const h of missing) {
        const row = db.one<{ bytes: Uint8Array }>(
          "SELECT bytes FROM vfs_blob_bytes WHERE hash = ?",
          h,
        );
        if (row === undefined) {
          throw new Error(`pushOnce: missing local blob ${hex(h)}`);
        }
        yield { hash: h, bytes: row.bytes };
      }
    })();
    const bytesStream = new ReadableStream<{ hash: Uint8Array; bytes: Uint8Array }>({
      pull(controller) {
        const next = local.next();
        if (next.done) controller.close();
        else {
          controller.enqueue(next.value);
          progress.doneBytes += next.value.bytes.byteLength;
          moved();
        }
      },
    });
    await waitForSync(remote.pushObjects(bytesStream), signal);
  }

  let abortEntries: (() => void) | undefined;
  const entryStream = new ReadableStream<ChangeEntry>({
    start(controller) {
      if (signal !== undefined) {
        // Discard queued entries so a late receiver cannot apply this snapshot.
        abortEntries = () => controller.error(signal.reason);
        signal.addEventListener("abort", abortEntries, { once: true });
        if (signal.aborted) {
          abortEntries();
          return;
        }
      }
      for (const e of changes) controller.enqueue(e);
      controller.close();
    },
  });
  try {
    signal?.throwIfAborted();
    // The earliest first push still unanswered: the backend may hold no more.
    if (sincePush === 0 && readWatermark(db, "pushStarted", backend) === 0)
      writeWatermark(db, "pushStarted", localRev, backend);
    options.onProgress?.({
      ...progress,
      applying: { bytes: progress.totalBytes, entries: changes.length },
    });
    const response = await waitForSync(remote.push({ senderRev: localRev, changes: entryStream }), signal);
    signal?.throwIfAborted();

    // Cross-side invariant: the receiver must echo back a cursor that
    // covers the rev we just claimed to push. A drift means the apply
    // path lost data, or a stale receiver is serving an old snapshot.
    // Tear down loudly rather than corrupt watermarks.
    assertAppliedPushCursor(response.appliedPushCursor, { rev: localRev, path: null });

    // Local pushRev advances to the rev we observed at the start of
    // this round. Anything written after that gets caught next tick.
    writeWatermark(db, "pushRev", localRev, backend);
    if (readWatermark(db, "pushOwed", backend) !== 0)
      writeWatermark(db, "pushOwed", 0, backend);
    options.onProgress?.({ ...progress, complete: true });
    return entries.length;
  } finally {
    if (abortEntries !== undefined) signal?.removeEventListener("abort", abortEntries);
  }
}

// One full tick: pull, then push. The order matters \u2014 pulling
// first lets the loopback-suppression in applyChanges absorb
// remote writes before we look at our own dirty set, so we don't
// re-push entries that just came in.
export async function tick(
  db: Database,
  remote: SyncRPC,
): Promise<{ pulled: PullResult; pushed: number }> {
  const pulled = await pullOnce(db, remote);
  const pushed = await pushOnce(db, remote);
  return { pulled, pushed };
}

// Reconcile local watermarks against the remote's view of the world.
// Called on (re)connect, before any push or pull tick.
//
// The asymmetry that makes this necessary: the DO's watermarks live
// in durable storage and survive its incarnations, but today's computerd
// runs against a process-lifetime DB so a container restart wipes
// the container-side state. Without a check, pushOnce's early-return
// (`localRev <= sincePush`) skips talking to the container entirely
// when the DO has no new writes — so the next exec runs against an
// empty FUSE mount.
//
// The fix is mechanical: ask the remote what it has, and reset our
// cursors to 0 wherever the remote is behind us. The rev-0 baseline
// path in fetchChanges / pushOnce then re-ships everything
// incrementally on the next tick.
//
// Returns the changes made so callers can log them.
export async function reconcileWatermarks(
  db: Database,
  remote: SyncRPC,
  backend?: string,
  signal?: AbortSignal,
): Promise<{ fetchRevReset: boolean; pushRevReset: boolean }> {
  signal?.throwIfAborted();
  const remoteWatermarks = await waitForSync(remote.watermarks(), signal);
  signal?.throwIfAborted();
  const localFetchCursor = readFetchCursor(db, backend);
  const localPushRev = readWatermark(db, "pushRev", backend);

  let fetchRevReset = false;
  let pushRevReset = false;

  // If the remote's currentRev is below our fetch cursor rev, the remote's
  // log is shorter than we remember — it lost state since we last
  // pulled. Re-baseline from 0.
  if (remoteWatermarks.currentRev < localFetchCursor.rev) {
    writeFetchCursor(db, { rev: 0, path: null }, backend);
    fetchRevReset = true;
  }

  // The remote's fetch cursor rev is the largest senderRev it has
  // applied from us — every push handler advances the fetch cursor to
  // the incoming senderRev, and fetchChanges echoes that cursor back
  // as appliedPushCursor. If its rev is below our local pushRev, the
  // remote has not seen what we claimed to ship; reset our pushRev so
  // the next pushOnce re-baselines from rev 0.
  //
  // We deliberately do NOT compare against remoteWatermarks.pushRev:
  // that field is the remote's own *outbound* push progress and
  // stays at 0 in topologies where the remote never initiates a push
  // (e.g. the container side of a DO↔container backend), which would
  // make every reconcile spuriously reset pushRev and force a full
  // re-push on every reconnect.
  if (remoteWatermarks.fetchCursor.rev < localPushRev) {
    writeWatermark(db, "pushRev", 0, backend);
    writeWatermark(db, "pushOwed", 1, backend);
    pushRevReset = true;
  } else if (
    localPushRev === 0 &&
    remoteWatermarks.fetchCursor.rev < readWatermark(db, "pushStarted", backend)
  ) {
    // Our first push began and did not end. The remote may have died in it, and
    // its disk may hold half of a file.
    writeWatermark(db, "pushOwed", 1, backend);
  }
  // Either reset means the remote lost state, including paths it
  // produced; the re-baselining push must ship those too.
  if (fetchRevReset || pushRevReset) forgetUpstreamOrigin(db, backend);

  return { fetchRevReset, pushRevReset };
}
