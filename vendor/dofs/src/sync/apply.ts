import { isWorkspaceError } from "../errors.js";
import { mkdir } from "../fs/mkdir.js";
import { readOnlyRootFor } from "../fs/mount-guard.js";
import { resolveInode } from "../fs/resolve.js";
import { invalidateResolveSubtree } from "../fs/resolveCache.js";
import { rm } from "../fs/rm.js";
import { symlink } from "../fs/symlink.js";
import { unlinkDirent } from "../fs/unlink.js";
import { assertChunkWindows, linkStagedChunksSync } from "../fs/writeFile.js";
import { canonicalizePath } from "../path.js";
import { incrementRev } from "../rev.js";
import type { Database } from "../storage.js";
import { stageBlob } from "./blobs.js";
import type { ChangeEntry } from "./changes.js";
import { computeManifestHash } from "./manifests.js";
import { parentIsSymlink } from "./paths.js";
import { isSupersededByHost, recordUpstreamOrigin } from "./origin.js";
import { currentRev } from "./watermarks.js";

// One container-side change that landed under a read-only mount and
// was therefore skipped rather than applied. Callers (the workspace
// pull surface, the shell exec bracket) surface these so the user
// learns the mount stayed authoritative.
export interface SkippedEntry {
  // Absolute VFS path the change targeted.
  path: string;
  // Mount root that owns the path (the one whose mode is
  // read-only). Lets callers group skipped entries by mount.
  mountRoot: string;
  // 'write' covers file / dir / symlink create-or-update; 'delete'
  // covers tombstones. The single field is enough for callers to
  // decide messaging.
  op: "write" | "delete";
  // Open shape: future skip reasons can join this union without
  // breaking callers that match on 'read-only' today.
  reason: "read-only";
}

// Return shape of applyChanges / applyChangesSync. Existing callers
// that only wanted a count read `result.applied`; new callers can
// surface `result.skipped`.
export interface ApplyResult {
  // Entries written through writeFile / mkdir / symlink / rm.
  applied: number;
  // Entries dropped because they targeted a read-only mount root.
  // Empty when no such mounts are registered or the stream stayed
  // clear of them.
  skipped: SkippedEntry[];
}

export interface ApplyOptions {
  // Soft cap on bytes written per transactionSync batch. Default 64
  // MiB; matches docs/02_sync_protocol.md. The cap is advisory: a
  // single large file is always one batch.
  maxBytesPerBatch?: number;
  // Soft cap on entries per batch. Default 1024 paths.
  maxPathsPerBatch?: number;
  // Where the entries came from. 'local' (default) treats the apply
  // path like any other mutation: writeFile/mkdir/etc bump
  // vfs_meta.rev and the push loop later ships those new revs
  // upstream. 'upstream' still bumps rev so readers see fresh data,
  // and records those revs as `backend`'s origin so a push back to
  // that backend never returns its own, possibly superseded, state.
  source?: "local" | "upstream";
  // Backend id whose watermark row this apply should touch. The
  // DO hosts independent sync cursors per backend; threading the
  // id through here keeps a pull from backend A from bumping
  // backend B's pushRev. Defaults to the dofs `default` slot,
  // which is fine for the container backend the package shipped
  // with first.
  backend?: string;
  // Botanical local change. Set by a puller: an entry that would replace or
  // remove a write made here and not yet pushed to `backend` is dropped, and
  // the next push carries ours there. A push receiver leaves it off, where
  // the sender's version wins.
  keepUnpushed?: boolean;
}

const DEFAULT_MAX_BYTES = 64 * 1024 * 1024;
const DEFAULT_MAX_PATHS = 1024;

type NodeType = "file" | "dir" | "symlink";

function hex(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.byteLength; i++) s += bytes[i].toString(16).padStart(2, "0");
  return s;
}

function removeReplaceableFinalEntry(
  db: Database,
  path: string,
  incomingKind: "file" | "symlink",
): void {
  const existing = resolveInode(db, path, { followSymlinks: false });
  if (existing === null) return;
  if (incomingKind === "file" && existing.type === "file") return;

  removeInodeTreeAtPath(db, path, existing.inode, existing.type);
}

// Structural conflict cleanup for upstream applies. This removes
// the local shape without recording tombstones because the incoming
// entry is the authoritative state for this path.
function removeInodeTreeAtPath(db: Database, path: string, inode: number, type: NodeType): void {
  // Structural subtree removal that bypasses rm() and calls unlinkDirent
  // directly, so it must drop cached resolutions itself. One subtree
  // drop at the root covers every descendant the walk unlinks.
  // Canonicalize to the exact key readers cache under (every other hook
  // already passes a canonical path; this one takes an entry path).
  invalidateResolveSubtree(db, canonicalizePath(path).path);
  const root = direntForPath(db, path, inode);
  const stack: Array<{
    path: string;
    parentInode: number;
    name: string;
    inode: number;
    type: NodeType;
    expanded: boolean;
  }> = [
    {
      path,
      parentInode: root.parentInode,
      name: root.name,
      inode,
      type,
      expanded: false,
    },
  ];

  while (stack.length > 0) {
    const current = stack.pop();
    if (current === undefined) break;

    if (current.type === "dir" && !current.expanded) {
      const children = db.all<{ name: string; child_inode: number; type: NodeType }>(
        `SELECT d.name AS name, d.child_inode AS child_inode, n.type AS type
           FROM vfs_dirents d
           JOIN vfs_nodes n ON n.inode = d.child_inode
          WHERE d.parent_inode = ?`,
        current.inode,
      );
      stack.push({ ...current, expanded: true });
      for (let i = children.length - 1; i >= 0; i--) {
        const child = children[i];
        const childPath = current.path === "/" ? `/${child.name}` : `${current.path}/${child.name}`;
        stack.push({
          path: childPath,
          parentInode: current.inode,
          name: child.name,
          inode: child.child_inode,
          type: child.type,
          expanded: false,
        });
      }
      continue;
    }

    // Unlink this one name and reap the inode only when its last link
    // disappears, so a sibling hardlink (inside or outside the subtree)
    // keeps the file alive. (parent, name) is unique, so this removes
    // exactly the dirent the walk is visiting.
    unlinkDirent(db, current.parentInode, current.name, current.inode, current.type);
  }
}

// A peer's entry names a real path. Where a parent of it is a symlink on
// this side (Botanical local change), the entry is never applied through
// the link: a delete has nothing of its own to remove, and a write means
// the peer holds a real folder there, so only the link is replaced.
function throughSymlink(db: Database, entry: ChangeEntry): "skip" | "apply" {
  if (!parentIsSymlink(db, entry.path)) return "apply";
  if (entry.kind === "delete") return "skip";
  const { parts } = canonicalizePath(entry.path);
  for (let i = 1; i < parts.length; i++) {
    const parent = `/${parts.slice(0, i).join("/")}`;
    const node = resolveInode(db, parent, { followSymlinks: false });
    if (node === null) break;
    if (node.type !== "symlink") continue;
    removeInodeTreeAtPath(db, parent, node.inode, node.type);
    break;
  }
  mkdir(db, `/${parts.slice(0, -1).join("/")}`, { mode: 0o755, recursive: true }, () => entry.mtime);
  return "apply";
}

function direntForPath(
  db: Database,
  path: string,
  inode: number,
): { parentInode: number; name: string } {
  const { parts, path: canonical } = canonicalizePath(path);
  if (parts.length === 0) {
    throw new Error(`applyChanges: cannot structurally replace root ${canonical}`);
  }
  const name = parts[parts.length - 1];
  const parentPath = parts.length === 1 ? "/" : `/${parts.slice(0, -1).join("/")}`;
  const parent = resolveInode(db, parentPath, { followSymlinks: false });
  if (parent === null || parent.type !== "dir") {
    throw new Error(`applyChanges: parent missing for structural replacement ${canonical}`);
  }
  const child = db.scalar<number>(
    "SELECT child_inode FROM vfs_dirents WHERE parent_inode = ? AND name = ?",
    parent.inode,
    name,
  );
  if (child !== inode) {
    throw new Error(`applyChanges: dirent mismatch for structural replacement ${canonical}`);
  }
  return { parentInode: parent.inode, name };
}

function applyDirectoryEntry(db: Database, entry: Extract<ChangeEntry, { kind: "dir" }>): void {
  const mode = entry.mode & 0o7777;
  const existing = resolveInode(db, entry.path, { followSymlinks: false });
  if (existing === null) {
    mkdir(db, entry.path, { mode, recursive: true }, () => entry.mtime);
    return;
  }
  if (existing.type !== "dir") {
    removeInodeTreeAtPath(db, entry.path, existing.inode, existing.type);
    mkdir(db, entry.path, { mode, recursive: true }, () => entry.mtime);
    return;
  }

  db.transactionSync(() => {
    const rev = incrementRev(db);
    db.run(
      "UPDATE vfs_nodes SET mode = ?, mtime = ?, rev = ? WHERE inode = ?",
      mode,
      entry.mtime,
      rev,
      existing.inode,
    );
  });
}

// Drive a ChangeEntry stream against `db`, batching writes so peak
// memory stays bounded and a crash mid-apply leaves the DB in a
// consistent state. Each batch runs inside a single transactionSync
// from the underlying FS helpers — mkdir, writeFile, symlink,
// rm all wrap their own transactionSync, so a batch is in practice
// a sequence of independently-committed mutations rather than one
// fat transaction. The bounded-batch contract still holds because
// fetchRev only advances after the stream drains.
//
// `objects` is a hash-keyed map of chunk bytes the sender shipped
// via pushObjects / fetchObjects. File entries reassemble their
// chunks from this map; missing entries throw.
export async function applyChanges(
  db: Database,
  entries: Iterable<ChangeEntry> | AsyncIterable<ChangeEntry>,
  objects: Map<string, Uint8Array>,
  options: ApplyOptions = {},
): Promise<ApplyResult> {
  const maxBytes = options.maxBytesPerBatch ?? DEFAULT_MAX_BYTES;
  const maxPaths = options.maxPathsPerBatch ?? DEFAULT_MAX_PATHS;

  let bytesInBatch = 0;
  let pathsInBatch = 0;
  let applied = 0;
  const skipped: SkippedEntry[] = [];
  const flush = () => {
    bytesInBatch = 0;
    pathsInBatch = 0;
  };

  for await (const entry of entries) {
    // Idempotent skip: if the entry already matches the local
    // state, drop it on the floor. The check is what stops a
    // pull from bumping vfs_meta.rev for entries that are
    // already in place, which in turn stops the next push from
    // re-shipping them.
    if (options.source === "upstream" && entry.kind !== "delete") {
      if (alreadyApplied(db, entry)) continue;
    }
    // Read-only mount guard. Entries under a registered read-only
    // mount root are surfaced via the return value and not applied.
    // The owning workspace's surface (Workspace.pull, exec()) folds
    // these into its own return so callers see what stayed
    // authoritative on the mount.
    const blockingRoot = readOnlyRootFor(db, entry.path);
    if (blockingRoot !== undefined) {
      skipped.push({
        path: entry.path,
        mountRoot: blockingRoot,
        op: entry.kind === "delete" ? "delete" : "write",
        reason: "read-only",
      });
      continue;
    }
    if (throughSymlink(db, entry) === "skip") {
      applied++;
      continue;
    }
    const bytes = applyEntry(db, entry, objects, options);
    applied++;
    bytesInBatch += bytes;
    pathsInBatch++;
    if (bytesInBatch >= maxBytes || pathsInBatch >= maxPaths) flush();
  }

  // pushRev never advances locally on an upstream apply: that would
  // move it past entries the remote does not know we shipped and trip
  // the cross-side invariant on the next pull. The revs this apply
  // stamped are recorded as the backend's origin instead (see
  // sync/origin.ts), so the next push to that backend skips them.
  return { applied, skipped };
}

// Synchronous variant of applyChanges. Same semantics; takes an
// in-memory entry array instead of an iterable. Used on the push
// receiver so the whole batch can run inside a single transactionSync
// and a mid-stream failure rolls back every prior entry.
//
// Stays separate from applyChanges so the streaming pull path
// (which can't hold a sync transaction across network I/O) keeps
// its async semantics.
export function applyChangesSync(
  db: Database,
  entries: readonly ChangeEntry[],
  objects: Map<string, Uint8Array>,
  options: ApplyOptions = {},
): ApplyResult {
  const maxBytes = options.maxBytesPerBatch ?? DEFAULT_MAX_BYTES;
  const maxPaths = options.maxPathsPerBatch ?? DEFAULT_MAX_PATHS;

  let bytesInBatch = 0;
  let pathsInBatch = 0;
  let applied = 0;
  const skipped: SkippedEntry[] = [];
  const flush = () => {
    bytesInBatch = 0;
    pathsInBatch = 0;
  };

  for (const entry of entries) {
    if (options.source === "upstream" && entry.kind !== "delete") {
      if (alreadyApplied(db, entry)) continue;
    }
    const blockingRoot = readOnlyRootFor(db, entry.path);
    if (blockingRoot !== undefined) {
      skipped.push({
        path: entry.path,
        mountRoot: blockingRoot,
        op: entry.kind === "delete" ? "delete" : "write",
        reason: "read-only",
      });
      continue;
    }
    if (options.keepUnpushed === true && isSupersededByHost(db, entry, options.backend)) continue;
    if (throughSymlink(db, entry) === "skip") {
      applied++;
      continue;
    }
    const bytes = applyEntry(db, entry, objects, options);
    applied++;
    bytesInBatch += bytes;
    pathsInBatch++;
    if (bytesInBatch >= maxBytes || pathsInBatch >= maxPaths) flush();
  }

  // See applyChanges() for why pushRev never advances locally here.
  return { applied, skipped };
}

// Apply one entry and return the file bytes it wrote. An upstream apply
// records its revs as that backend's origin in the same synchronous
// step, so no concurrent local write can be mistaken for it.
function applyEntry(
  db: Database,
  entry: ChangeEntry,
  objects: Map<string, Uint8Array>,
  options: ApplyOptions,
): number {
  const before = currentRev(db);
  let bytes = 0;
  if (entry.kind === "delete") {
    try {
      rm(db, entry.path, { recursive: true, force: true });
    } catch (error) {
      // Already gone is no error here, and a path that may not go stays. A store
      // that failed is one: going on would keep a deleted file for good.
      if (!isWorkspaceError(error)) throw error;
      console.error(`[sync] a path the other side deleted stays: ${error.code}`);
    }
  } else if (entry.kind === "dir") {
    applyDirectoryEntry(db, entry);
  } else {
    // A folder renamed or removed here still holds what the backend made in it.
    if (options.keepUnpushed === true) restoreParents(db, entry);
    bytes = applyLeafEntry(db, entry, objects);
  }
  if (options.source === "upstream") recordUpstreamOrigin(db, before, options.backend);
  return bytes;
}

function restoreParents(
  db: Database,
  entry: Exclude<ChangeEntry, { kind: "delete" }>,
): void {
  const { parts } = canonicalizePath(entry.path);
  const parent = `/${parts.slice(0, -1).join("/")}`;
  if (resolveInode(db, parent, { followSymlinks: false }) === null)
    mkdir(db, parent, { mode: 0o755, recursive: true }, () => entry.mtime);
}

function applyLeafEntry(
  db: Database,
  entry: Exclude<ChangeEntry, { kind: "delete" | "dir" }>,
  objects: Map<string, Uint8Array>,
): number {
  if (entry.kind === "symlink") {
    removeReplaceableFinalEntry(db, entry.path, "symlink");
    symlink(db, entry.target, entry.path, () => entry.mtime);
    return 0;
  }
  return applyFileEntry(db, entry, objects);
}

// Link a file entry to staged chunks without loading payload bytes.
// In-memory objects are staged individually before the link. Declared
// sizes are validated without loading payloads; chunk hashes remain
// trusted here, matching stageBlob's existing contract.
//
// Every check runs before removeReplaceableFinalEntry, so a rejected
// entry leaves whatever was already at the path alone. Batches are a
// sequence of independent transactions, so a throw part way through
// does not roll the removal back.
function applyFileEntry(
  db: Database,
  entry: Extract<ChangeEntry, { kind: "file" }>,
  objects: Map<string, Uint8Array>,
): number {
  assertChunkWindows(entry.chunks, entry.path);
  let total = 0;
  for (const c of entry.chunks) {
    total += c.size;
    const staged = stagedBlobSize(db, c.hash);
    if (staged === undefined) {
      const k = hex(c.hash);
      const bytes = objects.get(k);
      if (bytes === undefined) {
        throw new Error(`applyChanges: missing object ${k} for ${entry.path}`);
      }
      assertChunkSize(bytes.byteLength, c.size, c.hash, entry.path);
      stageBlob(db, c.hash, bytes, entry.mtime);
      continue;
    }
    assertChunkSize(staged, c.size, c.hash, entry.path);
  }
  removeReplaceableFinalEntry(db, entry.path, "file");
  const { parts, path: canonical } = canonicalizePath(entry.path);
  linkStagedChunksSync(db, canonical, parts, entry.chunks, { mode: entry.mode }, entry.mtime);
  return total;
}

// Return a staged chunk's size without loading its payload bytes.
// A short byte row is treated as an interrupted write.
function stagedBlobSize(db: Database, hash: Uint8Array): number | undefined {
  return db.one<{ size: number }>(
    `SELECT b.size AS size
       FROM vfs_blobs b
       JOIN vfs_blob_bytes bb ON bb.hash = b.hash
      WHERE b.hash = ?
        AND length(bb.bytes) = b.size`,
    hash,
  )?.size;
}

function assertChunkSize(actual: number, declared: number, hash: Uint8Array, path: string): void {
  if (actual === declared) return;
  throw new Error(
    `applyChanges: chunk ${hex(hash)} for ${path} declares ${declared} bytes but holds ${actual}`,
  );
}

// Compare an entry against the local node graph. Returns true when
// the entry would be a no-op apply: manifest hash + mode (files), mode
// (dirs), or mode + symlink target (symlinks) already matches.
function alreadyApplied(db: Database, entry: Exclude<ChangeEntry, { kind: "delete" }>): boolean {
  if (parentIsSymlink(db, entry.path)) return false;
  const live = resolveInode(db, entry.path, { followSymlinks: false });
  if (live === null) return false;

  if (entry.kind === "file") {
    if (live.type !== "file" || (live.mode & 0o7777) !== (entry.mode & 0o7777))
      return false;
    const row = db.one<{ manifest_hash: Uint8Array | null }>(
      "SELECT manifest_hash FROM vfs_nodes WHERE inode = ?",
      live.inode,
    );
    if (!row?.manifest_hash) return false;
    const wanted = computeManifestHash(entry.chunks);
    return uint8Equal(row.manifest_hash, wanted);
  }
  if (entry.kind === "dir") {
    return live.type === "dir" && (live.mode & 0o7777) === (entry.mode & 0o7777);
  }
  // symlink
  return (
    live.type === "symlink" &&
    live.linkTarget === entry.target &&
    (live.mode & 0o7777) === (entry.mode & 0o7777)
  );
}

function uint8Equal(a: Uint8Array, b: Uint8Array): boolean {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}
