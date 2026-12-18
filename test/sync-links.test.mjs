import assert from "node:assert/strict";
import { test } from "node:test";
import {
  Database,
  initializeSchema,
  SQLiteWorkspaceProvider,
} from "../vendor/dofs/src/index.ts";
import { applyChangesSync } from "../vendor/dofs/src/sync/apply.ts";
import { materialiseChange } from "../vendor/dofs/src/sync/changes.ts";
import { SQLiteTestStorage } from "../vendor/dofs/src/testing.ts";
import { createSyncServer } from "../vendor/rpc/src/server.ts";
import { pushOnce } from "../vendor/rpc/src/sync-driver.ts";

/** One SQLite-backed store, served the way computerd serves its own. */
function peer() {
  const db = new Database(new SQLiteTestStorage());
  initializeSchema(db, () => 1000);
  return {
    db,
    rpc: createSyncServer(db),
    fs: new SQLiteWorkspaceProvider(db, { now: () => 1 }),
  };
}

const text = (fs, path) => new TextDecoder().decode(fs.readFileSync(path));

/** A machine whose folder holds `docs -> important`, as computerd reads it. */
function machineWithLink() {
  const machine = peer();
  machine.fs.mkdirSync("/w/important", { recursive: true });
  machine.fs.writeFileSync("/w/important/keep.txt", "keep\n");
  machine.fs.symlinkSync("important", "/w/docs");
  return machine;
}

test("a replayed delete of a file under what is now a link keeps the target", () => {
  const machine = machineWithLink();
  // A peer that once held a copy of the target at docs/ sends its delete again.
  applyChangesSync(
    machine.db,
    [{ kind: "delete", rev: 5, path: "/w/docs/keep.txt" }],
    new Map(),
    { source: "upstream" },
  );
  assert.equal(text(machine.fs, "/w/important/keep.txt"), "keep\n");
  assert.equal(machine.fs.lstatSync("/w/docs").isSymbolicLink(), true);
});

test("a file a peer holds in a real folder never writes through a link here", async () => {
  const host = peer();
  host.fs.mkdirSync("/w/docs", { recursive: true });
  host.fs.writeFileSync("/w/docs/keep.txt", "the host's own\n");
  const machine = machineWithLink();
  await pushOnce(host.db, machine.rpc, "machine");
  assert.equal(text(machine.fs, "/w/important/keep.txt"), "keep\n");
  assert.equal(machine.fs.lstatSync("/w/docs").isDirectory(), true);
  assert.equal(text(machine.fs, "/w/docs/keep.txt"), "the host's own\n");
});

test("a deleted path under a link is offered as a delete, never as the target's file", () => {
  const host = peer();
  host.fs.mkdirSync("/w/important", { recursive: true });
  host.fs.writeFileSync("/w/important/keep.txt", "keep\n");
  host.fs.mkdirSync("/w/docs");
  host.fs.writeFileSync("/w/docs/keep.txt", "keep\n");
  host.fs.unlinkSync("/w/docs/keep.txt");
  host.fs.rmdirSync("/w/docs");
  host.fs.symlinkSync("important", "/w/docs");
  assert.equal(materialiseChange(host.db, "/w/docs/keep.txt")?.kind, "delete");
});
