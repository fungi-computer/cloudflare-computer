import assert from "node:assert/strict";
import { test } from "node:test";
import {
  Database,
  initializeSchema,
  SQLiteWorkspaceProvider,
} from "../vendor/dofs/src/index.ts";
import { rename } from "../vendor/dofs/src/fs/rename.ts";
import { rm } from "../vendor/dofs/src/fs/rm.ts";
import { SQLiteTestStorage } from "../vendor/dofs/src/testing.ts";
import { createSyncServer } from "../vendor/rpc/src/server.ts";
import {
  pullOnce,
  pushOnce,
  reconcileWatermarks,
} from "../vendor/rpc/src/sync-driver.ts";

/** One SQLite-backed store, served the way computerd serves its own. */
function peer() {
  const storage = new SQLiteTestStorage();
  const db = new Database(storage);
  initializeSchema(db, () => 1000);
  return {
    db,
    rpc: createSyncServer(db),
    fs: new SQLiteWorkspaceProvider(db, { now: () => 1 }),
  };
}

const text = (fs, path) => new TextDecoder().decode(fs.readFileSync(path));

test("a host push never returns a pulled file over the backend's newer write", async () => {
  const host = peer();
  const container = peer();
  container.fs.writeFileSync("/log", "1\n");
  await pullOnce(host.db, container.rpc, "container");
  assert.equal(text(host.fs, "/log"), "1\n");
  // The container appends after the host pulled; the host's next command
  // bracket pushes before it pulls again.
  container.fs.writeFileSync("/log", "1\n2\n");
  await pushOnce(host.db, container.rpc, "container");
  assert.equal(text(container.fs, "/log"), "1\n2\n");
  await pullOnce(host.db, container.rpc, "container");
  assert.equal(text(host.fs, "/log"), "1\n2\n");
});

test("a host write after the pull still reaches the backend", async () => {
  const host = peer();
  const container = peer();
  container.fs.writeFileSync("/log", "1\n");
  await pullOnce(host.db, container.rpc, "container");
  host.fs.writeFileSync("/log", "host\n");
  await pushOnce(host.db, container.rpc, "container");
  assert.equal(text(container.fs, "/log"), "host\n");
});

test("a file pulled from one backend still reaches another", async () => {
  const host = peer();
  const first = peer();
  const second = peer();
  first.fs.writeFileSync("/log", "1\n");
  await pullOnce(host.db, first.rpc, "first");
  await pushOnce(host.db, second.rpc, "second");
  assert.equal(text(second.fs, "/log"), "1\n");
});

test("a backend that lost its store is rebuilt with the files it produced", async () => {
  const host = peer();
  const container = peer();
  container.fs.writeFileSync("/log", "1\n");
  await pullOnce(host.db, container.rpc, "container");
  host.fs.writeFileSync("/other", "x");
  await pushOnce(host.db, container.rpc, "container");
  // computerd restarts with an empty process-lifetime store.
  const restarted = peer();
  await reconcileWatermarks(host.db, restarted.rpc, "container");
  await pushOnce(host.db, restarted.rpc, "container");
  assert.equal(text(restarted.fs, "/log"), "1\n");
  assert.equal(text(restarted.fs, "/other"), "x");
});

test("an echo-only push still lets a restarted backend be detected and rebuilt", async () => {
  const host = peer();
  const container = peer();
  container.fs.writeFileSync("/log", "1\n");
  await pullOnce(host.db, container.rpc, "container");
  await pushOnce(host.db, container.rpc, "container");
  await pullOnce(host.db, container.rpc, "container");
  const restarted = peer();
  const reset = await reconcileWatermarks(host.db, restarted.rpc, "container");
  assert.equal(reset.pushRevReset, true);
  await pushOnce(host.db, restarted.rpc, "container");
  assert.equal(text(restarted.fs, "/log"), "1\n");
});

/** A host and backend that agree on `/log`, then a daemon that died and its successor. */
async function diedWithHalfAFile(half = "ne") {
  const host = peer();
  const first = peer();
  host.fs.writeFileSync("/log", "old\n");
  await pushOnce(host.db, first.rpc, "local");
  await pullOnce(host.db, first.rpc, "local");
  host.fs.writeFileSync("/log", "new\n");
  await pushOnce(host.db, first.rpc, "local");
  // The daemon dies in its write. The next one fills an empty store from disk.
  const next = peer();
  next.fs.writeFileSync("/log", half);
  next.fs.writeFileSync("/made-in-folder", "mine\n");
  return { host, next };
}

for (const [what, half] of [
  ["parts of a file", "ne"],
  ["an empty file, as a power cut can", ""],
])
  test(`a pull never takes ${what} from a daemon that started over`, async () => {
    const { host, next } = await diedWithHalfAFile(half);
    await pullOnce(host.db, next.rpc, "local");
    assert.equal(text(host.fs, "/log"), "new\n");
    assert.equal(text(next.fs, "/log"), "new\n");
    assert.equal(text(host.fs, "/made-in-folder"), "mine\n");
    // Nothing stays blocked: a later edit there is saved as usual.
    next.fs.writeFileSync("/log", "edited later\n");
    await pullOnce(host.db, next.rpc, "local");
    assert.equal(text(host.fs, "/log"), "edited later\n");
  });

test("a pull takes what a backend made before it ever had our files", async () => {
  const host = peer();
  host.fs.writeFileSync("/log", "old\n");
  const container = peer();
  container.fs.writeFileSync("/log", "made there\n");
  await pullOnce(host.db, container.rpc, "container");
  assert.equal(text(host.fs, "/log"), "made there\n");
});

test("a daemon that died in the very first push is owed it too", async () => {
  const host = peer();
  host.fs.writeFileSync("/log", "the whole saved file");
  const { rpc } = peer();
  const dying = {
    hasObjects: (hashes) => rpc.hasObjects(hashes),
    pushObjects: (objects) => rpc.pushObjects(objects),
    push: () => Promise.reject(new Error("the daemon died")),
  };
  await assert.rejects(pushOnce(host.db, dying, "container"), /daemon died/u);
  const restarted = peer();
  restarted.fs.writeFileSync("/log", "the wh");
  await reconcileWatermarks(host.db, restarted.rpc, "container");
  await pullOnce(host.db, restarted.rpc, "container");
  assert.equal(text(host.fs, "/log"), "the whole saved file");
  assert.equal(text(restarted.fs, "/log"), "the whole saved file");
});

test("a reset push that fails saves nothing, says why, and is owed until it works", async () => {
  const { host, next } = await diedWithHalfAFile();
  const broken = {
    fetchChanges: (input) => next.rpc.fetchChanges(input),
    hasObjects: (hashes) => next.rpc.hasObjects(hashes),
    pushObjects: (objects) => next.rpc.pushObjects(objects),
    push: () => Promise.reject(new Error("no space for the store")),
  };
  for (const attempt of ["first", "second"]) {
    await assert.rejects(
      pullOnce(host.db, broken, "local"),
      (error) =>
        /could not be put back.*no space for the store/u.test(error.message) &&
        error.cause.message === "no space for the store",
      attempt,
    );
    assert.equal(text(host.fs, "/log"), "new\n", attempt);
  }
  // A new connection to the same daemon owes the push still.
  await reconcileWatermarks(host.db, next.rpc, "local");
  await pullOnce(host.db, next.rpc, "local");
  assert.equal(text(host.fs, "/log"), "new\n");
  assert.equal(text(next.fs, "/log"), "new\n");
});

test("a pull whose delete fails in the host's storage is not taken for done", async () => {
  const host = peer();
  const container = peer();
  container.fs.writeFileSync("/gone", "old\n");
  await pullOnce(host.db, container.rpc, "container");
  container.fs.unlinkSync("/gone");
  container.fs.writeFileSync("/later", "new\n");

  // The storage has no room for the record of a delete.
  host.db.run(`CREATE TRIGGER no_room BEFORE DELETE ON vfs_dirents
    BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END`);
  await assert.rejects(
    pullOnce(host.db, container.rpc, "container"),
    /database or disk is full/u,
  );

  host.db.run("DROP TRIGGER no_room");
  await pullOnce(host.db, container.rpc, "container");
  assert.equal(host.fs.existsSync("/gone"), false);
  assert.equal(text(host.fs, "/later"), "new\n");
});

const synced = async () => {
  const host = peer();
  host.fs.mkdirSync("/w/d", { recursive: true });
  host.fs.writeFileSync("/w/f", "old");
  host.fs.writeFileSync("/w/g", "old g");
  host.fs.writeFileSync("/w/d/a", "old a");
  return { host, container: peer() };
};

/** The backend applies what it is sent, and its answer never arrives. */
const answerLost = (rpc) => ({
  watermarks: () => rpc.watermarks(),
  hasObjects: (hashes) => rpc.hasObjects(hashes),
  pushObjects: (objects) => rpc.pushObjects(objects),
  push: async (input) => {
    await rpc.push(input);
    throw new Error("connection lost");
  },
});

for (const reconnects of [true, false])
  for (const attempts of [1, 2])
    test(`writes made after a first push whose answer was lost survive the pull (${String(attempts)} attempt(s), ${reconnects ? "reconnected" : "same connection"})`, async () => {
      const { host, container } = await synced();
      await assert.rejects(
        pushOnce(host.db, answerLost(container.rpc), "container"),
      );
      host.fs.writeFileSync("/w/f", "new");
      host.fs.unlinkSync("/w/g");
      // The retry never reaches the backend, which still holds the first.
      if (attempts === 2)
        await assert.rejects(
          pushOnce(
            host.db,
            {
              ...answerLost(container.rpc),
              push: () => Promise.reject(new Error("connection lost")),
            },
            "container",
          ),
        );
      if (reconnects)
        await reconcileWatermarks(host.db, container.rpc, "container");
      await pullOnce(host.db, container.rpc, "container");
      await pushOnce(host.db, container.rpc, "container");
      for (const side of [host, container]) {
        assert.equal(text(side.fs, "/w/f"), "new");
        assert.equal(side.fs.existsSync("/w/g"), false);
      }
    });

test("an edit pulled from a member's machine survives the hosted backend's pull", async () => {
  const { host, container } = await synced();
  const machine = peer();
  await pushOnce(host.db, machine.rpc, "machine");
  await pullOnce(host.db, machine.rpc, "machine");
  await pushOnce(host.db, container.rpc, "container");
  machine.fs.writeFileSync("/w/f", "member edit");
  await pullOnce(host.db, machine.rpc, "machine");
  await pullOnce(host.db, container.rpc, "container");
  assert.equal(text(host.fs, "/w/f"), "member edit");
  await pushOnce(host.db, container.rpc, "container");
  assert.equal(text(container.fs, "/w/f"), "member edit");
});

test("a file the backend made in a folder renamed here is kept", async () => {
  const { host, container } = await synced();
  await pushOnce(host.db, container.rpc, "container");
  await pullOnce(host.db, container.rpc, "container");
  container.fs.writeFileSync("/w/d/made", "guest");
  host.fs.renameSync("/w/d", "/w/d2");
  await pullOnce(host.db, container.rpc, "container");
  await pushOnce(host.db, container.rpc, "container");
  await pullOnce(host.db, container.rpc, "container");
  for (const side of [host, container]) {
    assert.equal(text(side.fs, "/w/d/made"), "guest");
    assert.equal(text(side.fs, "/w/d2/a"), "old a");
    assert.equal(side.fs.existsSync("/w/d/a"), false);
  }
});

test("a file the backend made again after it was deleted is kept when its folder is renamed", async () => {
  const { host, container } = await synced();
  await pushOnce(host.db, container.rpc, "container");
  await pullOnce(host.db, container.rpc, "container");
  host.fs.unlinkSync("/w/d/a");
  await pushOnce(host.db, container.rpc, "container");
  await pullOnce(host.db, container.rpc, "container");
  container.fs.writeFileSync("/w/d/a", "made again");
  host.fs.renameSync("/w/d", "/w/d2");
  await pullOnce(host.db, container.rpc, "container");
  await pushOnce(host.db, container.rpc, "container");
  await pullOnce(host.db, container.rpc, "container");
  for (const side of [host, container])
    assert.equal(text(side.fs, "/w/d/a"), "made again");
});

const names = (fs, path) => fs.readdirSync(path).map(String).sort();
/** Every file and folder under `/workspace`, with each file's text. */
function tree(fs, path = "/workspace") {
  return names(fs, path).flatMap((name) => {
    const at = `${path}/${name}`;
    return fs.statSync(at).isDirectory()
      ? [`${at}/`, ...tree(fs, at)]
      : [`${at}=${text(fs, at)}`];
  });
}

const gone = {
  removed: ({ db }) => rm(db, "/workspace/a", { recursive: true }),
  renamed: ({ db }) => rename(db, "/workspace/a", "/workspace/moved"),
};
for (const [how, change] of Object.entries(gone)) {
  for (const first of ["push", "pull"]) {
    test(`a file saved here in a folder the backend ${how} converges, ${first} first`, async () => {
      const host = peer();
      const container = peer();
      host.fs.mkdirSync("/workspace/a/b", { recursive: true });
      host.fs.writeFileSync("/workspace/a/old", "old");
      await pushOnce(host.db, container.rpc, "container");
      await pullOnce(host.db, container.rpc, "container");
      change(container);
      host.fs.writeFileSync("/workspace/a/b/new", "new");
      if (first === "pull") await pullOnce(host.db, container.rpc, "container");
      await pushOnce(host.db, container.rpc, "container");
      await pullOnce(host.db, container.rpc, "container");
      assert.deepEqual(tree(host.fs), tree(container.fs));
      assert.equal(text(container.fs, "/workspace/a/b/new"), "new");
      assert.ok(!tree(host.fs).includes("/workspace/a/old=old"));
      if (how === "renamed")
        assert.equal(text(host.fs, "/workspace/moved/old"), "old");
      // Nothing is left that a later save would trip over.
      await pushOnce(host.db, container.rpc, "container");
      await pullOnce(host.db, container.rpc, "container");
      assert.deepEqual(tree(host.fs), tree(container.fs));
    });
  }
}
