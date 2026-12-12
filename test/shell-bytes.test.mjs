import assert from "node:assert/strict";
import { test } from "node:test";
import { Bash } from "just-bash-shell-bundle";
import { WorkspaceFsAdapter } from "../src/backends/worker-shell/adapter.ts";
import {
  Database,
  initializeSchema,
  WorkspaceFilesystem,
} from "../vendor/dofs/src/index.ts";
import { SQLiteTestStorage } from "../vendor/dofs/src/testing.ts";

// Match the host stub's expected-miss methods over the real Workspace store.
class ShellFilesystem extends WorkspaceFilesystem {
  async statOrNull(path) {
    try {
      return await this.stat(path);
    } catch (error) {
      if (error.code === "ENOENT") return null;
      throw error;
    }
  }

  async exists(path) {
    return (await this.statOrNull(path)) !== null;
  }
}

async function workspace(t) {
  const storage = new SQLiteTestStorage();
  t.after(() => storage.close());
  const db = new Database(storage);
  initializeSchema(db, () => 1);
  const fs = new ShellFilesystem(db);
  await fs.mkdir("/workspace");
  const adapter = new WorkspaceFsAdapter(fs);
  // Production's shell bundle uses this same just-bash release and adapter.
  const bash = new Bash({
    fs: adapter,
    cwd: "/workspace",
    defenseInDepth: { enabled: false },
  });
  return { fs, adapter, bash };
}

const allBytes = Uint8Array.from({ length: 256 }, (_, index) => index);

test("byte stdin round-trips through shell input and output redirects", async (t) => {
  const { adapter, bash } = await workspace(t);
  const result = await bash.exec("cat > input; cat < input > output", {
    stdin: Buffer.from(allBytes).toString("latin1"),
    stdinKind: "bytes",
  });
  assert.equal(result.exitCode, 0, result.stderr);
  assert.deepEqual(await adapter.readFileBuffer("/workspace/output"), allBytes);
});

test("cat redirects every byte unchanged into the Workspace", async (t) => {
  const { fs, adapter, bash } = await workspace(t);
  await fs.writeFile("/workspace/image.png", allBytes);
  const result = await bash.exec("cat image.png > copy.png");
  assert.equal(result.exitCode, 0, result.stderr);
  assert.deepEqual(await adapter.readFileBuffer("/workspace/copy.png"), allBytes);
});

test("binary command output survives overwrite and append redirects", async (t) => {
  const { fs, adapter, bash } = await workspace(t);
  await fs.writeFile("/workspace/encoded", Buffer.from(allBytes).toString("base64"));
  const result = await bash.exec(
    "base64 -d encoded > output; base64 -d encoded >> output",
  );
  assert.equal(result.exitCode, 0, result.stderr);
  assert.deepEqual(
    await adapter.readFileBuffer("/workspace/output"),
    Uint8Array.from([...allBytes, ...allBytes]),
  );
});

test("Unicode text still becomes UTF-8 bytes through both redirects", async (t) => {
  const { adapter, bash } = await workspace(t);
  const result = await bash.exec("printf 'café 🍄' > text; printf '日本語' >> text");
  assert.equal(result.exitCode, 0, result.stderr);
  assert.deepEqual(
    await adapter.readFileBuffer("/workspace/text"),
    new TextEncoder().encode("café 🍄日本語"),
  );
});

test("adapter writes honor encoding objects and preserve Uint8Array content", async (t) => {
  const { adapter } = await workspace(t);
  await adapter.writeFile("/workspace/output", Buffer.from(allBytes).toString("hex"), {
    encoding: "hex",
  });
  await adapter.appendFile("/workspace/output", Buffer.from(allBytes).toString("base64"), {
    encoding: "base64",
  });
  await adapter.appendFile("/workspace/output", allBytes, "utf8");
  assert.deepEqual(
    await adapter.readFileBuffer("/workspace/output"),
    Uint8Array.from([...allBytes, ...allBytes, ...allBytes]),
  );
});
