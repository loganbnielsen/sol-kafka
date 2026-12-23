import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";

interface NpmNode {
  version?: string;
  dependencies?: Record<string, NpmNode>;
}

function versionsOf(tree: NpmNode, name: string, found: string[] = []): string[] {
  for (const [dependency, node] of Object.entries(tree.dependencies ?? {})) {
    if (dependency === name && typeof node.version === "string") found.push(node.version);
    versionsOf(node, name, found);
  }
  return found;
}

test("the resolved dependency tree carries one @sol-fab/obs at the 0.5 line", () => {
  const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
  const npm = spawnSync("npm", ["ls", "@sol-fab/obs", "--all", "--json"], {
    cwd: root,
    encoding: "utf8",
    shell: process.platform === "win32",
  });
  if (npm.status !== 0) {
    assert.fail(`npm ls @sol-fab/obs failed (${npm.status}): ${npm.stderr}`);
  }
  const versions = versionsOf(JSON.parse(npm.stdout) as NpmNode, "@sol-fab/obs");
  assert.equal(
    versions.length,
    1,
    `expected one @sol-fab/obs copy, found ${versions.join(", ") || "none"}`,
  );
  assert.match(versions[0], /^0\.5\.\d+$/, "the resolved @sol-fab/obs is not from the 0.5 line");
});
