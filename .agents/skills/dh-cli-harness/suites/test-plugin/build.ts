#!/usr/bin/env bun
/**
 * Builds the fixture plugin into a local package directory for
 * DH_CLI_PLUGIN_PACKAGES. Usage: build.ts <out dir>
 */
import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { buildPlugin } from "@deephaven/cli-plugin/build";

const [out] = process.argv.slice(2);
if (!out) {
  console.error("Usage: build.ts <out dir>");
  process.exit(2);
}
const pkg = { name: "@dh-cli-harness/test-plugin", version: "0.0.0" };
const { spec, module } = await buildPlugin(
  resolve(import.meta.dir, "index.ts"),
  pkg,
);
const dir = resolve(out);
await mkdir(join(dir, "dist/cli"), { recursive: true });
await writeFile(join(dir, "dist/cli/index.js"), module);
await writeFile(
  join(dir, "dist/cli/plugin.json"),
  `${JSON.stringify(spec, null, 2)}\n`,
);
await writeFile(
  join(dir, "package.json"),
  `${JSON.stringify({ ...pkg, deephaven: { cli: { spec: "dist/cli/plugin.json" } } }, null, 2)}\n`,
);
console.log(dir);
