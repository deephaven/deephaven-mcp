import { expect, it } from "bun:test";
import { join, resolve } from "node:path";
import { run, tempDir, WINDOWS } from "../helpers.ts";

const ENTRY = resolve(import.meta.dir, "../fixtures/plugins/sandbox-main.ts");

it(
  "sandbox-11: a compiled binary runs a plugin with no files beside it",
  async () => {
    const dir = await tempDir("dh-sandbox-");
    const binary = join(dir, WINDOWS ? "sandbox.exe" : "sandbox");
    const built = await run([
      process.execPath,
      "build",
      "--compile",
      ENTRY,
      "--outfile",
      binary,
    ]);
    expect(built.code, built.stderr).toBe(0);

    const ran = await run([binary]);
    expect(ran.code, ran.stderr).toBe(0);
    expect(JSON.parse(ran.stdout)).toEqual({ sum: 5, global: "undefined" });
  },
  { timeout: 60_000 },
);
