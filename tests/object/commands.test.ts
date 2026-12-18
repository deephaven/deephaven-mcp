import { expect, test } from "bun:test";
import { join } from "node:path";
import { CLI, run, tempDir } from "../helpers.ts";

/** Runs `dh` from source with an empty config: no profile, no server. */
async function dh(args: string[]) {
  const tmp = await tempDir("dh-object-test-");
  return await run([...CLI, ...args], {
    DH_CLI_CONFIG_DIR: join(tmp, "cli"),
    DH_CLI_AUTO_UPDATE: "off",
    DH_CLI_PROFILE: "",
    DH_CLI_SERVER: "",
  });
}

test("api-4: help and argument errors need no server or plugin runtime", async () => {
  const help = await dh(["object", "table", "--help"]);
  expect(help.code).toBe(0);
  expect(help.stdout).toContain("Usage: dh object table [options] <object-id>");
  expect(help.stdout).toContain("--reverse");
  expect(help.stdout).toContain("--console <shortcode-or-id>");

  const bad = await dh(["object", "table", "t", "--bogus", "-o", "json"]);
  expect(bad.code).toBe(2);
  expect(JSON.parse(bad.stderr)).toMatchObject({ code: "usage" });

  const detail = await dh(["object", "detail", "--help"]);
  expect(detail.code).toBe(0);
  // Every view's options are taken, but not listed as detail's own.
  expect(detail.stdout).not.toContain("--reverse   ");
});

test("obj-5: an unknown view lists the views there are", async () => {
  const out = await dh(["object", "heatmap", "my_tbl"]);
  expect(out.code).toBe(2);
  expect(out.stderr).toContain("No dh object view heatmap");
  expect(out.stderr).toContain("Views: `table`");
});

test("api-2: dh agents lists dh object and the plugin error codes", async () => {
  const out = await dh(["agents", "-o", "json"]);
  expect(out.code).toBe(0);
  const manifest = JSON.parse(out.stdout);
  const object = manifest.commands.find(
    (c: { command: string }) => c.command === "dh object",
  );
  expect(object.commands.map((c: { command: string }) => c.command)).toEqual([
    "dh object detail",
    "dh object table",
  ]);
  const codes = manifest.errors.map((e: { code: string }) => e.code);
  for (const code of [
    "usage",
    "not_found",
    "conflict",
    "permission_denied",
    "plugin_failed",
  ]) {
    expect(codes).toContain(code);
  }
});
