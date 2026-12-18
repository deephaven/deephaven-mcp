import { beforeAll, describe, expect, test } from "bun:test";
import { join } from "node:path";
import { binaryName, build } from "../../scripts/build.ts";
import { PLATFORM } from "../../src/updater.ts";
import { CLI, run, tempDir } from "../helpers.ts";

// Against a real Community server with a PSK, e.g.
//   docker run --rm -p 10123:10000 -e START_OPTS="-Dauthentication.psk=<psk>" ghcr.io/deephaven/server
// DH_TEST_DHC_PSK_URL=localhost:10123 DH_TEST_DHC_PSK=<psk> bun test tests/object/live.test.ts
const PSK_URL = process.env.DH_TEST_DHC_PSK_URL ?? "";
const PSK = process.env.DH_TEST_DHC_PSK ?? "";
const LIVE = Boolean(PSK_URL && PSK);

const SCRIPT = `
from deephaven import empty_table
obj_small = empty_table(3).update(["Symbol = new String[]{\`AAPL\`, \`MSFT\`, \`GOOG\`}[i]", "Price = new double[]{189.42, 411.1, 176.85}[i]"])
obj_prices = empty_table(1000).update(["Seq = i", "Price = 100 + i * 0.25"])
obj_wide = empty_table(2).update([f"C{c} = i * {c}" for c in range(42)])
from deephaven.plot.figure import Figure
obj_fig = Figure().plot_xy(series_name="s", t=obj_small, x="Price", y="Price").show()
`;

let env: Record<string, string>;

async function dh(args: string[], cli = CLI) {
  return await run([...cli, ...args], env);
}

beforeAll(async () => {
  if (!LIVE) return;
  const tmp = await tempDir("dh-object-live-");
  env = {
    DH_CLI_CONFIG_DIR: join(tmp, "cli"),
    DH_CLI_AUTO_UPDATE: "off",
    DH_CLI_PROFILE: "",
    DH_CLI_SERVER: "",
    TEST_PSK: PSK,
  };
  const login = await dh([
    "auth",
    "login",
    `http://${PSK_URL}`,
    "--method",
    "psk",
    "--psk-env",
    "TEST_PSK",
    "--default",
    "--no-prompt",
  ]);
  expect(login.code, login.stderr).toBe(0);
  const exec = await dh(["exec", "-c", SCRIPT]);
  expect(exec.code, exec.stderr).toBe(0);
});

describe.skipIf(!LIVE)("dh object on a real server", () => {
  test("obj-1: lists objects with their views, or type", async () => {
    const human = await dh(["object"]);
    expect(human.code, human.stderr).toBe(0);
    expect(human.stdout).toContain("obj_small:table\n");
    expect(human.stdout).toContain("obj_fig:Figure\n");

    const json = await dh(["object", "-o", "json"]);
    const objects = JSON.parse(json.stdout);
    expect(objects).toContainEqual({
      name: "obj_small",
      type: "Table",
      views: ["table"],
    });
    expect(objects.find((o: { name: string }) => o.name === "obj_fig")).toEqual(
      { name: "obj_fig", type: "Figure", views: [] },
    );

    const alias = await dh(["console", "object", "-o", "json"]);
    expect(JSON.parse(alias.stdout)).toEqual(objects);
  });

  test("obj-2: shows tables, reversed and over the limits", async () => {
    const small = await dh(["object", "table", "obj_small"]);
    expect(small.stdout).toBe(
      [
        "| Symbol | Price  |",
        "| ------ | ------ |",
        "| AAPL   | 189.42 |",
        "| MSFT   | 411.1  |",
        "| GOOG   | 176.85 |",
        "Returned 3 of 3 rows.",
        "",
      ].join("\n"),
    );
    const reversed = await dh(["object", "table", "obj_small", "--reverse"]);
    expect(reversed.stdout.split("\n")[2]).toBe("| GOOG   | 176.85 |");

    const prices = await dh(["object", "table", "obj_prices", "--reverse"]);
    const lines = prices.stdout.trimEnd().split("\n");
    expect(lines[2]).toBe("| 999 | 349.75 |");
    expect(lines[12]).toBe("| ... 980 rows omitted ... |");
    expect(lines.at(-1)).toBe("Returned 20 of 1000 rows.");

    const wide = await dh(["object", "table", "obj_wide", "-o", "json"]);
    expect(JSON.parse(wide.stdout)).toMatchObject({
      item_ranges: [{ start: 0, end: 2 }],
      total_fields: 42,
      omitted_fields: 22,
      is_complete: false,
    });
  });

  test("obj-3: detail runs the one view, or shows only the type", async () => {
    const table = await dh(["object", "detail", "obj_small", "--reverse"]);
    expect(table.stdout).toBe(
      [
        "type: Table",
        "",
        "| Symbol | Price  |",
        "| ------ | ------ |",
        "| GOOG   | 176.85 |",
        "| MSFT   | 411.1  |",
        "| AAPL   | 189.42 |",
        "Returned 3 of 3 rows.",
        "",
        "More options: `dh object table --help`",
        "",
      ].join("\n"),
    );
    const json = await dh(["object", "detail", "obj_small", "-o", "json"]);
    expect(JSON.parse(json.stdout)).toMatchObject({
      type: "Table",
      views: ["table"],
      output: { total_items: 3 },
    });
    const fig = await dh(["object", "detail", "obj_fig"]);
    expect(fig.stdout).toBe("type: Figure\n");
    const figJson = await dh(["object", "detail", "obj_fig", "-o", "json"]);
    expect(JSON.parse(figJson.stdout)).toEqual({
      type: "Figure",
      views: [],
      output: null,
    });
  });

  test("obj-5: errors", async () => {
    const cases: [string[], number, string][] = [
      [["object", "table", "obj_nope"], 2, "✖ No object obj_nope"],
      [["object", "table", "obj_fig"], 2, "Use `dh object detail obj_fig`."],
      [
        ["object", "table", "obj_small/table:1"],
        2,
        "The table view has no resolver",
      ],
      [
        ["object", "table", "obj_small/1"],
        2,
        "Segment `1` isn't `<view>:<locator>`",
      ],
    ];
    for (const [args, code, message] of cases) {
      const out = await dh(args);
      expect(out.code).toBe(code);
      expect(out.stderr).toContain(message);
    }
  });

  test("the compiled dh runs the built-in table plugin", async () => {
    const dir = await tempDir("dh-object-build-");
    await build(dir);
    const binary = [join(dir, binaryName(PLATFORM))];
    const out = await dh(["object", "table", "obj_small"], binary);
    expect(out.code, out.stderr).toBe(0);
    expect(out.stdout.split("\n")[2]).toBe("| AAPL   | 189.42 |");
  }, 120_000);
});
