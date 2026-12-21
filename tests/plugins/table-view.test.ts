import { afterEach, describe, expect, it } from "bun:test";
import type { dh } from "@deephaven/jsapi-types";
import { CommandLifecycle } from "../../src/cli/lifecycle.ts";
import { builtinPlugins } from "../../src/plugins/builtins.ts";
import { ViewRegistry } from "../../src/plugins/registry.ts";
import { type OptionValues, ViewRunner } from "../../src/plugins/views.ts";

interface FakeColumn {
  name: string;
  type: string;
}

/** A stand-in for a table: `cell(row, column)` gives each value. */
function fakeTable(
  columns: FakeColumn[],
  size: number,
  cell: (row: number, column: FakeColumn) => unknown,
) {
  let viewport = { first: 0, last: -1 };
  const table = {
    columns,
    size,
    viewports: [] as { first: number; last: number; columns: string[] }[],
    closed: 0,
    setViewport(first: number, last: number, shown: FakeColumn[]) {
      viewport = { first, last };
      table.viewports.push({ first, last, columns: shown.map((c) => c.name) });
      return { close: () => table.closed++ };
    },
    async getViewportData() {
      const rows = [];
      for (let r = viewport.first; r <= viewport.last; r++) {
        rows.push({ get: (c: FakeColumn) => cell(r, c) });
      }
      return { offset: viewport.first, rows };
    },
    close() {},
  };
  return table;
}

let lifecycle: CommandLifecycle;

afterEach(async () => {
  await lifecycle?.cleanup();
});

async function show(
  table: ReturnType<typeof fakeTable>,
  options: OptionValues = {},
  json = false,
) {
  lifecycle = new CommandLifecycle();
  const registry = new ViewRegistry(
    builtinPlugins().map((p) => ({ ...p, builtin: true })),
  );
  const view = registry.get("table");
  if (!view) throw new Error("no table view");
  const runner = new ViewRunner(registry, lifecycle, {
    name: "p",
    server: "http://localhost",
    kind: "community",
    user: "u",
  });
  return await runner.show(
    view,
    {
      name: "t",
      id: "t",
      type: "Table",
      value: table as unknown as dh.Table,
    },
    options,
    json,
  );
}

const SYMBOLS = ["AAPL", "MSFT", "GOOG"];
const PRICES = [189.42, 411.1, 176.85];
const small = () =>
  fakeTable(
    [
      { name: "Symbol", type: "java.lang.String" },
      { name: "Price", type: "double" },
    ],
    3,
    (r, c) => (c.name === "Symbol" ? SYMBOLS[r] : PRICES[r]),
  );

const prices = () =>
  fakeTable(
    [
      { name: "Seq", type: "int" },
      { name: "Price", type: "double" },
    ],
    1000,
    (r, c) => (c.name === "Seq" ? r : 100 + r * 0.25),
  );

describe("obj-2: table", () => {
  it("shows a small table whole as CSV", async () => {
    expect(await show(small())).toEqual({
      lines: [
        "Symbol,Price",
        "AAPL,189.42",
        "MSFT,411.1",
        "GOOG,176.85",
        "",
        "Returned 3 of 3 rows.",
      ],
    });
  });

  it("reverses a small table", async () => {
    const out = await show(small(), { reverse: true });
    expect(out.lines?.slice(1, 4)).toEqual([
      "GOOG,176.85",
      "MSFT,411.1",
      "AAPL,189.42",
    ]);
  });

  it("gives a small table's JSON", async () => {
    expect((await show(small(), {}, true)).json).toEqual({
      columns: [
        { name: "Symbol", type: "java.lang.String" },
        { name: "Price", type: "double" },
      ],
      items: [
        { Symbol: "AAPL", Price: 189.42 },
        { Symbol: "MSFT", Price: 411.1 },
        { Symbol: "GOOG", Price: 176.85 },
      ],
      item_ranges: [{ start: 0, end: 3 }],
      total_items: 3,
      omitted_items: 0,
      total_fields: 2,
      omitted_fields: 0,
      is_complete: true,
    });
  });

  it("shows a long table's first and last 10 rows", async () => {
    const table = prices();
    const lines = (await show(table)).lines ?? [];
    expect(lines).toHaveLength(24);
    expect(lines.slice(0, 3)).toEqual(["Seq,Price", "0,100", "1,100.25"]);
    expect(lines.slice(9, 13)).toEqual([
      "8,102",
      "9,102.25",
      "990,347.5",
      "991,347.75",
    ]);
    expect(lines.slice(-4)).toEqual([
      "999,349.75",
      "",
      "Returned 20 of 1000 rows.",
      "Item ranges: [0,10), [990,1000).",
    ]);
    expect(table.viewports.map((v) => [v.first, v.last])).toEqual([
      [0, 9],
      [990, 999],
    ]);
    expect(table.closed).toBe(1);
  });

  it("reverses before the row limit", async () => {
    const lines = (await show(prices(), { reverse: true })).lines ?? [];
    expect(lines[1]).toBe("999,349.75");
    expect(lines[10]).toBe("990,347.5");
    expect(lines[11]).toBe("9,102.25");
    expect(lines[20]).toBe("0,100");
  });

  it("gives a long table's ranges and counts", async () => {
    const json = (await show(prices(), {}, true)).json ?? {};
    expect(json.item_ranges).toEqual([
      { start: 0, end: 10 },
      { start: 990, end: 1000 },
    ]);
    expect(json).toMatchObject({
      total_items: 1000,
      omitted_items: 980,
      omitted_fields: 0,
      is_complete: false,
    });
    expect(json.items).toHaveLength(20);
  });

  it("quotes, escapes and truncates cells", async () => {
    const values: Record<string, unknown> = {
      Comma: "a,b",
      Quote: 'say "hi"',
      Line: "one\ntwo",
      Empty: "",
      Word: "null",
      Nul: null,
      Long: "x".repeat(50),
    };
    const table = fakeTable(
      Object.keys(values).map((name) => ({ name, type: "java.lang.String" })),
      1,
      (_, c) => values[c.name],
    );
    const lines = (await show(table)).lines ?? [];
    expect(lines[1]).toBe(
      `"a,b","say ""hi""",one\\ntwo,"","null",null,${"x".repeat(39)}…`,
    );
    expect(lines.at(-1)).toBe(
      "Some cells truncated; use --truncate 0 or -o json for full values.",
    );
    const full = (await show(table, { truncate: 0 })).lines ?? [];
    expect(full[1]).toEndWith(`,null,${"x".repeat(50)}`);
    expect(full.at(-1)).toBe("Returned 1 of 1 rows.");
  });

  it("shows a wide table's first and last 10 columns", async () => {
    const columns = Array.from({ length: 42 }, (_, i) => ({
      name: `C${i}`,
      type: "int",
    }));
    const table = fakeTable(columns, 2, (r, c) => r * Number(c.name.slice(1)));
    const lines = (await show(table)).lines ?? [];
    expect(lines[0]).toStartWith("C0,C1,");
    expect(lines[0]).toContain(",C9,C32,");
    expect(lines.at(-1)).toBe("Returned 2 of 2 rows; 20 of 42 columns shown.");
    expect(table.viewports[0]?.columns).toHaveLength(20);
    const json = (await show(table, {}, true)).json ?? {};
    expect(json).toMatchObject({ total_fields: 42, omitted_fields: 22 });
    expect(json.columns).toHaveLength(20);
  });

  it("shows an empty table's header", async () => {
    const table = fakeTable([{ name: "X", type: "int" }], 0, () => 0);
    expect(await show(table)).toEqual({
      lines: ["X", "", "Returned 0 of 0 rows."],
    });
    expect(table.viewports).toEqual([]);
  });

  it("formats cells by type", async () => {
    const wrapper = (text: string, n = Number(text)) => ({
      asNumber: () => n,
      valueOf: () => text,
      toString: () => text,
    });
    const cells: Record<string, unknown> = {
      Long: wrapper("12345678901234"),
      Big: wrapper("9007199254740993"),
      When: wrapper("1704164645123000000"),
      Before: wrapper("-1500000000"),
      Dec: wrapper("1.25"),
      Ch: 99,
      Nan: Number.NaN,
      Inf: Number.POSITIVE_INFINITY,
      Nul: null,
      Bool: true,
    };
    const types: Record<string, string> = {
      Long: "long",
      Big: "long",
      When: "java.time.Instant",
      Before: "java.time.Instant",
      Dec: "java.math.BigDecimal",
      Ch: "char",
      Nan: "double",
      Inf: "double",
      Nul: "java.lang.String",
      Bool: "java.lang.Boolean",
    };
    const table = fakeTable(
      Object.keys(cells).map((name) => ({ name, type: types[name] ?? "" })),
      1,
      (_, c) => cells[c.name],
    );
    const items = (await show(table, {}, true)).json?.items as unknown[];
    expect(items[0]).toEqual({
      Long: 12345678901234,
      Big: "9007199254740993",
      When: "2024-01-02T03:04:05.123Z",
      Before: "1969-12-31T23:59:58.5Z",
      Dec: "1.25",
      Ch: "c",
      Nan: "NaN",
      Inf: "Infinity",
      Nul: null,
      Bool: true,
    });
  });
});
