import { expect, test } from "bun:test";
import { shapeCollection } from "../../src/actions/collection/shaping.ts";
import { collectionTable, detailLines } from "../../src/cli/collection.ts";

test("render selection and omitted rows and columns as metadata", () => {
  const fields = ["name", "serial", "owner", "status"].map((path) => ({
    path,
  }));
  const data = [
    { name: "a", serial: "1", owner: "alice", status: "Running" },
    { name: "b", serial: "2", owner: "bob", status: "Stopped" },
    { name: "c", serial: "3", owner: "carol", status: "Running" },
    { name: "d", serial: "4", owner: "dave", status: "Stopped" },
  ];
  const shaped = shapeCollection(
    data,
    fields,
    fields.map((field) => field.path),
    {
      preview: "2",
      fieldPreview: "2",
    },
  );
  const lines = collectionTable(shaped, 1, "PQs");
  expect(lines[0]).toContain("| name");
  expect(lines[0]).toContain("| status");
  expect(lines.join("\n")).toContain("... 2 rows omitted ...");
  expect(lines[0]).toContain("...");
  expect(lines[3]).toMatch(/^●/);
  expect(lines.at(-1)).toBe("Returned 2 of 4 PQs; 2 of 4 fields shown.");
});

test("table headers preserve selectable field paths", () => {
  const fields = [{ path: "heapSizeGb" }, { path: "designated.status" }];
  const shaped = shapeCollection(
    [{ heapSizeGb: 4, designated: { status: "Running" } }],
    fields,
    fields.map((field) => field.path),
    {},
  );
  expect(collectionTable(shaped, null, "PQs")).toEqual([
    "  | heapSizeGb | designated. |",
    "  |            | status      |",
    "  | 4          | Running     |",
    "Returned 1 of 1 PQs.",
  ]);
});

test("nested headers stay on one line when displayed data is wide enough", () => {
  const path = "designated.status";
  for (const value of [
    "x".repeat(path.length),
    "x".repeat(25),
    "東京".repeat(9),
  ]) {
    const shaped = shapeCollection(
      [{ designated: { status: value } }],
      [{ path }],
      [path],
      {},
    );
    const width = Bun.stringWidth(value);
    expect(collectionTable(shaped, null, "PQs")).toEqual([
      `  | ${path.padEnd(width)} |`,
      `  | ${value}${" ".repeat(width - Bun.stringWidth(value))} |`,
      "Returned 1 of 1 PQs.",
    ]);
  }
});

test("nested headers wrap when truncation makes displayed data narrower", () => {
  const path = "designated.status";
  const shaped = shapeCollection(
    [{ designated: { status: "x".repeat(30) } }],
    [{ path }],
    [path],
    {},
  );
  expect(collectionTable(shaped, null, "PQs", 10).slice(0, 3)).toEqual([
    "  | designated. |",
    "  | status      |",
    "  | xxxxxxxxx…  |",
  ]);
});

test("nested headers retain full paths across long segments and omitted ranges", () => {
  const segment = "x".repeat(45);
  const path = `parent.${segment}.child`;
  const fields = ["short", "skip", path].map((field) => ({ path: field }));
  const shaped = shapeCollection(
    [
      { short: "s", parent: { [segment]: { child: "v" } } },
      { short: "t", parent: { [segment]: { child: "w" } } },
    ],
    fields,
    ["short"],
    { fieldPreview: "2", head: "1" },
  );
  const lines = collectionTable(shaped, 0, "items", 1);
  const header = lines.slice(0, 4);
  expect(
    header
      .map((line) => (line.split(" | ")[3] ?? "").slice(0, -2).trimEnd())
      .join(""),
  ).toBe(path);
  expect(header[0]).toContain("...");
  expect(header[1]).toContain("x".repeat(40));
  expect(lines[4]).toStartWith("● |");
  expect(lines[5]).toContain("... 1 row omitted ...");
  expect(
    new Set(lines.slice(0, -1).map((line) => Bun.stringWidth(line))).size,
  ).toBe(1);
  expect(lines.at(-1)).toBe("Returned 1 of 2 items; 2 of 3 fields shown.");
});

test("table escapes delimiters and controls and aligns wide Unicode cells", () => {
  const fields = ["name", "owner"].map((path) => ({ path }));
  const shaped = shapeCollection(
    [
      { name: "A | B", owner: "first\nsecond" },
      { name: "東京", owner: "ready" },
      { name: "🙂", owner: "\tvalue\r\u001b" },
    ],
    fields,
    ["name", "owner"],
    {},
  );
  expect(collectionTable(shaped, null, "PQs")).toEqual([
    "  | name   | owner           |",
    "  | A \\| B | first\\nsecond   |",
    "  | 東京   | ready           |",
    "  | 🙂     | \\tvalue\\r\\u001b |",
    "Returned 3 of 3 PQs.",
  ]);
  expect(shaped.result.items[0]?.owner).toBe("first\nsecond");
});

test("table warns only when its display width exceeds a known terminal width", () => {
  const shaped = shapeCollection(
    [{ value: "東京" }],
    [{ path: "value" }],
    ["value"],
    {},
  );
  const expected = ["  | value |", "  | 東京  |", "Returned 1 of 1 items."];
  for (const width of [undefined, 0, Number.NaN, 11, 12]) {
    expect(collectionTable(shaped, null, "items", 40, width)).toEqual(expected);
  }
  expect(collectionTable(shaped, null, "items", 40, 10)).toEqual([
    ...expected,
    "Table width: 11; terminal width: 10.",
    "Widen the terminal, select fewer fields with --fields, or use -o json.",
  ]);
});

test("table width warning accounts for omitted row messages", () => {
  const shaped = shapeCollection(
    [{ name: "a" }, { name: "b" }],
    [{ path: "name" }],
    ["name"],
    { head: "0" },
  );
  const lines = collectionTable(shaped, null, "items", 40, 20);
  expect(lines.at(-2)).toBe("Table width: 28; terminal width: 20.");
  expect(Bun.stringWidth(lines[0] ?? "")).toBe(28);
});

test("table wraps complete cells without splitting graphemes or escapes", () => {
  const cases = [
    { value: "x".repeat(40), lines: ["x".repeat(40)] },
    { value: "x".repeat(41), lines: ["x".repeat(40), "x"] },
    { value: "東京".repeat(10), lines: ["東京".repeat(10)] },
    {
      value: `${"a".repeat(39)}👩‍💻yz`,
      lines: ["a".repeat(39), "👩‍💻yz"],
    },
    {
      value: `${"b".repeat(39)}|\nmore`,
      lines: ["b".repeat(39), "\\|\\nmore"],
    },
    {
      value: { key: "c".repeat(50) },
      lines: [`{"key":"${"c".repeat(32)}`, `${"c".repeat(18)}"}`],
    },
  ];
  for (const { value, lines: expected } of cases) {
    const shaped = shapeCollection(
      [{ value }],
      [{ path: "value" }],
      ["value"],
      {},
    );
    const lines = collectionTable(shaped, null, "items", 0);
    const dataLines = lines.slice(1, -1);
    expect(dataLines.map((line) => line.slice(4, -2).trimEnd())).toEqual(
      expected,
    );
    expect(
      new Set(lines.slice(0, -1).map((line) => Bun.stringWidth(line))).size,
    ).toBe(1);
    expect(lines.at(-1)).toBe("Returned 1 of 1 items.");
    expect(shaped.result.items).toEqual([{ value }]);
  }
});

test("table aligns wrapped columns and selection across omitted rows", () => {
  const fields = ["name", "message", "details"].map((path) => ({ path }));
  const rows = [
    { name: "other", message: "ok", details: "short" },
    { name: "hidden", message: "", details: "" },
    { name: "prices", message: "a".repeat(42), details: "b".repeat(81) },
  ];
  const shaped = shapeCollection(
    rows,
    fields,
    fields.map((f) => f.path),
    {
      preview: "2",
    },
  );
  const lines = collectionTable(shaped, 1, "PQs", 0);
  expect(lines).toEqual([
    `  | name   | ${"message".padEnd(40)} | ${"details".padEnd(40)} |`,
    `  | other  | ${"ok".padEnd(40)} | ${"short".padEnd(40)} |`,
    `  | ${"... 1 row omitted ...".padEnd(92)} |`,
    `● | prices | ${"a".repeat(40)} | ${"b".repeat(40)} |`,
    `  /        | ${"aa".padEnd(40)} | ${"b".repeat(40)} |`,
    `  /        | ${"".padEnd(40)} | ${"b".padEnd(40)} |`,
    "Returned 2 of 3 PQs.",
  ]);
  expect(shaped.result.items).toEqual(rows.filter((_, index) => index !== 1));
});

test("wrapped rows remain distinct from following rows with empty values", () => {
  const fields = ["name", "status"].map((path) => ({ path }));
  const shaped = shapeCollection(
    [
      { name: "x".repeat(41), status: "running" },
      { name: "", status: "stopped" },
    ],
    fields,
    fields.map((field) => field.path),
    {},
  );
  expect(collectionTable(shaped, null, "items", 0)).toEqual([
    `  | ${"name".padEnd(40)} | status  |`,
    `  | ${"x".repeat(40)} | running |`,
    `  / ${"x".padEnd(40)} |         |`,
    `  | ${'""'.padEnd(40)} | stopped |`,
    "Returned 2 of 2 items.",
  ]);
});

test("table truncates at the configured display width and wraps longer limits", () => {
  const values = [
    { value: "x".repeat(40) },
    { value: "x".repeat(41) },
    { value: `${"a".repeat(39)}👩‍💻y` },
    { value: `${"b".repeat(39)}|z` },
  ];
  const shaped = shapeCollection(values, [{ path: "value" }], ["value"], {});
  const lines = collectionTable(shaped, null, "items");
  expect(lines[1]).toContain("x".repeat(40));
  expect(lines[2]).toContain(`${"x".repeat(39)}…`);
  expect(lines[3]).toContain(`${"a".repeat(39)}…`);
  expect(lines[4]).toContain(`${"b".repeat(39)}…`);
  expect(lines.at(-1)).toBe(
    "Some cells truncated; use --truncate 0 or -o json for full values.",
  );
  expect(shaped.result.items).toEqual(values);

  const exact = collectionTable(
    shapeCollection(
      [{ value: "x".repeat(40) }],
      [{ path: "value" }],
      ["value"],
      {},
    ),
    null,
    "items",
  );
  expect(exact.at(-1)).toBe("Returned 1 of 1 items.");
  const one = collectionTable(shaped, null, "items", 1);
  expect(one[1]).toContain("…");
  const custom = collectionTable(
    shapeCollection(
      [{ value: "x".repeat(61) }],
      [{ path: "value" }],
      ["value"],
      {},
    ),
    null,
    "items",
    50,
  );
  expect(custom[1]).toContain("x".repeat(40));
  expect(custom[2]).toContain(`${"x".repeat(9)}…`);
});

test("table renders scalar, nested and empty values without changing data", () => {
  const fields = ["value", "nested.value"].map((path) => ({ path }));
  const data = [
    { value: false, nested: { value: 0 } },
    { value: null, nested: { value: ["x", "y"] } },
    { value: "x", nested: { value: { x: 1 } } },
    { value: "", nested: {} },
  ];
  const original = structuredClone(data);
  const shaped = shapeCollection(
    data,
    fields,
    fields.map((f) => f.path),
    {},
  );
  expect(collectionTable(shaped, null, "items")).toEqual([
    "  | value | nested.   |",
    "  |       | value     |",
    "  | false | 0         |",
    '  | null  | ["x","y"] |',
    '  | x     | {"x":1}   |',
    '  | ""    |           |',
    "Returned 4 of 4 items.",
  ]);
  expect(data).toEqual(original);
  expect(shaped.result.items).toEqual([
    { value: false, nested: { value: 0 } },
    { value: null, nested: { value: ["x", "y"] } },
    { value: "x", nested: { value: { x: 1 } } },
    { value: "" },
  ]);
});

test("table quotes strings that could be mistaken for value markers", () => {
  const values = ["", "null", "<missing>", '""', '"null"', "ordinary"];
  const shaped = shapeCollection(
    values.map((value) => ({ value })),
    [{ path: "value" }],
    ["value"],
    {},
  );
  const lines = collectionTable(shaped, null, "items", 0);
  expect(lines.slice(1, -1).map((line) => line.slice(4, -2).trimEnd())).toEqual(
    ['""', '"null"', "<missing>", '"\\"\\""', '"\\"null\\""', "ordinary"],
  );
  expect(shaped.result.items).toEqual(values.map((value) => ({ value })));
});

test("marker-like field names remain unchanged in headers", () => {
  const fields = ["null", '"field"'].map((path) => ({ path }));
  const shaped = shapeCollection(
    [{ null: "value", '"field"': "other" }],
    fields,
    fields.map((field) => field.path),
    {},
  );
  expect(collectionTable(shaped, null, "items")[0]).toBe(
    '  | null  | "field" |',
  );
});

test("table displays empty results, zero-row selections and zero columns", () => {
  const fields = [{ path: "name" }];
  const defaults = ["name"];
  const empty = shapeCollection([], fields, defaults, {});
  expect(collectionTable(empty, null, "PQs")).toEqual([
    "  | name |",
    "Returned 0 of 0 PQs.",
  ]);
  const zeroRows = shapeCollection([{ name: "a" }], fields, defaults, {
    head: "0",
  });
  expect(collectionTable(zeroRows, null, "PQs")).toEqual([
    "  | name                  |",
    "  | ... 1 row omitted ... |",
    "Returned 0 of 1 PQs.",
  ]);
  const noColumns = shapeCollection([{ name: "a" }], fields, defaults, {
    fields: "missing",
  });
  expect(collectionTable(noColumns, null, "PQs")).toEqual([
    "  |  |",
    "  |  |",
    "Returned 1 of 1 PQs.",
  ]);
});

test("table aligns omitted rows with narrow, wide, and empty columns", () => {
  const input = Array.from({ length: 37 }, (_, i) => ({
    name: `row${i}`,
    description: "wide column value spanning the omission marker",
  }));
  const schema = [{ path: "name" }, { path: "description" }];
  for (const fields of ["name,notAField", "description", "notAField"]) {
    const shaped = shapeCollection(input, schema, ["name"], {
      head: "0",
      fields,
    });
    const lines = collectionTable(shaped, null, "PQs");
    expect(lines[1]).toContain("... 37 rows omitted ...");
    expect(Bun.stringWidth(lines[0] ?? "")).toBe(
      Bun.stringWidth(lines[1] ?? ""),
    );
    expect(lines[2]).toBe("Returned 0 of 37 PQs.");
  }
  const unicode = shapeCollection(
    [{ name: "東京" }, { name: "🙂" }],
    schema,
    ["name"],
    { head: "1" },
  );
  const unicodeLines = collectionTable(unicode, 0, "PQs");
  expect(unicodeLines[1]).toStartWith("● | 東京");
  expect(
    new Set(unicodeLines.slice(0, 3).map((line) => Bun.stringWidth(line))).size,
  ).toBe(1);
});

test("table marks a selected row across omitted ranges and column gaps", () => {
  const fields = ["a", "b", "c", "d", "e"].map((path) => ({ path }));
  const data = Array.from({ length: 5 }, (_, i) => ({
    a: `a${i}`,
    b: `b${i}`,
    c: `c${i}`,
    d: `d${i}`,
    e: `e${i}`,
  }));
  const shaped = shapeCollection(
    data,
    fields,
    fields.map((f) => f.path),
    { viewport: "1:4", fieldPreview: "2" },
  );
  expect(collectionTable(shaped, 1, "items")).toEqual([
    "  | a  | ... | e          |",
    "  | ... 1 row omitted ... |",
    "  | a1 | ... | e1         |",
    "● | a2 | ... | e2         |",
    "  | a3 | ... | e3         |",
    "  | ... 1 row omitted ... |",
    "Returned 3 of 5 items; 2 of 5 fields shown.",
  ]);
});

test("table shows omitted column ranges at each boundary", () => {
  const shaped = shapeCollection(
    [{ a: "a0", b: "b0", c: "c0", d: "d0", e: "e0" }],
    ["a", "b", "c", "d", "e"].map((path) => ({ path })),
    ["a", "b", "c", "d", "e"],
    { fieldPreview: "all" },
  );
  shaped.fieldIndexes = [1, 3];
  shaped.result.omitted_fields = 3;
  expect(collectionTable(shaped, null, "items")).toEqual([
    "  | ... | b  | ... | d  | ... |",
    "  | ... | b0 | ... | d0 | ... |",
    "Returned 1 of 1 items; 2 of 5 fields shown.",
  ]);
});

test("render detail with nested values, multiline text, and empty values", () => {
  const lines = detailLines({
    name: "prices",
    scriptCode: "x = 1\n  print(x)\n",
    jvmArguments: ["-Xmx4g", "-Dmode=test"],
    replicas: [
      { status: "Running", workerHost: "worker-1", objects: [] },
      { status: "Stopped", workerHost: null },
    ],
    designated: { status: "Running", jsApiUrl: "https://example.test" },
    typeSpecificFields: {
      TerminationDelay: { type: "long", value: "600000" },
    },
    enabled: false,
    replicaCount: 0,
    spareCount: null,
    description: "",
    settings: {},
  });
  expect(lines).toEqual([
    "name: prices",
    "scriptCode:",
    "  x = 1",
    "    print(x)",
    "  ",
    "jvmArguments:",
    "  - -Xmx4g",
    "  - -Dmode=test",
    "replicas:",
    "  - status: Running",
    "    workerHost: worker-1",
    "    objects: []",
    "  - status: Stopped",
    "    workerHost: (none)",
    "designated:",
    "  status: Running",
    "  jsApiUrl: https://example.test",
    "typeSpecificFields:",
    "  TerminationDelay:",
    "    type: long",
    "    value: 600000",
    "enabled: false",
    "replicaCount: 0",
    "spareCount: (none)",
    'description: ""',
    "settings: {}",
  ]);
});

test("render nested lists and multiline list entries without losing structure", () => {
  expect(
    detailLines({
      values: [["first", "second\nthird"], [], {}, null, false, 0, ""],
    }),
  ).toEqual([
    "values:",
    "  -",
    "    - first",
    "    - second",
    "      third",
    "  - []",
    "  - {}",
    "  - (none)",
    "  - false",
    "  - 0",
    '  - ""',
  ]);
});
