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
  expect(collectionTable(shaped, null, "PQs")[0]).toBe(
    "  | heapSizeGb | designated.status |",
  );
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
    "  | value | nested.value |",
    "  | false | 0            |",
    '  |       | ["x","y"]    |',
    '  | x     | {"x":1}      |',
    "  |       |              |",
    "Returned 4 of 4 items.",
  ]);
  expect(data).toEqual(original);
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
