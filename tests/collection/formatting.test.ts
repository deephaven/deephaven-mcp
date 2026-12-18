import { expect, test } from "bun:test";
import { shapeCollection } from "../../src/actions/collection/shaping.ts";
import { collectionCsv, detailLines } from "../../src/cli/collection.ts";

test("CSV quotes delimiters and quotes and keeps controls on one line", () => {
  const data = [
    { name: 'one,"two"', value: "first\nsecond\rthird\tend" },
    { name: "plain|text", value: { text: 'a,"b"' } },
    { name: "", value: null },
    { name: "null" },
  ];
  const shaped = shapeCollection(
    data,
    [{ path: "name" }, { path: "value" }],
    ["name", "value"],
    {},
  );
  expect(collectionCsv(shaped, null, "items", 0)).toEqual([
    "name,value",
    '"one,""two""",first\\nsecond\\rthird\\tend',
    'plain|text,"{""text"":""a,\\""b\\""""}"',
    '"",null',
    '"null",',
    "",
    "Returned 4 of 4 items.",
  ]);
  expect(shaped.result.items).toEqual(data);
});

test("CSV places row and field omissions and selection after the records", () => {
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
    fields.map((field) => field.path),
    { preview: "2", fieldPreview: "2" },
  );
  expect(collectionCsv(shaped, 1, "items")).toEqual([
    "a,e",
    "a0,e0",
    "a4,e4",
    "",
    "Returned 2 of 5 items; 2 of 5 fields shown.",
    "Item ranges (zero-based, end-exclusive): [0,1), [4,5).",
    "Selected row: 2 (1-based, excluding header).",
  ]);
});

test("CSV truncates display width without splitting graphemes or escapes", () => {
  const shaped = shapeCollection(
    [{ value: "東京👩‍💻abc\nlast" }],
    [{ path: "value" }],
    ["value"],
    {},
  );
  expect(collectionCsv(shaped, null, "items", 7)).toEqual([
    "value",
    "東京👩‍💻…",
    "",
    "Returned 1 of 1 items.",
    "Some cells truncated; use --truncate 0 or -o json for full values.",
  ]);
  expect(collectionCsv(shaped, null, "items", 0)[1]).toBe("東京👩‍💻abc\\nlast");
  expect(collectionCsv(shaped, null, "items", 1)[1]).toBe("…");
  const controls = shapeCollection(
    [{ value: "a\nb" }],
    [{ path: "value" }],
    ["value"],
    {},
  );
  expect(collectionCsv(controls, null, "items", 3)[1]).toBe("a…");
});

test("CSV renders empty results, omitted rows, and empty fields", () => {
  const fields = [{ path: "name" }];
  const empty = shapeCollection([], fields, ["name"], {});
  expect(collectionCsv(empty, null, "PQs")).toEqual([
    "name",
    "",
    "Returned 0 of 0 PQs.",
  ]);
  const zeroRows = shapeCollection([{ name: "a" }], fields, ["name"], {
    head: "0",
  });
  expect(collectionCsv(zeroRows, null, "PQs")).toEqual([
    "name",
    "",
    "Returned 0 of 1 PQs.",
    "Item ranges (zero-based, end-exclusive): none.",
  ]);
  const missing = shapeCollection([{}], fields, ["name"], {});
  expect(collectionCsv(missing, null, "PQs").slice(0, 2)).toEqual([
    "name",
    '""',
  ]);
});

test("CSV quotes field names without altering them", () => {
  const fields = ['"field"', "other,field"].map((path) => ({ path }));
  const shaped = shapeCollection(
    [{ '"field"': "value", "other,field": "other" }],
    fields,
    fields.map((field) => field.path),
    {},
  );
  expect(collectionCsv(shaped, null, "items", 0)[0]).toBe(
    '"""field""","other,field"',
  );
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
