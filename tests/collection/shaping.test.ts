import { expect, test } from "bun:test";
import {
  type Field,
  type ShapingOptions,
  shapeCollection,
} from "../../src/actions/collection/shaping.ts";

const fields: Field[] = [
  { path: "name", type: "string" },
  { path: "serial", type: "serial" },
  { path: "status", type: "enum" },
  { path: "enabled", type: "boolean" },
  { path: "owner", type: "string" },
  { path: "worker" },
  { path: "worker.host", type: "string" },
  { path: "worker.status", type: "enum" },
];
const items = [
  {
    name: "PriceFeed",
    serial: "100",
    status: "Running",
    enabled: true,
    owner: null,
    worker: { host: "a", status: "Running" },
  },
  {
    name: "prices",
    serial: "2",
    status: "Stopped",
    enabled: false,
    owner: "alice",
    worker: { host: "b" },
  },
  {
    name: "OtherFeed",
    serial: "10",
    status: "Running",
    enabled: true,
    owner: "bob",
  },
  {
    name: "PriceFeed",
    serial: "3",
    status: "Stopped",
    enabled: false,
    owner: "alice",
  },
];
const defaults = ["name", "serial", "status", "enabled", "owner"];
function shape(options: ShapingOptions = {}, input = items) {
  return shapeCollection(input, fields, defaults, options);
}
function names(options: ShapingOptions) {
  return shape(options).result.items.map((item) => item.name);
}

test("filter supports case-sensitive edge wildcards, substring, booleans, enums and null", () => {
  expect(names({ filter: 'name = "PriceFeed"' })).toEqual([
    "PriceFeed",
    "PriceFeed",
  ]);
  expect(names({ filter: 'name = "Price*"' })).toEqual([
    "PriceFeed",
    "PriceFeed",
  ]);
  expect(names({ filter: 'name = "*Feed"' })).toEqual([
    "PriceFeed",
    "OtherFeed",
    "PriceFeed",
  ]);
  expect(names({ filter: 'name = "*ice*"' })).toEqual([
    "PriceFeed",
    "prices",
    "PriceFeed",
  ]);
  expect(names({ filter: 'name = "*feed*"' })).toEqual([]);
  expect(names({ filter: 'name : "FEED"' })).toEqual([
    "PriceFeed",
    "OtherFeed",
    "PriceFeed",
  ]);
  expect(names({ filter: 'enabled = true AND status = "Running"' })).toEqual([
    "PriceFeed",
    "OtherFeed",
  ]);
  expect(names({ filter: "owner = null" })).toEqual(["PriceFeed"]);
  expect(names({ filter: "owner = NULL" })).toEqual([]);
  expect(
    names({ filter: 'enabled = true AND status = "Stopped" OR owner = "bob"' }),
  ).toEqual(["OtherFeed"]);
  expect(() => shape({ filter: 'name = "Pr*ce"' })).toThrow();
  expect(() => shape({ filter: "enabled = TRUE" })).toThrow();
});

test("sort is stable, numerically sorts serials and reverses after multi-key ordering", () => {
  const sorted = shape({
    sort: " name desc , serial  desc ",
    fields: "name,serial",
    reverse: true,
  });
  expect(sorted.result.items).toEqual([
    { name: "OtherFeed", serial: "10" },
    { name: "PriceFeed", serial: "3" },
    { name: "PriceFeed", serial: "100" },
    { name: "prices", serial: "2" },
  ]);
  expect(shape({ sort: "owner" }).indexes).toEqual([0, 1, 3, 2]);
});

test("item selection returns correct ranges, empty and clipped viewports", () => {
  expect(shape({ preview: "3" }).result.item_ranges).toEqual([
    { start: 0, end: 2 },
    { start: 3, end: 4 },
  ]);
  expect(shape({ tail: "2" }).indexes).toEqual([2, 3]);
  expect(shape({ head: "0" }).result).toMatchObject({
    items: [],
    total_items: 4,
    omitted_items: 4,
    item_ranges: [],
    is_complete: false,
  });
  expect(shape({ viewport: "-3:-1" }).indexes).toEqual([1, 2]);
  expect(shape({ viewport: ":-10" }).indexes).toEqual([]);
  expect(shape({ viewport: ":" }).indexes).toEqual([0, 1, 2, 3]);
  expect(shape({ viewport: "3:1" }).indexes).toEqual([]);
  expect(() => shape({ preview: "2", tail: "1" })).toThrow();
  expect(() => shape({ viewport: "1:2:3" })).toThrow();
  expect(() => shape({ head: "-1" })).toThrow();
});

test.each([
  [{ preview: "0", head: "1" }, "--preview, --head"],
  [{ preview: "all", tail: "1" }, "--preview, --tail"],
  [{ preview: "1", viewport: ":" }, "--preview, --viewport"],
  [{ head: "0", tail: "1" }, "--head, --tail"],
  [{ head: "1", viewport: ":" }, "--head, --viewport"],
  [{ tail: "0", viewport: ":" }, "--tail, --viewport"],
  [
    { preview: "all", head: "1", tail: "1", viewport: ":" },
    "--preview, --head, --tail, --viewport",
  ],
])(
  "conflicting selections identify only the supplied options",
  (options, names) => {
    expect(() => shape(options)).toThrow(
      `Item selection options cannot be combined: ${names}`,
    );
  },
);

test("projection reports omitted and unmatched fields independently of item count", () => {
  const result = shape({
    fields: "status,missing,serial,name,owner",
    preview: "2",
    fieldPreview: "2",
  }).result;
  expect(result).toEqual({
    items: [
      { status: "Running", owner: null },
      { status: "Stopped", owner: "alice" },
    ],
    item_ranges: [
      { start: 0, end: 1 },
      { start: 3, end: 4 },
    ],
    total_items: 4,
    omitted_items: 2,
    total_fields: 4,
    omitted_fields: 2,
    is_complete: false,
    unmatched_fields: ["missing"],
  });
  expect(
    shape({ fields: "missing,worker.status", head: "0" }).result
      .unmatched_fields,
  ).toEqual(["missing"]);
  expect(
    shape({ fields: "worker.status", tail: "1" }).result.unmatched_fields,
  ).toEqual(["worker.status"]);
  expect(
    shape({ fields: "worker,worker.host", head: "1" }).result.items,
  ).toEqual([{ worker: { host: "a", status: "Running" } }]);
  expect(items[0]?.worker).toEqual({ host: "a", status: "Running" });
  expect(() => shape({ fieldPreview: "0" })).toThrow();
  expect(() => shape({ sort: "missing" })).toThrow();
});
