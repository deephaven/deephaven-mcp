import { expect, test } from "bun:test";
import type { dh } from "@deephaven/jsapi-types";
import { parseFilter } from "../../src/actions/collection/shaping.ts";
import {
  tableFilter,
  tableFilterComplete,
} from "../../src/actions/collection/table.ts";

const fields = [
  { path: "name", type: "string" },
  { path: "status", type: "enum" },
  { path: "serial", type: "serial" },
] as const;
const columns = { name: "Name", serial: "Serial" };

function condition(text: string) {
  return {
    text,
    and: (other: { text: string }) => condition(`(${text} AND ${other.text})`),
    or: (other: { text: string }) => condition(`(${text} OR ${other.text})`),
    not: () => condition(`NOT ${text}`),
  };
}
const table = {
  findColumn: (name: string) => ({
    filter: () => ({
      eq: (value: string) => condition(`${name} = ${value}`),
      containsIgnoreCase: (value: string) =>
        condition(`${name} contains ${value}`),
      matches: (value: string) => condition(`${name} matches ${value}`),
      isNull: () => condition(`${name} is null`),
    }),
  }),
} as unknown as dh.Table;
const api = {
  FilterValue: { ofString: (value: string) => value },
} as unknown as typeof dh;

function compile(text: string) {
  const expression = parseFilter(text, [...fields]);
  return {
    result: tableFilter(expression, table, api, columns) as unknown as
      | { text: string }
      | undefined,
    complete: tableFilterComplete(expression, columns),
  };
}

test("table filters push safe conjuncts without changing OR or NOT semantics", () => {
  expect(compile('name = "abc" AND status = "Running"')).toMatchObject({
    result: { text: "Name = abc" },
    complete: false,
  });
  expect(compile('name = "abc" OR status = "Running"')).toEqual({
    result: undefined,
    complete: false,
  });
  expect(compile('NOT name = "abc"')).toMatchObject({
    result: { text: "NOT Name = abc" },
    complete: true,
  });
  expect(compile('-name = "abc"')).toMatchObject({
    result: { text: "NOT Name = abc" },
    complete: true,
  });
  expect(compile('NOT (name = "abc" AND status = "Running")')).toEqual({
    result: undefined,
    complete: false,
  });
  expect(compile("serial = 00010").result?.text).toBe("Serial = 10");
  expect(compile("serial > 10")).toEqual({
    result: undefined,
    complete: false,
  });
});

test("table filters preserve wildcard escaping and substring fallback", () => {
  expect(compile('name = "a.b*"').result?.text).toBe(
    "Name matches (?s)^a\\.b.*$",
  );
  expect(compile('name : "feed"')).toMatchObject({
    result: { text: "Name contains feed" },
    complete: false,
  });
});
