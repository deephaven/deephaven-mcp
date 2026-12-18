import { DhError } from "../../errors.ts";

export type FieldType = "string" | "number" | "boolean" | "enum" | "serial";
export interface Field {
  path: string;
  type?: FieldType;
}

export interface ShapingOptions {
  filter?: string;
  sort?: string;
  reverse?: boolean;
  preview?: string;
  head?: string;
  tail?: string;
  viewport?: string;
  fields?: string;
  fieldPreview?: string;
}

export interface Range {
  start: number;
  end: number;
}

export interface CollectionResult {
  items: Record<string, unknown>[];
  item_ranges: Range[];
  total_items: number;
  omitted_items: number;
  total_fields: number;
  omitted_fields: number;
  is_complete: boolean;
  unmatched_fields?: string[];
}

export interface ShapedCollection {
  result: CollectionResult;
  indexes: number[];
  fields: string[];
  fieldIndexes: number[];
}

export type Scalar = string | number | boolean | null;
export type FilterExpression =
  | {
      kind: "comparison";
      field: Field & { type: FieldType };
      operator: string;
      value: Scalar;
    }
  | { kind: "not"; operand: FilterExpression }
  | { kind: "and"; left: FilterExpression; right: FilterExpression }
  | { kind: "or"; left: FilterExpression; right: FilterExpression };
type Predicate = (item: Record<string, unknown>) => boolean;

/** Reject an invalid collection option with CLI usage guidance. */
function invalid(message: string): never {
  throw new DhError("usage", message, "Run `dh pq --help` for usage.");
}

/** Read an own-property path; return undefined for missing paths or arrays. */
function fieldValue(item: Record<string, unknown>, path: string): unknown {
  let value: unknown = item;
  for (const part of path.split(".")) {
    if (value === null || typeof value !== "object" || Array.isArray(value)) {
      return undefined;
    }
    if (!Object.hasOwn(value, part)) return undefined;
    value = (value as Record<string, unknown>)[part];
  }
  return value;
}

/** Insert a projected field without replacing an already selected parent value. */
function putField(
  item: Record<string, unknown>,
  path: string,
  value: unknown,
): void {
  const parts = path.split(".");
  let parent = item;
  for (const part of parts.slice(0, -1)) {
    if (!Object.hasOwn(parent, part)) {
      Object.defineProperty(parent, part, {
        value: {},
        enumerable: true,
        writable: true,
        configurable: true,
      });
    }
    const child = parent[part];
    if (child === null || typeof child !== "object" || Array.isArray(child))
      return;
    parent = child as Record<string, unknown>;
  }
  const name = parts.at(-1);
  if (name !== undefined) {
    Object.defineProperty(parent, name, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
}

/** Parse comma-separated field paths, preserving order and removing duplicates. */
function paths(raw: string): string[] {
  const values = raw.split(",").map((part) => part.trim());
  if (values.some((value) => !value)) invalid("Field paths must not be empty");
  return [...new Set(values)];
}

/** Parse a safe integer count, rejecting zero unless the option permits it. */
export function parseCount(raw: string, option: string, zero: boolean): number {
  if (!/^\d+$/.test(raw)) invalid(`${option} requires a whole number`);
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || (!zero && value === 0)) {
    invalid(
      `${option} requires ${zero ? "a nonnegative" : "a positive"} whole number`,
    );
  }
  return value;
}

/** Select a first/last preview, giving the first half any extra item. */
function indexesForPreview(length: number, size: number): number[] {
  if (size >= length) return Array.from({ length }, (_, i) => i);
  const first = Math.ceil(size / 2);
  const last = Math.floor(size / 2);
  return [
    ...Array.from({ length: first }, (_, i) => i),
    ...Array.from({ length: last }, (_, i) => length - last + i),
  ];
}

/** Select indexes from an ordered collection using one item-selection option. */
export function itemIndexes(length: number, options: ShapingOptions): number[] {
  const selected = [
    ["--preview", options.preview],
    ["--head", options.head],
    ["--tail", options.tail],
    ["--viewport", options.viewport],
  ]
    .filter(([, value]) => value !== undefined)
    .map(([name]) => name);
  if (selected.length > 1)
    invalid(
      `Item selection options cannot be combined: ${selected.join(", ")}`,
    );
  if (options.viewport !== undefined) {
    const match = /^(-?\d*)\s*:\s*(-?\d*)$/.exec(options.viewport.trim());
    if (!match || match[1] === "-" || match[2] === "-")
      invalid("Invalid --viewport");
    const endpoint = (raw: string, fallback: number) => {
      if (!raw) return fallback;
      const value = Number(raw);
      if (!Number.isSafeInteger(value)) invalid("Invalid --viewport endpoint");
      return Math.max(0, Math.min(length, value < 0 ? length + value : value));
    };
    const start = endpoint(match[1] ?? "", 0);
    const end = endpoint(match[2] ?? "", length);
    return Array.from(
      { length: Math.max(0, end - start) },
      (_, i) => start + i,
    );
  }
  if (options.head !== undefined) {
    return Array.from(
      { length: Math.min(length, parseCount(options.head, "--head", true)) },
      (_, i) => i,
    );
  }
  if (options.tail !== undefined) {
    const size = Math.min(length, parseCount(options.tail, "--tail", true));
    return Array.from({ length: size }, (_, i) => length - size + i);
  }
  const preview = options.preview ?? "20";
  return indexesForPreview(
    length,
    preview === "all" ? length : parseCount(preview, "--preview", true),
  );
}

/** Coalesce consecutive indexes into zero-based, end-exclusive ranges. */
export function ranges(indexes: number[]): Range[] {
  const result: Range[] = [];
  for (const index of indexes) {
    const last = result.at(-1);
    if (last?.end === index) last.end++;
    else result.push({ start: index, end: index + 1 });
  }
  return result;
}

interface Token {
  text: string;
  quoted: boolean;
}

/** Split a filter into operators, field names, and optionally quoted values. */
function tokenize(expression: string): Token[] {
  const tokens: Token[] = [];
  let offset = 0;
  while (offset < expression.length) {
    const rest = expression.slice(offset);
    const whitespace = /^\s+/.exec(rest);
    if (whitespace) {
      offset += whitespace[0].length;
      continue;
    }
    if (rest.startsWith('"')) {
      const quoted = /^"(?:[^"\\]|\\.)*"/.exec(rest)?.[0];
      if (!quoted) invalid("Unterminated quoted filter value");
      let text: unknown;
      try {
        text = JSON.parse(quoted);
      } catch {
        invalid("Invalid quoted filter value");
      }
      if (typeof text !== "string") invalid("Invalid filter value");
      tokens.push({ text, quoted: true });
      offset += quoted.length;
      continue;
    }
    const text = /^(?:!=|<=|>=|[():=<>]|[^\s():=<>!]+)/.exec(rest)?.[0];
    if (!text) invalid("Invalid filter expression");
    tokens.push({ text, quoted: false });
    offset += text.length;
  }
  return tokens;
}

/** Parse a filter literal according to its declared field type. */
function scalar(token: Token, type: FieldType): Scalar {
  if (!token.quoted && token.text === "null") return null;
  if (type === "boolean") {
    if (!token.quoted && (token.text === "true" || token.text === "false"))
      return token.text === "true";
    return invalid("Expected true, false, or null in filter");
  }
  if (type === "number") {
    const value = Number(token.text);
    if (token.quoted || !token.text.trim() || !Number.isFinite(value))
      invalid("Expected a number in filter");
    return value;
  }
  if (type === "serial" && !/^\d+$/.test(token.text))
    invalid("Expected a decimal serial in filter");
  return token.text;
}

/** Compare scalar values with nulls first and serials in numeric order. */
function compare(a: unknown, b: unknown, type: FieldType): number {
  if (a == null && b == null) return 0;
  if (a == null) return -1;
  if (b == null) return 1;
  if (type === "serial") {
    const left = BigInt(String(a));
    const right = BigInt(String(b));
    if (left < right) return -1;
    if (left > right) return 1;
    return 0;
  }
  if (a === b) return 0;
  return a < b ? -1 : 1;
}

/** Evaluate one comparison, including substring and edge-wildcard matching. */
function matches(
  value: unknown,
  expected: Scalar,
  operator: string,
  type: FieldType,
): boolean {
  if (operator === ":") {
    return (
      typeof value === "string" &&
      typeof expected === "string" &&
      value.toLowerCase().includes(expected.toLowerCase())
    );
  }
  if (
    (operator === "=" || operator === "!=") &&
    type === "string" &&
    typeof expected === "string" &&
    expected.includes("*")
  ) {
    const pattern = expected
      .split("*")
      .map((s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
      .join(".*");
    const equal =
      typeof value === "string" && new RegExp(`^${pattern}$`, "s").test(value);
    return operator === "=" ? equal : !equal;
  }
  const order = compare(value, expected, type);
  switch (operator) {
    case "=":
      return order === 0;
    case "!=":
      return order !== 0;
    case "<":
      return order < 0;
    case "<=":
      return order <= 0;
    case ">":
      return order > 0;
    case ">=":
      return order >= 0;
    default:
      return invalid(`Invalid filter operator "${operator}"`);
  }
}

/** Parse and validate a filter against typed fields, with OR before AND. */
export function parseFilter(
  expression: string,
  fields: Field[],
): FilterExpression {
  const tokens = tokenize(expression);
  let index = 0;
  const peek = () => tokens[index]?.text;
  const take = () => tokens[index++];
  /** Parse a comparison, negation, or parenthesized expression. */
  function term(): FilterExpression {
    const token = tokens[index];
    if (
      token &&
      !token.quoted &&
      token.text.startsWith("-") &&
      token.text !== "-"
    ) {
      token.text = token.text.slice(1);
      return { kind: "not", operand: term() };
    }
    if (peek() === "NOT" || peek() === "-") {
      take();
      return { kind: "not", operand: term() };
    }
    if (peek() === "(") {
      take();
      const predicate = and();
      if (take()?.text !== ")")
        invalid("Missing closing parenthesis in filter");
      return predicate;
    }
    const name = take();
    const operator = take();
    const value = take();
    const field = fields.find(
      (candidate) => candidate.path === name?.text && candidate.type,
    );
    if (!field?.type || !operator || !value || name?.quoted)
      invalid("Invalid or unknown filter field");
    if (!["=", "!=", "<", "<=", ">", ">=", ":"].includes(operator.text))
      invalid("Invalid filter operator");
    if (operator.text === ":" && field.type !== "string")
      invalid("Substring matching requires a string field");
    if (
      ["boolean", "enum"].includes(field.type) &&
      !["=", "!="].includes(operator.text)
    ) {
      invalid("Boolean and enum fields support equality only");
    }
    if (!value.quoted && ["AND", "OR", "NOT", "(", ")"].includes(value.text)) {
      invalid("Expected a filter value");
    }
    if (
      value.text.includes("*") &&
      (!value.quoted ||
        field.type !== "string" ||
        !/^\*?[^*]*\*?$/.test(value.text) ||
        !["=", "!="].includes(operator.text))
    )
      invalid(
        "Wildcards are only supported at the edges of quoted string values",
      );
    const expected = scalar(value, field.type);
    return {
      kind: "comparison",
      field: { path: field.path, type: field.type },
      operator: operator.text,
      value: expected,
    };
  }
  /** Parse an OR group; AIP-160 gives OR higher precedence than AND. */
  function or(): FilterExpression {
    let left = term();
    while (peek() === "OR") {
      take();
      left = { kind: "or", left, right: term() };
    }
    return left;
  }
  /** Parse AND groups over the higher-precedence OR expressions. */
  function and(): FilterExpression {
    let left = or();
    while (peek() === "AND") {
      take();
      left = { kind: "and", left, right: or() };
    }
    return left;
  }
  if (!tokens.length) invalid("Filter must not be empty");
  const predicate = and();
  if (index !== tokens.length) invalid("Unexpected token in filter");
  return predicate;
}

/** Compile a validated filter expression into an in-memory row predicate. */
export function filterPredicate(expression: FilterExpression): Predicate {
  switch (expression.kind) {
    case "comparison":
      return (item) =>
        matches(
          fieldValue(item, expression.field.path),
          expression.value,
          expression.operator,
          expression.field.type,
        );
    case "not": {
      const predicate = filterPredicate(expression.operand);
      return (item) => !predicate(item);
    }
    case "and": {
      const left = filterPredicate(expression.left);
      const right = filterPredicate(expression.right);
      return (item) => left(item) && right(item);
    }
    case "or": {
      const left = filterPredicate(expression.left);
      const right = filterPredicate(expression.right);
      return (item) => left(item) || right(item);
    }
  }
}

/** Parse and validate comma-separated scalar sort fields and directions. */
export function sortFields(
  raw: string,
  fields: Field[],
): { path: string; type: FieldType; descending: boolean }[] {
  return raw.split(",").map((part) => {
    const match = /^\s*([^\s,]+)(?:\s+(asc|desc))?\s*$/i.exec(part);
    const field = fields.find(
      (candidate) => candidate.path === match?.[1] && candidate.type,
    );
    if (!match || !field?.type) invalid(`Invalid sort field "${part.trim()}"`);
    return {
      path: field.path,
      type: field.type,
      descending: match[2]?.toLowerCase() === "desc",
    };
  });
}

/** Shape an already-snapshotted collection and preserve source indexes for selection markers. */
export function shapeCollection(
  items: Record<string, unknown>[],
  schema: Field[],
  defaultFields: string[] | undefined,
  options: ShapingOptions,
): ShapedCollection {
  if (options.fields !== undefined && options.fieldPreview !== undefined)
    invalid(
      "Field selection options cannot be combined: --fields, --field-preview",
    );
  let chosen = defaultFields ?? schema.map((field) => field.path);
  if (options.fields !== undefined) chosen = paths(options.fields);
  else if (options.fieldPreview !== undefined)
    chosen = schema.map((field) => field.path);
  const unknown = chosen.filter(
    (path) => !schema.some((field) => field.path === path),
  );
  const selectedFields = chosen.filter((path) => !unknown.includes(path));
  const preview =
    options.fieldPreview ??
    (options.fields === undefined && defaultFields === undefined
      ? "20"
      : "all");
  const fieldIndexes = indexesForPreview(
    selectedFields.length,
    preview === "all"
      ? selectedFields.length
      : parseCount(preview, "--field-preview", false),
  );
  const shownFields = fieldIndexes
    .map((index) => selectedFields[index])
    .filter((path): path is string => path !== undefined);
  let ordered = items.map((item, index) => ({ item, index }));
  if (options.filter !== undefined) {
    const predicate = filterPredicate(parseFilter(options.filter, schema));
    ordered = ordered.filter(({ item }) => predicate(item));
  }
  if (options.sort !== undefined) {
    const sorting = sortFields(options.sort, schema);
    ordered.sort((a, b) => {
      for (const field of sorting) {
        const order = compare(
          fieldValue(a.item, field.path),
          fieldValue(b.item, field.path),
          field.type,
        );
        if (order) return field.descending ? -order : order;
      }
      return 0;
    });
  }
  if (options.reverse) ordered.reverse();
  const indexes = itemIndexes(ordered.length, options);
  const returned = indexes
    .map((index) => ordered[index])
    .filter((entry) => entry !== undefined);
  const absent = shownFields.filter(
    (path) =>
      returned.length > 0 &&
      returned.every(({ item }) => fieldValue(item, path) === undefined),
  );
  const unmatched = [...unknown, ...absent];
  const projected = returned.map(({ item }) => {
    const output: Record<string, unknown> = {};
    for (const path of shownFields) {
      const value = fieldValue(item, path);
      if (value !== undefined) putField(output, path, structuredClone(value));
    }
    return output;
  });
  const omittedItems = ordered.length - returned.length;
  const omittedFields = selectedFields.length - shownFields.length;
  return {
    result: {
      items: projected,
      item_ranges: ranges(indexes),
      total_items: ordered.length,
      omitted_items: omittedItems,
      total_fields: selectedFields.length,
      omitted_fields: omittedFields,
      is_complete: omittedItems === 0 && omittedFields === 0,
      ...(unmatched.length ? { unmatched_fields: unmatched } : {}),
    },
    indexes: returned.map(({ index }) => index),
    fields: selectedFields,
    fieldIndexes,
  };
}
