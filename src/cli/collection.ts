import type { ShapedCollection } from "../actions/collection/shaping.ts";

/** Read a dotted field path from a projected row. */
function valueAt(record: Record<string, unknown>, path: string): unknown {
  let value: unknown = record;
  for (const part of path.split(".")) {
    if (value === null || typeof value !== "object") return undefined;
    value = (value as Record<string, unknown>)[part];
  }
  return value;
}

/** Convert a cell to text, using JSON for objects and blanks for nulls. */
function text(value: unknown): string {
  if (value === undefined || value === null) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

/** Escape delimiters and controls so a cell stays on one terminal line. */
function tableCell(value: string): string {
  let result = "";
  for (const char of value) {
    const code = char.codePointAt(0) ?? 0;
    if (char === "|") result += "\\|";
    else if (char === "\n") result += "\\n";
    else if (char === "\r") result += "\\r";
    else if (char === "\t") result += "\\t";
    else if (code < 32 || (code >= 127 && code <= 159))
      result += `\\u${code.toString(16).padStart(4, "0")}`;
    else result += char;
  }
  return result;
}

/** Render rows and omission markers; selected is an index into the returned items. */
export function collectionTable(
  shaped: ShapedCollection,
  selected: number | null,
  itemLabel: string,
): string[] {
  const { result, fields, fieldIndexes } = shaped;
  const headers: string[] = [];
  const columns: (string | null)[] = [];
  let previous = -1;
  for (const index of fieldIndexes) {
    if (index > previous + 1) {
      columns.push(null);
      headers.push("...");
    }
    const field = fields[index];
    if (field !== undefined) {
      columns.push(field);
      headers.push(tableCell(field));
    }
    previous = index;
  }
  if (previous < fields.length - 1) {
    columns.push(null);
    headers.push("...");
  }
  const rows = result.items.map((item) =>
    columns.map((field) =>
      field === null ? "..." : tableCell(text(valueAt(item, field))),
    ),
  );
  const widths = headers.map((header, i) =>
    rows.reduce(
      (width, row) => Math.max(width, Bun.stringWidth(row[i] ?? "")),
      Bun.stringWidth(header),
    ),
  );
  const omittedRows = (count: number) =>
    `... ${count} ${count === 1 ? "row" : "rows"} omitted ...`;
  let end = 0;
  let largestGap = 0;
  for (const range of result.item_ranges) {
    largestGap = Math.max(largestGap, range.start - end);
    end = range.end;
  }
  largestGap = Math.max(largestGap, result.total_items - end);
  const contentWidth = Math.max(
    widths.reduce((sum, width) => sum + width, 0) +
      Math.max(0, widths.length - 1) * 3,
    largestGap ? Bun.stringWidth(omittedRows(largestGap)) : 0,
  );
  const pad = (value: string) =>
    value + " ".repeat(contentWidth - Bun.stringWidth(value));
  const line = (marker: string, row: string[]) => {
    const cells = row
      .map(
        (cell, i) =>
          cell + " ".repeat((widths[i] ?? 0) - Bun.stringWidth(cell)),
      )
      .join(" | ");
    return `${marker} | ${pad(cells)} |`;
  };
  const output = [line(" ", headers)];
  let outputIndex = 0;
  let next = 0;
  for (const range of result.item_ranges) {
    if (range.start > next)
      output.push(`  | ${pad(omittedRows(range.start - next))} |`);
    for (let i = range.start; i < range.end; i++) {
      output.push(
        line(outputIndex === selected ? "●" : " ", rows[outputIndex] ?? []),
      );
      outputIndex++;
    }
    next = range.end;
  }
  if (next < result.total_items)
    output.push(`  | ${pad(omittedRows(result.total_items - next))} |`);
  const fieldCount = result.omitted_fields
    ? `; ${result.total_fields - result.omitted_fields} of ${result.total_fields} fields shown`
    : "";
  output.push(
    `Returned ${result.items.length} of ${result.total_items} ${itemLabel}${fieldCount}.`,
  );
  return output;
}

/** Render a detail object as indented fields, retaining their original names. */
export function detailLines(detail: Record<string, unknown>): string[] {
  return Object.entries(detail).flatMap(([field, value]) =>
    detailField(field, value, ""),
  );
}

/** Render a named detail field and recursively indent structured values. */
function detailField(field: string, value: unknown, indent: string): string[] {
  const label = `${indent}${field}:`;
  if (value === null || value === undefined) return [`${label} (none)`];
  if (Array.isArray(value)) {
    if (!value.length) return [`${label} []`];
    return [label, ...value.flatMap((item) => detailItem(item, `${indent}  `))];
  }
  if (typeof value === "object") {
    const entries = Object.entries(value);
    if (!entries.length) return [`${label} {}`];
    return [
      label,
      ...entries.flatMap(([key, item]) =>
        detailField(key, item, `${indent}  `),
      ),
    ];
  }
  if (typeof value === "string" && value.includes("\n")) {
    return [label, ...value.split("\n").map((line) => `${indent}  ${line}`)];
  }
  return [`${label} ${value === "" ? '""' : String(value)}`];
}

/** Render an array item, including multiline and nested values. */
function detailItem(value: unknown, indent: string): string[] {
  if (value !== null && typeof value === "object" && !Array.isArray(value)) {
    const entries = Object.entries(value);
    if (entries.length) {
      const lines = entries.flatMap(([key, item]) =>
        detailField(key, item, `${indent}  `),
      );
      const [first, ...rest] = lines;
      return [`${indent}- ${first?.slice(indent.length + 2) ?? ""}`, ...rest];
    }
  }
  if (Array.isArray(value) && value.length) {
    return [
      `${indent}-`,
      ...value.flatMap((item) => detailItem(item, `${indent}  `)),
    ];
  }
  if (typeof value === "string" && value.includes("\n")) {
    const [first, ...rest] = value.split("\n");
    return [
      `${indent}- ${first ?? ""}`,
      ...rest.map((line) => `${indent}  ${line}`),
    ];
  }
  let rendered: string;
  if (value === null || value === undefined) rendered = "(none)";
  else if (typeof value === "object")
    rendered = Array.isArray(value) ? "[]" : "{}";
  else rendered = value === "" ? '""' : String(value);
  return [`${indent}- ${rendered}`];
}
