import { styleText } from "node:util";
import type { ShapedCollection } from "../actions/collection/shaping.ts";

const DEFAULT_TRUNCATE = 40;
// csvlens's dark-terminal column palette.
const CSV_COLORS = [
  "253;151;31",
  "102;217;239",
  "190;132;255",
  "249;38;114",
  "230;219;116",
] as const;
const graphemes = new Intl.Segmenter(undefined, { granularity: "grapheme" });

function valueAt(record: Record<string, unknown>, path: string): unknown {
  let value: unknown = record;
  for (const part of path.split(".")) {
    if (value === null || typeof value !== "object") return undefined;
    value = (value as Record<string, unknown>)[part];
  }
  return value;
}

function escapeControls(value: string): string {
  let result = "";
  for (const char of value) {
    const code = char.codePointAt(0) ?? 0;
    if (char === "\n") result += "\\n";
    else if (char === "\r") result += "\\r";
    else if (char === "\t") result += "\\t";
    else if (code < 32 || (code >= 127 && code <= 159))
      result += `\\u${code.toString(16).padStart(4, "0")}`;
    else result += char;
  }
  return result;
}

function csvCell(value: string, forceQuote = false): string {
  return forceQuote || /[",]/.test(value)
    ? `"${value.replaceAll('"', '""')}"`
    : value;
}

function cellText(value: unknown): string {
  if (value === undefined) return "";
  if (value === null) return "null";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function displayCell(
  value: unknown,
  limit: number,
): { text: string; truncated: boolean } {
  const raw = cellText(value);
  const escaped = escapeControls(raw);
  const truncated = limit > 0 && Bun.stringWidth(escaped) > limit;
  let displayed = escaped;
  if (truncated) {
    displayed = "";
    let width = 0;
    for (const { segment } of graphemes.segment(raw)) {
      const part = escapeControls(segment);
      const partWidth = Bun.stringWidth(part);
      if (width + partWidth > limit - 1) break;
      displayed += part;
      width += partWidth;
    }
    displayed += "…";
  }
  return {
    text: csvCell(displayed, value === "" || value === "null"),
    truncated,
  };
}

/** Render CSV records followed by collection metadata. */
export function collectionCsv(
  shaped: ShapedCollection,
  selected: number | null,
  itemLabel: string,
  truncate = DEFAULT_TRUNCATE,
): string[] {
  const { result, fields, fieldIndexes } = shaped;
  const columns = fieldIndexes.flatMap((index) => {
    const field = fields[index];
    return field === undefined ? [] : [field];
  });
  const color =
    Boolean(process.stdout.isTTY) &&
    process.env.FORCE_COLOR !== undefined &&
    !process.env.NO_COLOR &&
    styleText("cyan", "x", { stream: process.stdout }) !== "x";
  const paintCell = (cell: string, index: number, header = false): string => {
    if (!color || !cell) return cell;
    const columnColor = CSV_COLORS[index % CSV_COLORS.length] ?? CSV_COLORS[0];
    const text = header
      ? styleText("bold", cell, { stream: process.stdout })
      : cell;
    return `\x1b[38;2;${columnColor}m${text}\x1b[39m`;
  };
  let truncated = false;
  const rows = result.items.map((item) => {
    const cells = columns.map((field) => {
      const cell = displayCell(valueAt(item, field), truncate);
      if (cell.truncated) truncated = true;
      return cell.text;
    });
    if (cells.length === 1 && cells[0] === "") cells[0] = '""';
    return cells.map((cell, index) => paintCell(cell, index)).join(",");
  });
  const output = [
    columns
      .map((field, index) =>
        paintCell(csvCell(escapeControls(field)), index, true),
      )
      .join(","),
    ...rows,
    "",
  ];
  const fieldCount = result.omitted_fields
    ? `; ${result.total_fields - result.omitted_fields} of ${result.total_fields} fields shown`
    : "";
  output.push(
    `Returned ${result.items.length} of ${result.total_items} ${itemLabel}${fieldCount}.`,
  );
  if (result.omitted_items) {
    const ranges = result.item_ranges
      .map((range) => `[${range.start},${range.end})`)
      .join(", ");
    output.push(`Item ranges: ${ranges || "none"}.`);
  }
  if (selected !== null)
    output.push(`Selected row: ${selected + 1} (1-based, excluding header).`);
  if (color) {
    for (let i = rows.length + 2; i < output.length; i++) {
      output[i] = styleText("dim", output[i] ?? "", { stream: process.stdout });
    }
  }
  if (truncated)
    output.push(
      "Some cells truncated; use --truncate 0 or -o json for full values.",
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
