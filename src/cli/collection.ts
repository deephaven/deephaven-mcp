import type { ShapedCollection } from "../actions/collection/shaping.ts";

const CELL_WIDTH = 40;
const DEFAULT_TRUNCATE = 40;
const graphemes = new Intl.Segmenter(undefined, { granularity: "grapheme" });

/** Read a dotted field path from a projected row. */
function valueAt(record: Record<string, unknown>, path: string): unknown {
  let value: unknown = record;
  for (const part of path.split(".")) {
    if (value === null || typeof value !== "object") return undefined;
    value = (value as Record<string, unknown>)[part];
  }
  return value;
}

/** Convert a cell to text, distinguishing null, missing, and empty values. */
function text(value: unknown): string {
  if (value === undefined) return "";
  if (value === null) return "null";
  if (
    typeof value === "string" &&
    (value === "" || value === "null" || value.startsWith('"'))
  )
    return JSON.stringify(value);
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

/** Truncate and wrap a cell without splitting graphemes or escaped characters. */
function displayCell(
  raw: string,
  limit: number,
): { lines: string[]; truncated: boolean } {
  const escaped = tableCell(raw);
  const total = Bun.stringWidth(escaped);
  const truncated = limit > 0 && total > limit;
  if (!truncated && total <= CELL_WIDTH)
    return { lines: [escaped], truncated: false };
  const lines: string[] = [];
  let current = "";
  let width = 0;
  let used = 0;
  const append = (part: string, partWidth: number) => {
    if (width > 0 && width + partWidth > CELL_WIDTH) {
      lines.push(current);
      current = "";
      width = 0;
    }
    current += part;
    width += partWidth;
  };
  for (const { segment } of graphemes.segment(raw)) {
    const part = tableCell(segment);
    const partWidth = Bun.stringWidth(part);
    if (truncated && used + partWidth > limit - 1) break;
    append(part, partWidth);
    used += partWidth;
  }
  if (truncated) append("…", 1);
  lines.push(current);
  return { lines, truncated };
}

/** Fit a field path to its data column or wrap it at dots. */
function headerCell(path: string, dataWidth: number): string[] {
  const escaped = tableCell(path);
  if (Bun.stringWidth(escaped) <= dataWidth) return [escaped];
  const parts = path.split(".");
  return parts.flatMap(
    (part, index) =>
      displayCell(index < parts.length - 1 ? `${part}.` : part, 0).lines,
  );
}

/** Render rows and omission markers; selected is an index into the returned items. */
export function collectionTable(
  shaped: ShapedCollection,
  selected: number | null,
  itemLabel: string,
  truncate = DEFAULT_TRUNCATE,
  terminalWidth?: number,
): string[] {
  const { result, fields, fieldIndexes } = shaped;
  const columns: (string | null)[] = [];
  let previous = -1;
  for (const index of fieldIndexes) {
    if (index > previous + 1) {
      columns.push(null);
    }
    const field = fields[index];
    if (field !== undefined) {
      columns.push(field);
    }
    previous = index;
  }
  if (previous < fields.length - 1) {
    columns.push(null);
  }
  let truncated = false;
  const rows = result.items.map((item) =>
    columns.map((field) => {
      if (field === null) return ["..."];
      const cell = displayCell(text(valueAt(item, field)), truncate);
      if (cell.truncated) truncated = true;
      return cell.lines;
    }),
  );
  const dataWidths = columns.map((_, i) =>
    rows.reduce(
      (width, row) =>
        (row[i] ?? []).reduce(
          (max, cellLine) => Math.max(max, Bun.stringWidth(cellLine)),
          width,
        ),
      0,
    ),
  );
  const headers = columns.map((field, i) =>
    field === null ? ["..."] : headerCell(field, dataWidths[i] ?? 0),
  );
  const widths = headers.map((header, i) =>
    header.reduce(
      (max, cellLine) => Math.max(max, Bun.stringWidth(cellLine)),
      dataWidths[i] ?? 0,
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
  const line = (marker: string, row: string[], border = "|") => {
    const cells = row
      .map(
        (cell, i) =>
          cell + " ".repeat((widths[i] ?? 0) - Bun.stringWidth(cell)),
      )
      .join(" | ");
    return `${marker} ${border} ${pad(cells)} |`;
  };
  const output: string[] = [];
  const headerHeight = headers.reduce(
    (max, header) => Math.max(max, header.length),
    1,
  );
  for (let headerLine = 0; headerLine < headerHeight; headerLine++)
    output.push(
      line(
        " ",
        headers.map((header) => header[headerLine] ?? ""),
      ),
    );
  let outputIndex = 0;
  let next = 0;
  for (const range of result.item_ranges) {
    if (range.start > next)
      output.push(`  | ${pad(omittedRows(range.start - next))} |`);
    for (let i = range.start; i < range.end; i++) {
      const row = rows[outputIndex] ?? [];
      const height = row.reduce((max, cell) => Math.max(max, cell.length), 1);
      for (let rowLine = 0; rowLine < height; rowLine++) {
        output.push(
          line(
            rowLine === 0 && outputIndex === selected ? "●" : " ",
            row.map((cell) => cell[rowLine] ?? ""),
            rowLine === 0 ? "|" : "/",
          ),
        );
      }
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
  if (truncated)
    output.push(
      "Some cells truncated; use --truncate 0 or -o json for full values.",
    );
  const tableWidth = contentWidth + 6;
  if (
    terminalWidth !== undefined &&
    Number.isFinite(terminalWidth) &&
    terminalWidth > 0 &&
    tableWidth > terminalWidth
  ) {
    output.push(
      `Table width: ${tableWidth}; terminal width: ${terminalWidth}.`,
      "Widen the terminal, select fewer fields with --fields, or use -o json.",
    );
  }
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
