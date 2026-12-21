// The built-in `table` plugin. It runs in the sandbox like any other plugin,
// so it reaches the table only through its proxy.

import { definePlugin, type ObjectContext } from "@deephaven/cli-plugin";
import type { dh } from "@deephaven/jsapi-types";

/** Rows and columns shown at most, split between the first and last half. */
const MAX_ROWS = 20;
const MAX_COLUMNS = 20;

type Cell = string | number | boolean | null;

interface Range {
  start: number;
  end: number;
}

interface Shaped {
  columns: { name: string; type: string }[];
  items: Record<string, Cell>[];
  item_ranges: Range[];
  total_items: number;
  omitted_items: number;
  total_fields: number;
  omitted_fields: number;
  is_complete: boolean;
}

/** All of `count` when it fits in `max`, else its first and last halves. */
function preview(count: number, max: number): Range[] {
  if (count <= max) return count ? [{ start: 0, end: count }] : [];
  const half = max / 2;
  return [
    { start: 0, end: half },
    { start: count - half, end: count },
  ];
}

/** Reads the rows and columns `table` shows. */
async function shape(ctx: ObjectContext): Promise<Shaped> {
  const table = ctx.object.value as dh.Table;
  const reverse = ctx.options.reverse === true;
  const all = table.columns;
  const columnRanges = preview(all.length, MAX_COLUMNS);
  const columns = columnRanges.flatMap((r) => all.slice(r.start, r.end));
  const total = table.size;
  const rowRanges = preview(total, MAX_ROWS);

  let rows: Cell[][] = [];
  let subscription: dh.TableViewportSubscription | undefined;
  for (const range of rowRanges) {
    subscription = table.setViewport(range.start, range.end - 1, columns);
    const data = await table.getViewportData();
    for (const row of data.rows) {
      rows.push(columns.map((c) => cellValue(row.get(c), c.type)));
    }
  }
  subscription?.close();
  // Reversed, the table's last rows come first, so the same ranges hold the
  // rows shown, counted from the end.
  if (reverse) rows = rows.reverse();

  const omittedRows = total - rows.length;
  const omittedColumns = all.length - columns.length;
  return {
    columns: columns.map((c) => ({ name: c.name, type: c.type })),
    items: rows.map((cells) =>
      Object.fromEntries(columns.map((c, i) => [c.name, cells[i] ?? null])),
    ),
    item_ranges: rowRanges,
    total_items: total,
    omitted_items: omittedRows,
    total_fields: all.length,
    omitted_fields: omittedColumns,
    is_complete: omittedRows === 0 && omittedColumns === 0,
  };
}

/** A wrapper cell, such as a `LongWrapper`, as its proxy offers it. */
interface Wrapper {
  asNumber(): number;
  toString(): string;
}

/** A cell as JSON: wrapper and special values become numbers or strings. */
function cellValue(value: unknown, type: string): Cell {
  if (value === null || value === undefined) return null;
  if (typeof value === "number") {
    if (type === "char") return String.fromCharCode(value);
    return Number.isFinite(value) ? value : String(value);
  }
  if (typeof value === "string" || typeof value === "boolean") return value;
  const wrapper = value as Wrapper;
  switch (type) {
    case "java.time.Instant":
    case "java.time.ZonedDateTime":
      return isoInstant(BigInt(wrapper.toString()));
    case "long": {
      const n = wrapper.asNumber();
      return Number.isSafeInteger(n) ? n : wrapper.toString();
    }
    default:
      return wrapper.toString();
  }
}

const NANOS = 1_000_000_000n;

/** Nanoseconds since the epoch as ISO-8601 UTC, with only the digits needed. */
function isoInstant(nanos: bigint): string {
  let seconds = nanos / NANOS;
  if (nanos < 0n && seconds * NANOS !== nanos) seconds -= 1n;
  const fraction = nanos - seconds * NANOS;
  const date = new Date(Number(seconds) * 1000).toISOString().slice(0, 19);
  if (fraction === 0n) return `${date}Z`;
  return `${date}.${fraction.toString().padStart(9, "0").replace(/0+$/, "")}Z`;
}

/** Cell width before `…`, by default; `--truncate 0` turns it off. */
const TRUNCATE = 40;

/** A control character as an escape, so each row stays one line. */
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

/** A cell as CSV, escaped and cut to `limit` characters. */
function displayCell(
  cell: Cell,
  limit: number,
): { text: string; truncated: boolean } {
  const raw = cell === null ? "null" : String(cell);
  const chars = Array.from(escapeControls(raw));
  const truncated = limit > 0 && chars.length > limit;
  const shown = truncated
    ? `${chars.slice(0, limit - 1).join("")}…`
    : chars.join("");
  return {
    text: csvCell(shown, cell === "" || cell === "null"),
    truncated,
  };
}

/** The rows as CSV, then a blank line and the counts. */
function render(s: Shaped, truncate: number): string[] {
  let truncated = false;
  const rows = s.items.map((item) => {
    const cells = s.columns.map((c) => {
      const cell = displayCell(item[c.name] ?? null, truncate);
      if (cell.truncated) truncated = true;
      return cell.text;
    });
    if (cells.length === 1 && cells[0] === "") cells[0] = '""';
    return cells.join(",");
  });
  const header = s.columns
    .map((c) => csvCell(escapeControls(c.name)))
    .join(",");
  const columns = s.omitted_fields
    ? `; ${s.columns.length} of ${s.total_fields} columns shown`
    : "";
  const lines = [
    header,
    ...rows,
    "",
    `Returned ${s.items.length} of ${s.total_items} rows${columns}.`,
  ];
  if (s.omitted_items) {
    const ranges = s.item_ranges.map((r) => `[${r.start},${r.end})`).join(", ");
    lines.push(`Item ranges: ${ranges}.`);
  }
  if (truncated)
    lines.push(
      "Some cells truncated; use --truncate 0 or -o json for full values.",
    );
  return lines;
}

export default definePlugin({
  cliVersion: "*",
  views: {
    table: {
      description: "Show a table's rows.",
      types: ["Table"],
      options: {
        reverse: {
          type: "boolean",
          description: "Show rows from last to first.",
        },
        truncate: {
          type: "number",
          default: TRUNCATE,
          description:
            "Limit each cell to N characters; 0 for no limit. Text output only.",
        },
      },
      fields: {
        columns: {
          type: "array",
          description: "Each column shown: name and type.",
        },
        items: {
          type: "array",
          description: "Each row shown, keyed by column name.",
        },
        item_ranges: {
          type: "array",
          description:
            "Which rows items holds: zero-based, end-exclusive ranges.",
        },
        total_items: { type: "number", description: "The table's row count." },
        omitted_items: { type: "number", description: "Rows not in items." },
        total_fields: {
          type: "number",
          description: "The table's column count.",
        },
        omitted_fields: {
          type: "number",
          description: "Columns not in columns.",
        },
        is_complete: {
          type: "boolean",
          description: "True when no rows or columns are omitted.",
        },
      },
      async json(ctx) {
        return await shape(ctx);
      },
      async lines(ctx) {
        const truncate = ctx.options.truncate ?? TRUNCATE;
        if (
          typeof truncate === "number" &&
          Number.isInteger(truncate) &&
          truncate >= 0
        )
          return render(await shape(ctx), truncate);
        return ctx.fail(
          "usage",
          "--truncate must be a whole number, 0 or more.",
        );
      },
    },
  },
});
