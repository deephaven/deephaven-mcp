import type { dh } from "@deephaven/jsapi-types";
import { DhError, timeoutMs, withTimeout } from "../../errors.ts";
import {
  type FilterExpression,
  itemIndexes,
  ranges,
  type ShapingOptions,
} from "./shaping.ts";

/** Snapshot a frozen table, optionally limiting its rows to the requested selection. */
export async function snapshotTableSelection(
  table: dh.Table,
  api: typeof dh,
  columns: dh.Column[],
  options: ShapingOptions,
  bounded: boolean,
): Promise<{ rows: dh.Row[]; indexes: number[]; total: number }> {
  const total = table.size;
  if (!Number.isSafeInteger(total) || total < 0)
    throw new DhError(
      "server_unreachable",
      "Table snapshot has an invalid size",
    );
  const indexes = bounded ? itemIndexes(total, options) : [];
  const count = bounded ? indexes.length : total;
  if (!count) return { rows: [], indexes, total };
  const selection = bounded
    ? api.RangeSet.ofRanges(
        ranges(indexes).map((range) =>
          api.RangeSet.ofRange(range.start, range.end - 1),
        ),
      )
    : api.RangeSet.ofRange(0, total - 1);
  const { rows } = await withTimeout(
    table.createSnapshot({ rows: selection, columns }),
    timeoutMs(),
    () => new DhError("server_unreachable", "Timed out reading table snapshot"),
  );
  if (rows.length !== count)
    throw new DhError(
      "server_unreachable",
      "Table snapshot returned an unexpected number of rows",
    );
  return { rows, indexes, total };
}

/** Whether the whole predicate can be evaluated before selecting a viewport. */
export function tableFilterComplete(
  expression: FilterExpression,
  columns: Readonly<Record<string, string>>,
): boolean {
  if (expression.kind === "not")
    return tableFilterComplete(expression.operand, columns);
  if (expression.kind === "and" || expression.kind === "or")
    return (
      tableFilterComplete(expression.left, columns) &&
      tableFilterComplete(expression.right, columns)
    );
  if (!columns[expression.field.path] || expression.operator === ":")
    return false;
  if (expression.value === null) return expression.operator === "=";
  if (expression.field.type === "serial") return expression.operator === "=";
  return true;
}

/** Compile only predicates whose table columns preserve the collection's values. */
export function tableFilter(
  expression: FilterExpression,
  table: dh.Table,
  api: typeof dh,
  columns: Readonly<Record<string, string>>,
): dh.FilterCondition | undefined {
  if (expression.kind === "not") {
    if (!tableFilterComplete(expression.operand, columns)) return undefined;
    return tableFilter(expression.operand, table, api, columns)?.not();
  }
  if (expression.kind === "and" || expression.kind === "or") {
    const left = tableFilter(expression.left, table, api, columns);
    const right = tableFilter(expression.right, table, api, columns);
    if (expression.kind === "or")
      return left && right ? left.or(right) : undefined;
    return left && right ? left.and(right) : (left ?? right);
  }
  const { field, operator, value } = expression;
  const columnName = columns[field.path];
  if (!columnName) return undefined;
  const column = table.findColumn(columnName).filter();
  if (value === null) {
    if (operator === "=") return column.isNull();
    return undefined;
  }
  if (field.type === "serial") {
    if (operator !== "=") return undefined;
    return column.eq(
      api.FilterValue.ofString(BigInt(String(value)).toString()),
    );
  }
  if (typeof value === "string" && value.includes("*")) {
    const pattern = value
      .split("*")
      .map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
      .join(".*");
    const match = column.matches(api.FilterValue.ofString(`(?s)^${pattern}$`));
    return operator === "=" ? match : match.not().or(column.isNull());
  }
  if (operator === ":" && typeof value === "string")
    return column.containsIgnoreCase(api.FilterValue.ofString(value));
  let literal: dh.FilterValue;
  if (typeof value === "string") literal = api.FilterValue.ofString(value);
  else if (typeof value === "boolean")
    literal = api.FilterValue.ofBoolean(value);
  else literal = api.FilterValue.ofNumber(value);
  switch (operator) {
    case "=":
      return column.eq(literal);
    case "!=":
      return column.notEq(literal).or(column.isNull());
    case "<":
      return column.lessThan(literal).or(column.isNull());
    case "<=":
      return column.lessThanOrEqualTo(literal).or(column.isNull());
    case ">":
      return column.greaterThan(literal);
    case ">=":
      return column.greaterThanOrEqualTo(literal);
    default:
      return undefined;
  }
}
