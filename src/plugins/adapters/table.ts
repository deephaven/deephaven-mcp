import type { dh } from "@deephaven/jsapi-types";
import {
  Adapter,
  type AdapterScope,
  cantTake,
  type OnlyJsApiMembers,
  PluginTypeError,
} from "../adapter.ts";

/** A table event's `detail`, by event name. */
const TABLE_EVENTS = {
  updated: (scope: AdapterScope, detail: unknown) =>
    new ViewportDataAdapter(scope, detail as dh.ViewportData),
};

export class TableAdapter extends Adapter {
  static override readonly typeName: string = "Table";
  static readonly checked: OnlyJsApiMembers<TableAdapter, dh.Table> = true;
  readonly #table: dh.Table;

  constructor(scope: AdapterScope, table: dh.Table) {
    super(scope);
    this.#table = table;
  }

  get size(): number {
    return this.#table.size;
  }

  get columns(): ColumnAdapter[] {
    return this.#table.columns.map((c) => new ColumnAdapter(this.scope, c));
  }

  setViewport(
    firstRow: number,
    lastRow: number,
    columns?: ColumnAdapter[] | null,
  ): TableViewportSubscriptionAdapter {
    if (typeof firstRow !== "number" || typeof lastRow !== "number") {
      throw cantTake(this, "setViewport");
    }
    const real =
      columns == null
        ? undefined
        : ColumnAdapter.unwrapAll(this, "setViewport", columns);
    return new TableViewportSubscriptionAdapter(
      this.scope,
      this.#table.setViewport(firstRow, lastRow, real),
    );
  }

  async getViewportData(): Promise<ViewportDataAdapter> {
    return new ViewportDataAdapter(
      this.scope,
      await this.#table.getViewportData(),
    );
  }

  addEventListener(
    name: string,
    callback: (e: EventAdapter) => void,
  ): () => void {
    return listen(this, this.#table, TABLE_EVENTS, name, callback);
  }

  close(): void {
    this.#table.close();
  }

  /** The table behind `value`, if it's a table adapter. */
  static unwrap(value: unknown): dh.Table | undefined {
    return value instanceof TableAdapter ? value.#table : undefined;
  }
}

export class ColumnAdapter extends Adapter {
  static override readonly typeName: string = "Column";
  static readonly checked: OnlyJsApiMembers<ColumnAdapter, dh.Column> = true;
  readonly #column: dh.Column;

  constructor(scope: AdapterScope, column: dh.Column) {
    super(scope);
    this.#column = column;
  }

  get name(): string {
    return this.#column.name;
  }

  get type(): string {
    return this.#column.type;
  }

  /** The JS API column behind each of `columns`, which a plugin passed to `by.member`. */
  static unwrapAll(by: Adapter, member: string, columns: unknown): dh.Column[] {
    if (!Array.isArray(columns)) throw cantTake(by, member);
    return columns.map((c) => ColumnAdapter.unwrap(by, member, c));
  }

  /** The JS API column behind `column`, which a plugin passed to `by.member`. */
  static unwrap(by: Adapter, member: string, column: unknown): dh.Column {
    if (!(column instanceof ColumnAdapter)) throw cantTake(by, member);
    return column.#column;
  }
}

export class TableViewportSubscriptionAdapter extends Adapter {
  static override readonly typeName: string = "TableViewportSubscription";
  static readonly checked: OnlyJsApiMembers<
    TableViewportSubscriptionAdapter,
    dh.TableViewportSubscription
  > = true;
  readonly #subscription: dh.TableViewportSubscription;

  constructor(scope: AdapterScope, subscription: dh.TableViewportSubscription) {
    super(scope);
    this.#subscription = subscription;
  }

  close(): void {
    this.#subscription.close();
  }
}

export class ViewportDataAdapter extends Adapter {
  static override readonly typeName: string = "ViewportData";
  static readonly checked: OnlyJsApiMembers<
    ViewportDataAdapter,
    dh.ViewportData
  > = true;
  readonly #data: dh.ViewportData;

  constructor(scope: AdapterScope, data: dh.ViewportData) {
    super(scope);
    this.#data = data;
  }

  get offset(): number {
    return this.#data.offset;
  }

  get rows(): ViewportRowAdapter[] {
    return this.#data.rows.map((r) => new ViewportRowAdapter(this.scope, r));
  }
}

/** Wraps a cell by its column's type; other cells are primitives. */
const CELL_WRAPPERS: Record<
  string,
  (scope: AdapterScope, cell: never) => Adapter
> = {
  long: (scope, cell: dh.LongWrapper) => new LongWrapperAdapter(scope, cell),
  "java.time.Instant": (scope, cell: dh.DateWrapper) =>
    new DateWrapperAdapter(scope, cell),
  "java.time.ZonedDateTime": (scope, cell: dh.DateWrapper) =>
    new DateWrapperAdapter(scope, cell),
  "java.time.LocalDate": (scope, cell: dh.LocalDateWrapper) =>
    new LocalDateWrapperAdapter(scope, cell),
  "java.time.LocalTime": (scope, cell: dh.LocalTimeWrapper) =>
    new LocalTimeWrapperAdapter(scope, cell),
  "java.math.BigDecimal": (scope, cell: dh.BigDecimalWrapper) =>
    new BigDecimalWrapperAdapter(scope, cell),
  "java.math.BigInteger": (scope, cell: dh.BigIntegerWrapper) =>
    new BigIntegerWrapperAdapter(scope, cell),
};

export class ViewportRowAdapter extends Adapter {
  static override readonly typeName: string = "ViewportRow";
  static readonly checked: OnlyJsApiMembers<
    ViewportRowAdapter,
    dh.ViewportRow
  > = true;
  readonly #row: dh.ViewportRow;

  constructor(scope: AdapterScope, row: dh.ViewportRow) {
    super(scope);
    this.#row = row;
  }

  get(column: ColumnAdapter): unknown {
    const real = ColumnAdapter.unwrap(this, "get", column);
    const cell: unknown = this.#row.get(real);
    if (cell === null || typeof cell !== "object") return cell;
    const wrap = CELL_WRAPPERS[real.type];
    // Any other JS API value, as its text.
    return wrap ? wrap(this.scope, cell as never) : String(cell);
  }
}

export class LongWrapperAdapter extends Adapter {
  static override readonly typeName: string = "LongWrapper";
  static readonly checked: OnlyJsApiMembers<
    LongWrapperAdapter,
    dh.LongWrapper
  > = true;
  readonly #value: dh.LongWrapper;

  constructor(scope: AdapterScope, value: dh.LongWrapper) {
    super(scope);
    this.#value = value;
  }

  asNumber(): number {
    return this.#value.asNumber();
  }

  override valueOf(): string {
    return this.#value.valueOf();
  }

  override toString(): string {
    return this.#value.toString();
  }
}

/** `asDate()` is left out: a `Date` can't cross the sandbox. */
export class DateWrapperAdapter extends LongWrapperAdapter {
  static override readonly typeName: string = "DateWrapper";
}

export class LocalDateWrapperAdapter extends Adapter {
  static override readonly typeName: string = "LocalDateWrapper";
  static readonly checked: OnlyJsApiMembers<
    LocalDateWrapperAdapter,
    dh.LocalDateWrapper
  > = true;
  readonly #value: dh.LocalDateWrapper;

  constructor(scope: AdapterScope, value: dh.LocalDateWrapper) {
    super(scope);
    this.#value = value;
  }

  getYear(): number {
    return this.#value.getYear();
  }

  getMonthValue(): number {
    return this.#value.getMonthValue();
  }

  getDayOfMonth(): number {
    return this.#value.getDayOfMonth();
  }

  override valueOf(): string {
    return this.#value.valueOf();
  }

  override toString(): string {
    return this.#value.toString();
  }
}

export class LocalTimeWrapperAdapter extends Adapter {
  static override readonly typeName: string = "LocalTimeWrapper";
  static readonly checked: OnlyJsApiMembers<
    LocalTimeWrapperAdapter,
    dh.LocalTimeWrapper
  > = true;
  readonly #value: dh.LocalTimeWrapper;

  constructor(scope: AdapterScope, value: dh.LocalTimeWrapper) {
    super(scope);
    this.#value = value;
  }

  getHour(): number {
    return this.#value.getHour();
  }

  getMinute(): number {
    return this.#value.getMinute();
  }

  getSecond(): number {
    return this.#value.getSecond();
  }

  getNano(): number {
    return this.#value.getNano();
  }

  override valueOf(): string {
    return this.#value.valueOf();
  }

  override toString(): string {
    return this.#value.toString();
  }
}

export class BigDecimalWrapperAdapter extends Adapter {
  static override readonly typeName: string = "BigDecimalWrapper";
  static readonly checked: OnlyJsApiMembers<
    BigDecimalWrapperAdapter,
    dh.BigDecimalWrapper
  > = true;
  readonly #value: dh.BigDecimalWrapper;

  constructor(scope: AdapterScope, value: dh.BigDecimalWrapper) {
    super(scope);
    this.#value = value;
  }

  asNumber(): number {
    return this.#value.asNumber();
  }

  override valueOf(): string {
    return this.#value.valueOf();
  }

  override toString(): string {
    return this.#value.toString();
  }
}

export class BigIntegerWrapperAdapter extends Adapter {
  static override readonly typeName: string = "BigIntegerWrapper";
  static readonly checked: OnlyJsApiMembers<
    BigIntegerWrapperAdapter,
    dh.BigIntegerWrapper
  > = true;
  readonly #value: dh.BigIntegerWrapper;

  constructor(scope: AdapterScope, value: dh.BigIntegerWrapper) {
    super(scope);
    this.#value = value;
  }

  asNumber(): number {
    return this.#value.asNumber();
  }

  override valueOf(): string {
    return this.#value.valueOf();
  }

  override toString(): string {
    return this.#value.toString();
  }
}

export class EventAdapter extends Adapter {
  static override readonly typeName: string = "Event";
  static readonly checked: OnlyJsApiMembers<EventAdapter, dh.Event<unknown>> =
    true;
  readonly #type: string;
  readonly #detail: Adapter;

  constructor(scope: AdapterScope, type: string, detail: Adapter) {
    super(scope);
    this.#type = type;
    this.#detail = detail;
  }

  get type(): string {
    return this.#type;
  }

  get detail(): Adapter {
    return this.#detail;
  }
}

/** Something with the JS API's `addEventListener`. */
interface EventSource {
  addEventListener<T>(
    name: string,
    callback: (e: dh.Event<T>) => void,
  ): () => void;
}

/**
 * Adds `callback` for the event `name` on `source`, if `events` lists it,
 * wrapping each event's `detail`. The listener is removed when the command
 * ends, if the plugin hasn't removed it.
 */
export function listen(
  adapter: Adapter,
  source: EventSource,
  events: Record<string, (scope: AdapterScope, detail: unknown) => Adapter>,
  name: unknown,
  callback: unknown,
): () => void {
  const wrapDetail = typeof name === "string" ? events[name] : undefined;
  if (!wrapDetail) {
    throw new PluginTypeError(
      `${(adapter.constructor as typeof Adapter).typeName}.addEventListener: event ${String(name)} is not available to plugins`,
    );
  }
  if (typeof callback !== "function")
    throw cantTake(adapter, "addEventListener");
  const remove = source.addEventListener(name as string, (e) => {
    callback(
      new EventAdapter(
        adapter.scope,
        e.type,
        wrapDetail(adapter.scope, e.detail),
      ),
    );
  });
  return adapter.scope.track(remove);
}
