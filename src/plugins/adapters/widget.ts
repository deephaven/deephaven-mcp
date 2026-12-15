import type { dh } from "@deephaven/jsapi-types";
import {
  Adapter,
  type AdapterScope,
  cantTake,
  type OnlyJsApiMembers,
} from "../adapter.ts";
import { type EventAdapter, listen } from "./table.ts";

/** A widget event's `detail`, by event name. */
const WIDGET_EVENTS = {
  message: (scope: AdapterScope, detail: unknown) =>
    new WidgetMessageDetailsAdapter(scope, detail as dh.WidgetMessageDetails),
};

export class WidgetAdapter extends Adapter {
  static override readonly typeName: string = "Widget";
  static readonly checked: OnlyJsApiMembers<WidgetAdapter, dh.Widget> = true;
  readonly #widget: dh.Widget;

  constructor(scope: AdapterScope, widget: dh.Widget) {
    super(scope);
    this.#widget = widget;
  }

  get type(): string {
    return this.#widget.type;
  }

  get exportedObjects(): WidgetExportedObjectAdapter[] {
    return exported(this.scope, this.#widget.exportedObjects);
  }

  getDataAsString(): string {
    return this.#widget.getDataAsString();
  }

  /** Sends a string message; references to other objects aren't supported yet. */
  sendMessage(msg: string): void {
    if (typeof msg !== "string") throw cantTake(this, "sendMessage");
    this.#widget.sendMessage(msg);
  }

  addEventListener(
    name: string,
    callback: (e: EventAdapter) => void,
  ): () => void {
    return listen(this, this.#widget, WIDGET_EVENTS, name, callback);
  }

  close(): void {
    this.#widget.close();
  }

  /** The widget behind `value`, if it's a widget adapter. */
  static unwrap(value: unknown): dh.Widget | undefined {
    return value instanceof WidgetAdapter ? value.#widget : undefined;
  }
}

export class WidgetMessageDetailsAdapter extends Adapter {
  static override readonly typeName: string = "WidgetMessageDetails";
  static readonly checked: OnlyJsApiMembers<
    WidgetMessageDetailsAdapter,
    dh.WidgetMessageDetails
  > = true;
  readonly #details: dh.WidgetMessageDetails;

  constructor(scope: AdapterScope, details: dh.WidgetMessageDetails) {
    super(scope);
    this.#details = details;
  }

  get exportedObjects(): WidgetExportedObjectAdapter[] {
    return exported(this.scope, this.#details.exportedObjects);
  }

  getDataAsString(): string {
    return this.#details.getDataAsString();
  }
}

export class WidgetExportedObjectAdapter extends Adapter {
  static override readonly typeName: string = "WidgetExportedObject";
  static readonly checked: OnlyJsApiMembers<
    WidgetExportedObjectAdapter,
    dh.WidgetExportedObject
  > = true;
  readonly #object: dh.WidgetExportedObject;

  constructor(scope: AdapterScope, object: dh.WidgetExportedObject) {
    super(scope);
    this.#object = object;
  }

  get type(): string | null {
    return this.#object.type ?? null;
  }

  /** The exported object behind `value`, if it's one's adapter. */
  static unwrap(value: unknown): dh.WidgetExportedObject | undefined {
    return value instanceof WidgetExportedObjectAdapter
      ? value.#object
      : undefined;
  }
}

function exported(
  scope: AdapterScope,
  objects: dh.WidgetExportedObject[],
): WidgetExportedObjectAdapter[] {
  return objects.map((o) => new WidgetExportedObjectAdapter(scope, o));
}
