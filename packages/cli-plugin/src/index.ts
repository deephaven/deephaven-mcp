/** The plugin API version this package builds for. */
export const API_VERSION = 1;

/** Marks a definition made with {@link definePlugin}. */
export const PLUGIN_MARK = Symbol.for("@deephaven/cli-plugin");

export interface Plugin {
  /** npm semver range of the dh versions the plugin supports. */
  cliVersion: string;
  /** Keyed by view name. */
  views: Record<string, View>;
}

export interface View {
  description: string;
  /** Object types, as the server names them. */
  types: string[];
  /** The top-level keys `json` returns. */
  fields: Record<string, Field>;
  /** Longer `--help` text. */
  help?: string;
  options?: Record<string, Option>;
  /** What `-o json` prints. */
  json(ctx: ObjectContext): Promise<object>;
  /** Printed without `-o json`. */
  lines?(ctx: ObjectContext): Promise<string[]>;
  /** Makes the view a resolver: returns the object a locator labels. */
  resolve?(ctx: ObjectContext, locator: string): Promise<unknown>;
}

export type Field = {
  type: "string" | "number" | "boolean" | "object" | "array";
  description: string;
  nullable?: boolean;
};

export type Option = BooleanOption | StringOption | NumberOption;

export type StringOption = ValueOption<"string", string>;
export type NumberOption = ValueOption<"number", number>;

export interface BooleanOption {
  type: "boolean";
  description: string;
  /** If true, `--no-<name>` turns it off. */
  default?: boolean;
}

export type ValueOption<T, V> = {
  type: T;
  description: string;
  choices?: V[];
  required?: boolean;
} & (
  | { multiple?: false; default?: V }
  /** Repeatable; the value is an array. */
  | { multiple: true; default?: V[] }
);

export type ErrorCode =
  | "usage"
  | "not_found"
  | "conflict"
  | "permission_denied"
  | "plugin_failed";

export interface ObjectContext {
  options: Record<
    string,
    string | number | boolean | string[] | number[] | undefined
  >;
  profile: {
    name: string;
    server: string;
    kind: "enterprise" | "community";
    user: string;
  };
  /** Ctrl-C. */
  signal: { readonly aborted: boolean };
  /** Like dh's own progress: stdout, or stderr with `-o json`. */
  progress(message: string): void;
  fail(code: ErrorCode, message: string, hint?: string): never;
  object: { name: string | null; type: string; id: string; value: unknown };
  /** The view being run. */
  view: string;
  /** Views only: `<object.id>/<view>:<locator>`. */
  childId(locator: string): string;
  /** Views for a type: built-ins first, then by name. */
  viewNames(type: string): string[];
}

/** Returns `plugin` unchanged, marked as a plugin, so editors and `tsc` check it. */
export function definePlugin<P extends Plugin>(plugin: P): P {
  Object.defineProperty(plugin, PLUGIN_MARK, { value: true });
  return plugin;
}

/** Whether `value` was made with {@link definePlugin}. */
export function isPlugin(value: unknown): value is Plugin {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as Record<symbol, unknown>)[PLUGIN_MARK] === true
  );
}
