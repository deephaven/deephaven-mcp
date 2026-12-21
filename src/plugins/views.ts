import type { FieldSpec } from "@deephaven/cli-plugin/spec";
import type { dh } from "@deephaven/jsapi-types";
import type { CommandLifecycle } from "../cli/lifecycle.ts";
import { DhError, type ErrorCode } from "../errors.ts";
import { note } from "../output.ts";
import type { Adapter, AdapterScope } from "./adapter.ts";
import { TableAdapter } from "./adapters/table.ts";
import {
  WidgetAdapter,
  WidgetExportedObjectAdapter,
} from "./adapters/widget.ts";
import type {
  RegisteredPlugin,
  RegisteredView,
  ViewRegistry,
} from "./registry.ts";
import { type PluginSandbox, startPluginSandbox } from "./sandbox.ts";

/** A JS API object `dh` holds, and the type the server gave it. */
export interface HostObject {
  type: string;
  value: dh.Table | dh.Widget;
}

/** An object as a view or resolver gets it in `ctx.object`. */
export interface ShownObject extends HostObject {
  /** Its console name, or null when reached through a locator. */
  name: string | null;
  /** The object id it was reached by. */
  id: string;
}

/** `ctx.profile`. */
export interface ProfileInfo {
  name: string;
  server: string;
  kind: "enterprise" | "community";
  user: string;
}

export type OptionValues = Record<
  string,
  string | number | boolean | string[] | number[] | undefined
>;

/** What a view returned: `json` with `-o json`, `lines` without. */
export type ViewOutput =
  | { json: Record<string, unknown>; lines?: undefined }
  | { json?: undefined; lines: string[] };

const FAIL_CODES: ErrorCode[] = [
  "usage",
  "not_found",
  "conflict",
  "permission_denied",
  "plugin_failed",
];

/**
 * Runs views and resolvers for one command. Each plugin gets one sandbox,
 * started when first needed, kept until the command ends, so the objects its
 * resolvers return stay usable.
 */
export class ViewRunner {
  readonly #registry: ViewRegistry;
  readonly #lifecycle: CommandLifecycle;
  readonly #profile: ProfileInfo;
  readonly #sandboxes = new Map<string, Promise<PluginSandbox>>();

  constructor(
    registry: ViewRegistry,
    lifecycle: CommandLifecycle,
    profile: ProfileInfo,
  ) {
    this.#registry = registry;
    this.#lifecycle = lifecycle;
    this.#profile = profile;
  }

  /** Runs `view` on `object`: its `json` if `json`, else its `lines`. */
  async show(
    view: RegisteredView,
    object: ShownObject,
    options: OptionValues,
    json: boolean,
  ): Promise<ViewOutput> {
    const { plugin, spec } = view;
    const sandbox = await this.#sandbox(plugin);
    const ctx = this.#context(sandbox, view, object, options, true);
    if (json || !sandbox.hasFunction(["views", spec.name, "lines"])) {
      const result = await sandbox.call(["views", spec.name, "json"], [ctx]);
      if (!matchesFields(result, spec.fields)) {
        throw new DhError(
          "plugin_failed",
          `${plugin.name}: result doesn't match fields`,
        );
      }
      return json
        ? { json: result }
        : { lines: fieldLines(result, spec.fields) };
    }
    const lines = await sandbox.call(["views", spec.name, "lines"], [ctx]);
    if (!Array.isArray(lines) || !lines.every((l) => typeof l === "string")) {
      throw new DhError(
        "plugin_failed",
        `${plugin.name}: lines() didn't return an array of strings`,
      );
    }
    return { lines };
  }

  /** Runs `view`'s resolver on `object` for `locator`; returns what it labels. */
  async resolve(
    view: RegisteredView,
    object: ShownObject,
    locator: string,
  ): Promise<HostObject | undefined> {
    const { plugin, spec } = view;
    const sandbox = await this.#sandbox(plugin);
    const ctx = this.#context(sandbox, view, object, {}, false);
    const result = await sandbox.call(
      ["views", spec.name, "resolve"],
      [ctx, locator],
    );
    if (result === null || result === undefined) return undefined;
    const resolved = await this.#hostObject(result);
    if (!resolved) {
      throw new DhError(
        "plugin_failed",
        `${plugin.name}: resolve() didn't return an object`,
      );
    }
    return resolved;
  }

  /** What a resolver returned, as an object dh holds. */
  async #hostObject(value: unknown): Promise<HostObject | undefined> {
    const table = TableAdapter.unwrap(value);
    if (table) return { type: "Table", value: table };
    const widget = WidgetAdapter.unwrap(value);
    if (widget) return { type: widget.type, value: widget };
    const exported = WidgetExportedObjectAdapter.unwrap(value);
    if (!exported?.type) return undefined;
    const fetched = (await exported.fetch()) as dh.Table | dh.Widget;
    this.#lifecycle.onCleanup(() => fetched.close());
    return { type: exported.type, value: fetched };
  }

  #sandbox(plugin: RegisteredPlugin): Promise<PluginSandbox> {
    let sandbox = this.#sandboxes.get(plugin.name);
    if (!sandbox) {
      sandbox = (async () => {
        const started = await startPluginSandbox(this.#lifecycle, {
          packageName: plugin.name,
        });
        await started.load(await plugin.module(), `${plugin.name}.js`);
        return started;
      })();
      this.#sandboxes.set(plugin.name, sandbox);
    }
    return sandbox;
  }

  /** `ctx` for one call; `isView` is false for a resolver. */
  #context(
    sandbox: PluginSandbox,
    view: RegisteredView,
    object: ShownObject,
    options: OptionValues,
    isView: boolean,
  ) {
    const pkg = view.plugin.name;
    const failWith = (error: DhError): never => {
      sandbox.fail(error);
      throw error;
    };
    return {
      options,
      profile: { ...this.#profile },
      signal: this.#lifecycle.signal,
      progress(message: unknown) {
        note(String(message));
      },
      fail(code: unknown, message: unknown, hint?: unknown): never {
        const known = FAIL_CODES.find((c) => c === code);
        if (!known) {
          return failWith(
            new DhError(
              "plugin_failed",
              `${pkg}: ctx.fail got unknown code ${String(code)}`,
            ),
          );
        }
        return failWith(
          new DhError(
            known,
            String(message),
            hint === undefined ? undefined : String(hint),
          ),
        );
      },
      object: {
        name: object.name,
        type: object.type,
        id: object.id,
        value: adapterFor(sandbox.scope, object),
      },
      view: view.spec.name,
      childId(locator: unknown): string {
        if (!isView) {
          return failWith(
            new DhError("plugin_failed", `${pkg}: childId is only for views`),
          );
        }
        const text = String(locator);
        if (!text || text.includes("/")) {
          return failWith(
            new DhError(
              "plugin_failed",
              `${pkg}: locator "${text}" can't be empty or contain /`,
            ),
          );
        }
        return `${object.id}/${view.spec.name}:${text}`;
      },
      viewNames: (type: unknown) => this.#registry.viewNames(String(type)),
    };
  }
}

/** The adapter a plugin gets for `object`. */
function adapterFor(scope: AdapterScope, object: HostObject): Adapter {
  return object.type === "Table"
    ? new TableAdapter(scope, object.value as dh.Table)
    : new WidgetAdapter(scope, object.value as dh.Widget);
}

/** Whether `result` is a plain object with exactly the declared fields, typed. */
function matchesFields(
  result: unknown,
  fields: Record<string, FieldSpec>,
): result is Record<string, unknown> {
  if (typeof result !== "object" || result === null || Array.isArray(result)) {
    return false;
  }
  const record = result as Record<string, unknown>;
  const keys = Object.keys(fields);
  if (Object.keys(record).some((k) => !keys.includes(k))) return false;
  return keys.every((key) => {
    const field = fields[key] as FieldSpec;
    const value = record[key];
    if (value === null) return field.nullable === true;
    switch (field.type) {
      case "array":
        return Array.isArray(value);
      case "object":
        return typeof value === "object" && !Array.isArray(value);
      default:
        return typeof value === field.type;
    }
  });
}

/** `json`'s result as `key: value` lines, nested values as JSON. */
function fieldLines(
  result: Record<string, unknown>,
  fields: Record<string, FieldSpec>,
): string[] {
  return Object.keys(fields).map((key) => {
    const value = result[key];
    return `${key}: ${typeof value === "string" ? value : JSON.stringify(value)}`;
  });
}
