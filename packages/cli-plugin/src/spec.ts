import { API_VERSION, type Option, type Plugin } from "./index.ts";

/** `plugin.json`: what a plugin adds, read without running its code. */
export interface PluginSpec {
  apiVersion: number;
  cliVersion: string;
  name: string;
  version: string;
  /** The module's path, relative to `plugin.json`. */
  module: string;
  /** `sha256:<hex>` of the module. */
  digest: string;
  views: ViewSpec[];
}

export interface ViewSpec {
  name: string;
  description: string;
  help?: string;
  types: string[];
  resolver: boolean;
  options: OptionSpec[];
  fields: Record<string, FieldSpec>;
}

export interface FieldSpec {
  type: "string" | "number" | "boolean" | "object" | "array";
  description: string;
  nullable?: boolean;
}

export interface OptionSpec {
  key: string;
  /** Commander flags, such as `--max-rows <number>` or `--no-color`. */
  flags: string;
  type: "boolean" | "string" | "number";
  description: string;
  multiple?: boolean;
  choices?: (string | number)[];
  required?: boolean;
  default?: unknown;
}

const VIEW_NAME = /^[a-z][a-z0-9-]*$/;
const OPTION_KEY = /^[a-z][a-zA-Z0-9]*$/;
const RESERVED_VIEWS = ["detail"];
/** Flags dh reserves on every `dh object` command. */
export const RESERVED_FLAGS = [
  "-h",
  "--help",
  "-o",
  "--output",
  "--profile",
  "--no-prompt",
  "--no-input",
  "--console",
];
const FIELD_TYPES = ["string", "number", "boolean", "object", "array"];
const OPTION_TYPES = ["boolean", "string", "number"];

/** `maxRows` as `max-rows`. */
export function flagName(key: string): string {
  return key.replace(/[A-Z]/g, (c) => `-${c.toLowerCase()}`);
}

/** The problems with `plugin`'s definition, each `<path>: <problem>`. */
export function checkPlugin(plugin: Plugin): string[] {
  const problems: string[] = [];
  const fail = (path: string, problem: string) =>
    problems.push(`${path}: ${problem}`);
  if (typeof plugin.cliVersion !== "string" || !plugin.cliVersion) {
    fail("cliVersion", "must be an npm semver range");
  }
  if (typeof plugin.views !== "object" || plugin.views === null) {
    fail("views", "must be an object");
    return problems;
  }
  for (const [name, view] of Object.entries(plugin.views)) {
    const at = `views.${name}`;
    if (!VIEW_NAME.test(name) || RESERVED_VIEWS.includes(name)) {
      fail(at, `"${name}" isn't a valid view name`);
    }
    if (typeof view.description !== "string" || !view.description) {
      fail(`${at}.description`, "is required");
    }
    if (
      !Array.isArray(view.types) ||
      view.types.length === 0 ||
      !view.types.every((t) => typeof t === "string" && t)
    ) {
      fail(`${at}.types`, "must list at least one object type");
    }
    if (typeof view.fields !== "object" || view.fields === null) {
      fail(`${at}.fields`, "is required");
    } else {
      for (const [key, field] of Object.entries(view.fields)) {
        if (!FIELD_TYPES.includes(field?.type)) {
          fail(`${at}.fields.${key}.type`, `must be ${FIELD_TYPES.join(", ")}`);
        }
      }
    }
    if (typeof view.json !== "function") fail(`${at}.json`, "is required");
    for (const fn of ["lines", "resolve"] as const) {
      if (view[fn] !== undefined && typeof view[fn] !== "function") {
        fail(`${at}.${fn}`, "must be a function");
      }
    }
    for (const [key, option] of Object.entries(view.options ?? {})) {
      checkOption(`${at}.options.${key}`, key, option, fail);
    }
  }
  return problems;
}

function checkOption(
  at: string,
  key: string,
  option: Option,
  fail: (path: string, problem: string) => void,
): void {
  if (!OPTION_KEY.test(key)) fail(at, `"${key}" isn't a valid option name`);
  if (!OPTION_TYPES.includes(option.type)) {
    fail(`${at}.type`, `must be ${OPTION_TYPES.join(", ")}`);
    return;
  }
  const flags = [`--${flagName(key)}`, `--no-${flagName(key)}`];
  if (flags.some((f) => RESERVED_FLAGS.includes(f))) {
    fail(at, `--${flagName(key)} is reserved`);
  }
  if (option.type === "boolean") {
    if ("multiple" in option)
      fail(`${at}.multiple`, "isn't allowed on a boolean");
    if (option.default !== undefined && typeof option.default !== "boolean") {
      fail(`${at}.default`, "must be a boolean");
    }
    return;
  }
  const value = option.type;
  const fits = (v: unknown) =>
    typeof v === value &&
    (!option.choices || (option.choices as unknown[]).includes(v));
  if (option.default === undefined) return;
  if (option.required) fail(`${at}.default`, "isn't allowed with required");
  if (option.multiple) {
    if (!Array.isArray(option.default) || !option.default.every(fits)) {
      fail(`${at}.default`, `must be an array of allowed ${value}s`);
    }
  } else if (!fits(option.default)) {
    fail(`${at}.default`, `must be an allowed ${value}`);
  }
}

/** The views part of a spec, from a checked definition. */
export function viewSpecs(plugin: Plugin): ViewSpec[] {
  return Object.entries(plugin.views).map(([name, view]) => ({
    name,
    description: view.description,
    ...(view.help === undefined ? {} : { help: view.help }),
    types: [...view.types],
    resolver: typeof view.resolve === "function",
    options: Object.entries(view.options ?? {}).map(([key, option]) =>
      optionSpec(key, option),
    ),
    fields: Object.fromEntries(
      Object.entries(view.fields).map(([key, f]) => [
        key,
        {
          type: f.type,
          description: f.description,
          ...(f.nullable ? { nullable: true } : {}),
        },
      ]),
    ),
  }));
}

function optionSpec(key: string, option: Option): OptionSpec {
  const name = flagName(key);
  const spec: OptionSpec = {
    key,
    flags:
      option.type === "boolean"
        ? `--${option.default === true ? "no-" : ""}${name}`
        : `--${name} <${option.type}>`,
    type: option.type,
    description: option.description,
  };
  if (option.type !== "boolean") {
    if (option.multiple) spec.multiple = true;
    if (option.choices) spec.choices = [...option.choices];
    if (option.required) spec.required = true;
  }
  if (option.default !== undefined) spec.default = option.default;
  return spec;
}

/** The spec for a checked definition and its built module. */
export function pluginSpec(
  plugin: Plugin,
  pkg: { name: string; version: string; module: string; digest: string },
): PluginSpec {
  return {
    apiVersion: API_VERSION,
    cliVersion: plugin.cliVersion,
    ...pkg,
    views: viewSpecs(plugin),
  };
}
