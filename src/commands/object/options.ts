import {
  flagName,
  type OptionSpec,
  type ViewSpec,
} from "@deephaven/cli-plugin/spec";
import { InvalidArgumentError, Option } from "commander";
import { DhError } from "../../errors.ts";
import type { OptionValues } from "../../plugins/views.ts";

/** Parses one value of a string or number option. */
function parseValue(spec: OptionSpec, raw: string): string | number {
  let value: string | number = raw;
  if (spec.type === "number") {
    value = Number(raw);
    if (raw.trim() === "" || !Number.isFinite(value)) {
      throw new InvalidArgumentError("Not a number.");
    }
  }
  if (spec.choices && !spec.choices.includes(value)) {
    throw new InvalidArgumentError(
      `Allowed choices are ${spec.choices.join(", ")}.`,
    );
  }
  return value;
}

/**
 * A view option as commander parses it. For `detail`, which takes every
 * view's options before it knows which view runs, `loose` leaves out
 * defaults, `required` and `choices`; {@link checkOptions} applies them later.
 */
export function commanderOption(spec: OptionSpec, loose = false): Option {
  const option = new Option(spec.flags, spec.description);
  if (spec.type === "boolean") {
    if (!loose) return option;
    if (spec.default === true) option.default(undefined);
    return option.hideHelp();
  }
  const checked = loose ? { ...spec, choices: undefined } : spec;
  const initial = spec.multiple ? spec.default : undefined;
  option.argParser((raw: string, previous: unknown) => {
    const value = parseValue(checked, raw);
    if (!spec.multiple) return value;
    // Commander passes the default as `previous` the first time.
    const before =
      Array.isArray(previous) && previous !== initial ? previous : [];
    return [...before, value];
  });
  if (loose) return option.hideHelp();
  if (spec.default !== undefined) option.default(spec.default);
  if (spec.required) option.makeOptionMandatory();
  return option;
}

/** The values `view`'s options got, keyed as the plugin defines them. */
export function optionValues(
  view: ViewSpec,
  opts: Record<string, unknown>,
): OptionValues {
  return Object.fromEntries(
    view.options.map((o) => [o.key, opts[o.key] as OptionValues[string]]),
  );
}

/**
 * For `detail`: checks the options given against the view that runs, then
 * adds its defaults. `given` is the keys the command line set.
 */
export function checkOptions(
  view: ViewSpec,
  opts: Record<string, unknown>,
  given: string[],
): OptionValues {
  for (const key of given) {
    const spec = view.options.find((o) => o.key === key);
    if (!spec) {
      throw new DhError(
        "usage",
        `The ${view.name} view has no option --${flagName(key)}`,
        `Run \`dh object ${view.name} --help\` for its options.`,
      );
    }
    const values = Array.isArray(opts[key]) ? opts[key] : [opts[key]];
    for (const value of values as unknown[]) {
      if (spec.choices && !spec.choices.includes(value as string | number)) {
        throw new DhError(
          "usage",
          `option '${spec.flags}' argument '${String(value)}' is invalid. Allowed choices are ${spec.choices.join(", ")}.`,
        );
      }
    }
  }
  const values = optionValues(view, opts);
  for (const spec of view.options) {
    if (values[spec.key] === undefined && spec.default !== undefined) {
      values[spec.key] = spec.default as OptionValues[string];
    }
  }
  return values;
}

/** Whether `view` needs an option `given` doesn't set. */
export function missingRequired(view: ViewSpec, given: string[]): boolean {
  return view.options.some((o) => o.required && !given.includes(o.key));
}
