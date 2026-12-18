import { Option } from "commander";
import type { ShapingOptions } from "../../actions/collection/shaping.ts";
import { DhError } from "../../errors.ts";

/** Define a value option that rejects repeated occurrences. */
function once(flags: string, description: string): Option {
  return new Option(flags, description).argParser(
    (value: string, previous: string | undefined) => {
      if (previous !== undefined)
        throw new DhError(
          "usage",
          `${flags.split(" ")[0]} may not be repeated`,
        );
      return value;
    },
  );
}

/** Define the field projection option with command-specific help. */
export const fieldOption = (description: string) =>
  once("--fields <paths>", description);

/** Define the PQ list's filter, selection, and projection options. */
export function collectionOptions(): Option[] {
  return [
    once(
      "--filter <expression>",
      "Filter name/owner/server (string), serial (decimal string), status/language (enum), enabled (boolean), heapSizeGb (number).",
    ),
    once(
      "--sort <fields>",
      "Sort scalar fields; append asc or desc (serial sorts numerically).",
    ),
    new Option("--reverse", "Reverse the ordered result."),
    once(
      "--preview <n|all>",
      "First/last preview (default 20). Large or all output can consume resources; redirect to a file.",
    ),
    once("--head <n>", "Return the first N items."),
    once("--tail <n>", "Return the last N items."),
    once(
      "--viewport <start:end>",
      "Return a zero-based, end-exclusive slice; negative indexes count from the end.",
    ),
    fieldOption(
      "Select comma-separated fields (default: status,serial,name,owner); see the PQ field reference.",
    ),
    once(
      "--field-preview <n|all>",
      "Preview first/last available fields; cannot be combined with --fields.",
    ),
    once(
      "--truncate <n>",
      "Limit each human table cell to N display columns (default 40; 0 disables).",
    ),
  ];
}

export type ListOptions = ShapingOptions & { truncate?: string };
