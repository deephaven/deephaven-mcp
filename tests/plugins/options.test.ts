import { describe, expect, it } from "bun:test";
import { definePlugin, isPlugin, type Plugin } from "@deephaven/cli-plugin";
import { bundleModule, PluginBuildError } from "@deephaven/cli-plugin/build";
import {
  checkPlugin,
  type ViewSpec,
  viewSpecs,
} from "@deephaven/cli-plugin/spec";
import { Command, CommanderError } from "commander";
import {
  checkOptions,
  commanderOption,
  missingRequired,
} from "../../src/commands/object/options.ts";
import type { DhError } from "../../src/errors.ts";

const json = async () => ({});

const plugin = definePlugin({
  cliVersion: "*",
  views: {
    test: {
      description: "A test view.",
      types: ["test.Box"],
      fields: {},
      options: {
        maxRows: { type: "number", description: "Rows." },
        color: { type: "boolean", description: "Color.", default: true },
        verbose: { type: "boolean", description: "More." },
        tag: { type: "string", description: "Tags.", multiple: true },
        mode: { type: "string", description: "Mode.", choices: ["a", "b"] },
        size: { type: "number", description: "Size.", choices: [1, 2] },
        name: { type: "string", description: "Name.", required: true },
        level: { type: "number", description: "Level.", default: 3 },
      },
      json,
    },
  },
});

const [VIEW] = viewSpecs(plugin) as [ViewSpec];

/** Parses `args` as `dh object test` would. */
function parse(args: string[], loose = false) {
  const cmd = new Command()
    .exitOverride()
    .configureOutput({ writeErr: () => {}, outputError: () => {} });
  for (const o of VIEW.options) cmd.addOption(commanderOption(o, loose));
  cmd.parse(args, { from: "user" });
  const given = cmd.options
    .map((o) => o.attributeName())
    .filter((k) => cmd.getOptionValueSource(k) === "cli");
  return { opts: cmd.opts(), given };
}

function parseError(args: string[]): string {
  try {
    parse(args);
  } catch (e) {
    if (e instanceof CommanderError) return e.message;
    throw e;
  }
  throw new Error("expected a parse error");
}

describe("api-5: view options", () => {
  it("names flags from keys, and turns a true default off with --no-", () => {
    expect(VIEW.options.map((o) => o.flags)).toEqual([
      "--max-rows <number>",
      "--no-color",
      "--verbose",
      "--tag <string>",
      "--mode <string>",
      "--size <number>",
      "--name <string>",
      "--level <number>",
    ]);
    const { opts } = parse(["--name", "n", "--max-rows", "5", "--no-color"]);
    expect(opts).toEqual({ name: "n", maxRows: 5, color: false, level: 3 });
    expect(parse(["--name", "n"]).opts.color).toBe(true);
  });

  it("collects a multiple option's repeats into an array", () => {
    const { opts } = parse(["--name", "n", "--tag", "a", "--tag", "b"]);
    expect(opts.tag).toEqual(["a", "b"]);
  });

  it("starts a multiple option's array fresh over its default", () => {
    const spec = {
      ...VIEW.options[3],
      default: ["z"],
    } as ViewSpec["options"][0];
    const cmd = new Command().exitOverride().addOption(commanderOption(spec));
    expect(cmd.parse([], { from: "user" }).opts().tag).toEqual(["z"]);
    const again = new Command().exitOverride().addOption(commanderOption(spec));
    expect(
      again.parse(["--tag", "a", "--tag", "b"], { from: "user" }).opts().tag,
    ).toEqual(["a", "b"]);
  });

  it("fails a value not in choices, a non-number and a missing required option", () => {
    expect(parseError(["--name", "n", "--mode", "c"])).toContain(
      "Allowed choices are a, b.",
    );
    expect(parseError(["--name", "n", "--size", "3"])).toContain(
      "Allowed choices are 1, 2.",
    );
    expect(parseError(["--name", "n", "--max-rows", "abc"])).toContain(
      "Not a number.",
    );
    expect(parseError([])).toContain("required option '--name <string>'");
  });
});

describe("detail's options", () => {
  it("takes options loosely, then checks them against the view that runs", () => {
    const { opts, given } = parse(["--mode", "c"], true);
    expect(() => checkOptions(VIEW, opts, given)).toThrow(
      "option '--mode <string>' argument 'c' is invalid. Allowed choices are a, b.",
    );
    const ok = parse(["--name", "n"], true);
    expect(checkOptions(VIEW, ok.opts, ok.given)).toMatchObject({
      name: "n",
      color: true,
      level: 3,
    });
  });

  it("refuses an option the view doesn't have", () => {
    const other = { ...VIEW, name: "other", options: [] };
    const error = (() => {
      try {
        checkOptions(other, { verbose: true }, ["verbose"]);
      } catch (e) {
        return e as DhError;
      }
    })();
    expect(error?.code).toBe("usage");
    expect(error?.message).toBe("The other view has no option --verbose");
  });

  it("says when a required option is missing", () => {
    expect(missingRequired(VIEW, [])).toBe(true);
    expect(missingRequired(VIEW, ["name"])).toBe(false);
  });
});

describe("@deephaven/cli-plugin", () => {
  it("marks a definition made with definePlugin", () => {
    expect(isPlugin(plugin)).toBe(true);
    expect(isPlugin({ ...plugin })).toBe(false);
  });

  it("reports each problem with its path", () => {
    const bad = {
      cliVersion: "",
      views: {
        detail: { description: "d", types: ["T"], fields: {}, json },
        Bad_Name: { description: "", types: [], json },
        ok: {
          description: "d",
          types: ["T"],
          fields: { a: { type: "date", description: "" } },
          json,
          options: {
            output: { type: "string", description: "" },
            flag: { type: "boolean", description: "", multiple: true },
            pick: {
              type: "string",
              description: "",
              choices: ["a"],
              default: "b",
            },
            many: { type: "string", description: "", default: ["a"] },
            need: {
              type: "number",
              description: "",
              required: true,
              default: 1,
            },
          },
        },
      },
    } as unknown as Plugin;
    expect(checkPlugin(bad)).toEqual([
      "cliVersion: must be an npm semver range",
      'views.detail: "detail" isn\'t a valid view name',
      'views.Bad_Name: "Bad_Name" isn\'t a valid view name',
      "views.Bad_Name.description: is required",
      "views.Bad_Name.types: must list at least one object type",
      "views.Bad_Name.fields: is required",
      "views.ok.fields.a.type: must be string, number, boolean, object, array",
      "views.ok.options.output: --output is reserved",
      "views.ok.options.flag.multiple: isn't allowed on a boolean",
      "views.ok.options.pick.default: must be an allowed string",
      "views.ok.options.many.default: must be an allowed string",
      "views.ok.options.need.default: isn't allowed with required",
    ]);
  });

  it("refuses to bundle a Node built-in module", async () => {
    const dir = `${import.meta.dir}/../fixtures/plugins`;
    const entry = `${dir}/node-import.tmp.ts`;
    await Bun.write(entry, 'import fs from "node:fs";\nexport default fs;\n');
    try {
      const error = await bundleModule(entry).catch((e) => e);
      expect(error).toBeInstanceOf(PluginBuildError);
      expect(error.message).toContain(
        "imports node:fs, a Node built-in module",
      );
    } finally {
      await Bun.file(entry).delete();
    }
  });
});
