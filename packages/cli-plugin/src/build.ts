import { createHash } from "node:crypto";
import { builtinModules } from "node:module";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";
import { isPlugin, type Plugin } from "./index.ts";
import { checkPlugin, type PluginSpec, pluginSpec } from "./spec.ts";

/** A definition that can't be built: each problem is `<path>: <problem>`. */
export class PluginBuildError extends Error {
  constructor(readonly problems: string[]) {
    super(problems.join("\n"));
    this.name = "PluginBuildError";
  }
}

/** Imports `entry` and returns its checked definition. */
export async function loadDefinition(entry: string): Promise<Plugin> {
  const mod = await import(pathToFileURL(resolve(entry)).href);
  if (!isPlugin(mod.default)) {
    throw new PluginBuildError([
      "default: the default export isn't made with definePlugin",
    ]);
  }
  const problems = checkPlugin(mod.default);
  if (problems.length) throw new PluginBuildError(problems);
  return mod.default;
}

const NODE_BUILTINS = new Set(builtinModules.flatMap((m) => [m, `node:${m}`]));

/** `entry` and everything it imports as one ES module with no imports. */
export async function bundleModule(entry: string): Promise<string> {
  const result = await build({
    entryPoints: [resolve(entry)],
    bundle: true,
    format: "esm",
    platform: "neutral",
    // Resolves @deephaven/cli-plugin and other packages from source.
    mainFields: ["module", "main"],
    conditions: ["import"],
    write: false,
    logLevel: "silent",
    plugins: [
      {
        name: "no-node-builtins",
        setup(b) {
          b.onResolve({ filter: /.*/ }, (args) =>
            NODE_BUILTINS.has(args.path)
              ? {
                  errors: [
                    {
                      text: `${args.importer}: imports ${args.path}, a Node built-in module`,
                    },
                  ],
                }
              : undefined,
          );
        },
      },
    ],
  }).catch((e: { errors?: { text: string }[] }) => {
    throw new PluginBuildError(e.errors?.map((x) => x.text) ?? [String(e)]);
  });
  const file = result.outputFiles[0];
  if (!file) throw new PluginBuildError([`${entry}: nothing was built`]);
  return file.text;
}

/** `sha256:<hex>` of `module`. */
export function digestOf(module: string): string {
  return `sha256:${createHash("sha256").update(module).digest("hex")}`;
}

/** Builds `entry` into its spec and module. */
export async function buildPlugin(
  entry: string,
  pkg: { name: string; version: string },
): Promise<{ spec: PluginSpec; module: string }> {
  const plugin = await loadDefinition(entry);
  const module = await bundleModule(entry);
  return {
    spec: pluginSpec(plugin, {
      ...pkg,
      module: "index.js",
      digest: digestOf(module),
    }),
    module,
  };
}
